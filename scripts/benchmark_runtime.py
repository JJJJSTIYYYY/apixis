"""Compare runtime revisions in isolated processes using alternating ABBA runs.

Run with the project's Python. The baseline directory must contain an untouched
source tree, for example one extracted with ``git archive``. No network is used.
"""

import argparse
import asyncio
import gc
import hashlib
import importlib
import json
import math
import platform
from pathlib import Path
import statistics
import subprocess
import sys
import time
import tracemalloc
from typing import Annotated, TypedDict


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * fraction) - 1)]


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-source", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--count", type=int, default=512)
    parser.add_argument("--nodes", type=int, default=16)
    parser.add_argument("--events", type=int, default=16384)
    parser.add_argument("--registry-hot-queries", type=int, default=30000)
    parser.add_argument("--registry-cold-queries", type=int, default=2000)
    parser.add_argument("--mixed-listeners", type=int, default=64,
                        help="Total listeners per mixed waiting/subscription event; a multiple of 16.")
    parser.add_argument("--mixed-events", type=int, default=512,
                        help="Events per mixed waiting/subscription round.")
    parser.add_argument("--scenario", action="append", help="Run only named scenarios; repeat to select several.")
    parser.add_argument("--worker-source", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if min(args.count, args.nodes, args.repeats, args.events, args.mixed_events,
           args.registry_hot_queries, args.registry_cold_queries) <= 0:
        parser.error("counts, repeats and iterations must be positive")
    if args.mixed_listeners <= 0 or args.mixed_listeners % 16:
        parser.error("mixed-listeners must be a positive multiple of 16")
    return args


async def run_worker(args):
    sys.path.insert(0, str(args.worker_source.resolve()))
    from apixis.core import AutoMerge, Command, Node, NodeGraph
    from apixis.core.event import factory
    from apixis.core.event.base import ApixEventHandler, EventType
    from apixis.core.event.event_registry import ApixEventRegistry
    from apixis.core.event.handler_registry import ApixHandlerRegistry
    from apixis.core.event import subscription

    selected = set(args.scenario or ())

    def wanted(name):
        return not selected or name in selected

    assert Path(factory.__file__).resolve().is_relative_to(args.worker_source.resolve())
    source_digest = hashlib.sha256()
    for path in sorted((args.worker_source / "apixis").rglob("*.py")):
        if path.name != "_version.py":
            source_digest.update(str(path.relative_to(args.worker_source)).encode())
            source_digest.update(path.read_bytes())
    import inspect

    shared_start = not inspect.signature(factory.start_core).parameters
    bounded_snapshots = "max_snapshots" in inspect.signature(NodeGraph).parameters
    log_module = importlib.import_module("apixis.core.utils.logger")
    loop_module = importlib.import_module("apixis.core.event.event_loop")
    if hasattr(log_module, "Logger"):
        import logging

        application_logger = logging.getLogger("apixis.benchmark")
        log_module.Logger.set_error(application_logger.error)
        log_module.Logger.set_exception(application_logger.exception)
    else:
        # Historical revisions use module-level logging functions.
        log_target = getattr(log_module, "logger", log_module)
        for name in ("debug", "info", "success", "warning"):
            setattr(log_target, name, lambda *args, **kwargs: None)
    loop_module.SHOW_EVENT_DISPATCH = False

    class WorkloadState(TypedDict):
        run_index: int
        visits: Annotated[list[tuple[int, str]], AutoMerge()]

    async def drain(core):
        async with asyncio.timeout(30):
            while True:
                await factory.get_event_pipe().join()
                tasks = tuple(factory.get_event_loop()._dispatch_tasks)
                if not tasks:
                    return
                await asyncio.gather(*tasks, return_exceptions=True)
                await asyncio.sleep(0)

    async def stop(core):
        await drain(core)
        if hasattr(core, "close_core"):
            await core.close_core()
        else:
            await factory.get_event_loop().stop()
            await factory.get_event_pipe().stop()
        assert not factory.get_event_loop()._dispatch_tasks
        semaphore = factory.get_event_loop()._event_semaphore
        assert semaphore._value == getattr(semaphore, "capacity", semaphore._bound_value)

    async def fresh_core(capacity):
        previous = factory._core
        if previous is not None:
            await stop(previous)
        loop_module.EVENT_LOOP_BACKPRESSURE = capacity
        factory._core = None
        if hasattr(factory, "create_core") and not inspect.signature(factory.create_core).parameters:
            core = factory.create_core()
        else:
            core = factory._get_core()
        if shared_start:
            await factory.start_core()
        else:
            await factory.start_core(core)
        semaphore = factory.get_event_loop()._event_semaphore
        assert getattr(semaphore, "capacity", semaphore._bound_value) == capacity
        return core

    def make_graph(spec):
        nodes = spec["nodes"]
        width = spec.get("width", 1)
        names = [f"node_{index}" for index in range(nodes)]
        layers = [names[i:i + width] for i in range(0, nodes, width)]

        def make_node(name, target):
            def work(state):
                update = {"visits": [(state["run_index"], name)]} if spec["state"] == "visits" else {"counter": state["counter"] + 1}
                return Command(update=update, goto=target)

            async def sleeping_work(state):
                await asyncio.sleep(spec["sleep"])
                return work(state)

            return Node(sleeping_work if spec.get("sleep") else work, name)

        definitions = {}
        for index, layer in enumerate(layers):
            next_layer = layers[index + 1] if index + 1 < len(layers) else []
            target = next_layer if width > 1 else (next_layer[0] if next_layer else None)
            for name in layer:
                definitions[name] = make_node(name, target)
        return NodeGraph(
            definitions, layers[0] if width > 1 else layers[0][0],
            **({"max_snapshots": len(layers)} if bounded_snapshots else {}),
            max_steps=len(layers), state_schema=WorkloadState if spec["state"] == "visits" else None,
            no_snapshot=spec.get("no_snapshot", False),
        )

    async def graph_round(spec, core):
        graphs, contexts, results, latencies, lags = [], [], [], [], []
        ready = 0
        all_ready, gate = asyncio.Event(), asyncio.Event()
        released = 0.0

        async def invoke(graph, context):
            nonlocal ready
            ready += 1
            if ready == spec["count"]:
                all_ready.set()
            await gate.wait()
            result = await graph.invoke(graph_context=context)
            latencies.append(time.perf_counter() - released)
            results.append((result, context))

        async def monitor():
            while True:
                expected = time.perf_counter() + 0.001
                await asyncio.sleep(0.001)
                lags.append(max(0.0, time.perf_counter() - expected))

        gc_before = sum(row["collections"] for row in gc.get_stats())
        cpu_started = time.process_time()
        started = time.perf_counter()
        monitor_task = None
        try:
            async with asyncio.timeout(60):
                for _ in range(spec["count"] if spec.get("independent") else 1):
                    graphs.append(make_graph(spec))
                built = time.perf_counter()
                for index in range(spec["count"]):
                    graph = graphs[index] if spec.get("independent") else graphs[0]
                    state = {"run_index": index, "visits": []} if spec["state"] == "visits" else {
                        "counter": 0, "payload": [{"index": i, "text": "message"} for i in range(spec.get("payload_items", 0))],
                    }
                    contexts.append(graph.create_context(state))
                async with asyncio.TaskGroup() as group:
                    for index, context in enumerate(contexts):
                        graph = graphs[index] if spec.get("independent") else graphs[0]
                        group.create_task(invoke(graph, context))
                    await all_ready.wait()
                    monitor_task = asyncio.create_task(monitor())
                    released = time.perf_counter()
                    gate.set()
                finished = time.perf_counter()
                cpu_finished = time.process_time()
                gc_finished = sum(row["collections"] for row in gc.get_stats())
            monitor_task.cancel()
            await asyncio.gather(monitor_task, return_exceptions=True)
            await drain(core)
            for result, context in results:
                assert context.status == "finished"
                assert context.steps == math.ceil(spec["nodes"] / spec.get("width", 1))
                assert len(context.context_snapshot) == (0 if spec.get("no_snapshot") else context.steps)
                if spec["state"] == "visits":
                    index = context.state["run_index"]
                    assert result == {"run_index": index, "visits": [(index, f"node_{n}") for n in range(spec["nodes"])]}
                else:
                    assert result["counter"] == spec["nodes"]
                    assert result["payload"] == [{"index": i, "text": "message"} for i in range(spec.get("payload_items", 0))]
            assert len(results) == spec["count"]
            total = finished - started
            return {
                "seconds": total, "build_seconds": built - started,
                "cpu_seconds": cpu_finished - cpu_started,
                "gc_collections": gc_finished - gc_before,
                "prepare_seconds": released - built, "execute_seconds": finished - released,
                "nodes_per_second": spec["count"] * spec["nodes"] / total,
                "execute_nodes_per_second": spec["count"] * spec["nodes"] / (finished - released),
                "latency_p50_ms": percentile(latencies, .5) * 1000,
                "latency_p95_ms": percentile(latencies, .95) * 1000,
                "latency_p99_ms": percentile(latencies, .99) * 1000,
                "loop_lag_max_ms": max(lags, default=0) * 1000,
                "loop_lag_p95_ms": percentile(lags, .95) * 1000 if lags else 0,
                "completed": len(results), "node_executions": spec["count"] * spec["nodes"],
            }
        finally:
            if monitor_task is not None:
                monitor_task.cancel()
                await asyncio.gather(monitor_task, return_exceptions=True)
            for graph in graphs:
                graph.decompose()

    def new_handler(name, pattern, callback=None, *, priority=1):
        async def noop(event):
            pass
        entry = ApixEventHandler(noop if callback is None else callback, name=name)
        if hasattr(entry, "_subscribe"):
            entry._subscribe = (pattern,)
        else:
            entry.subscribe = [pattern]
        setattr(entry, "_priority" if hasattr(entry, "_priority") else "priority", priority)
        return entry

    def registry_round(kind):
        registry = ApixHandlerRegistry(ApixEventRegistry())
        if kind == "cold":
            for index in range(512):
                registry.register_handler(new_handler(f"h{index}", f"exact.{index}"))
            start = time.perf_counter()
            for index in range(args.registry_cold_queries):
                assert registry.get_handlers_for_event(f"new.{index}") == []
            seconds = time.perf_counter() - start
            assert len(registry.cached_chain) == min(args.registry_cold_queries, registry._cache_size)
            return {"seconds": seconds, "operations": args.registry_cold_queries,
                    "registered_handlers": len(registry.registry),
                    "cache_capacity": registry._cache_size,
                    "retained_names": len(registry.cached_chain)}
        if kind == "hot":
            registry.register_handler(new_handler("one", "exact"))
            registry.get_handlers_for_event("exact")
            start = time.perf_counter()
            for _ in range(args.registry_hot_queries):
                assert len(registry.get_handlers_for_event("exact")) == 1
            return {"seconds": time.perf_counter() - start, "operations": args.registry_hot_queries}
        for index in range(50000):
            registry.get_handlers_chain_for_event(f"history.{index}")
        samples = []
        for index in range(5):
            entry = new_handler(f"waiter{index}", f"unrelated.{index}")
            started = time.perf_counter()
            registry.register_handler(entry)
            registry.unregister_handler(entry.__name__)
            samples.append(time.perf_counter() - started)
        return {"seconds": statistics.median(samples), "operations": 1, "retained_names": len(registry.cached_chain)}

    async def event_round(kind, core):
        factory.get_handler_registry().clear()
        pipe = factory.get_event_pipe()
        observed = 0

        async def receive(event):
            nonlocal observed
            assert event.context == observed
            observed += 1

        entry = new_handler("benchmark_receive", "benchmark.publish", receive)
        factory.get_handler_registry().register_handler(entry)
        publisher = pipe.post_event if kind == "cached-pipe" else subscription.post_event
        started = time.perf_counter()
        for index in range(args.events):
            await publisher(event_type=EventType.INFO, event_name="benchmark.publish", context=index)
        published = time.perf_counter()
        await drain(core)
        finished = time.perf_counter()
        assert observed == args.events
        return {"seconds": finished - started, "publish_seconds": published - started,
                "operations": args.events, "events_per_second": args.events / (finished - started)}

    async def request_reply_round(core):
        factory.get_handler_registry().clear()
        pipe = factory.get_event_pipe()

        async def respond(event):
            await pipe.post_event(event_type=EventType.INFO, event_name="benchmark.reply", context=event.context)

        entry = new_handler("benchmark_respond", "benchmark.request", respond)
        factory.get_handler_registry().register_handler(entry)
        started = time.perf_counter()
        for index in range(2048):
            expect = getattr(subscription, "expect_event", subscription.wait_for_event)
            async with expect("benchmark.reply", point="processed") as waiter:
                await pipe.post_event(event_type=EventType.INFO, event_name="benchmark.request", context=index)
                result = await waiter.wait()
                assert result.context == index
        finished = time.perf_counter()
        await drain(core)
        assert list(factory.get_handler_registry().registry) == [entry.__name__]
        return {"seconds": finished - started, "operations": 2048,
                "roundtrips_per_second": 2048 / (finished - started)}

    async def fanout_round(core, handlers, *, background=False):
        """Measure short callbacks and reference ownership on long/background chains."""
        registry = factory.get_handler_registry()
        registry.clear()
        observed = 0

        async def receive(event):
            nonlocal observed
            observed += 1

        for index in range(handlers):
            entry = new_handler(f"fanout_{index}", "benchmark.fanout", receive)
            entry._background = background
            registry.register_handler(entry)
        started = time.perf_counter()
        for _ in range(args.events):
            await subscription.post_event(event_name="benchmark.fanout")
        await drain(core)
        if background:
            await asyncio.gather(*factory.get_event_loop()._background_handler_tasks)
        seconds = time.perf_counter() - started
        operations = args.events * handlers
        assert observed == operations
        return {"seconds": seconds, "operations": operations,
                "events_per_second": args.events / seconds,
                "handler_calls_per_second": operations / seconds}

    async def mixed_wait_round(core, waiting_percent, *, audit=False):
        """Churn real waits on the same event as persistent normal subscriptions.

        Every event has the same total fan-out. Both listener categories use
        half exact and half glob patterns; waits also split across both points.
        Counting is a separate pass so instrumentation cannot bias timings.
        """
        registry = factory.get_handler_registry()
        pipe = factory.get_event_pipe()
        registry.clear()
        event_name = "benchmark.mixed.ready"
        patterns = (event_name, "benchmark.mixed.*")
        waiting = args.mixed_listeners * waiting_percent // 100
        normal = args.mixed_listeners - waiting
        observed = 0
        expected_context = None

        async def receive(event):
            nonlocal observed
            assert event.context == expected_context
            observed += 1

        names = set()
        for index in range(normal):
            name = f"benchmark_mixed_{index}"
            entry = new_handler(name, patterns[index % 2], receive, priority=index % 3)
            registry.register_handler(entry)
            names.add(name)

        builds = 0
        resolve = registry._resolve_handler_chain

        def count_builds(name):
            nonlocal builds
            assert name == event_name
            builds += 1
            return resolve(name)

        if audit:
            registry._resolve_handler_chain = count_builds
        waiters, tasks = [], []
        started = time.perf_counter()
        try:
            for index in range(args.mixed_events):
                expected_context = index
                waiters = [
                    subscription.EventWaiter(
                        patterns[number % 2],
                        point="received" if number % 4 < 2 else "processed",
                    )
                    for number in range(waiting)
                ]
                tasks = [asyncio.create_task(waiter.get_result()) for waiter in waiters]
                await pipe.post_event(
                    event_type=EventType.INFO, event_name=event_name, context=index,
                )
                if tasks:
                    results = await asyncio.gather(*tasks)
                    event = results[0]
                    assert event.context == index and not event.has_error
                    assert all(result is event for result in results)
                # Include completion of every normal handler, including the
                # zero-wait control and events observed at the received point.
                await drain(core)
                for waiter in waiters:
                    waiter.close()
            seconds = time.perf_counter() - started
        finally:
            for waiter in waiters:
                waiter.close()
            for task in tasks:
                if not task.done():
                    task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            if audit:
                del registry._resolve_handler_chain
        assert observed == normal * args.mixed_events
        assert set(registry.registry) == names
        assert not factory.get_event_loop()._dispatch_tasks
        assert not factory.get_event_loop()._background_handler_tasks
        assert factory.get_event_loop()._event_semaphore._value == 128
        if audit:
            separate_cache = hasattr(registry, "get_subscription_chain_for_event")
            assert builds == (1 if waiting == 0 or separate_cache else args.mixed_events)
            return {"normal_chain_builds": builds, "events": args.mixed_events,
                    "normal_callbacks": observed, "wait_results": waiting * args.mixed_events,
                    "leftover_waiters": len(registry.registry) - normal}
        return {"seconds": seconds, "operations": args.mixed_events,
                "events_per_second": args.mixed_events / seconds,
                "handler_invocations": args.mixed_listeners * args.mixed_events}

    def getter_round(core):
        pipe = factory.get_event_pipe()
        started = time.perf_counter()
        for _ in range(200000):
            assert factory.get_event_pipe() is pipe
        return {"seconds": time.perf_counter() - started, "operations": 200000}

    async def lifecycle_round(kind):
        previous = factory._core
        if previous is not None:
            await stop(previous)
        factory._core = None
        core = factory.create_core()
        create_components = getattr(type(core), "_create_core", None) or type(core).create_core
        try:
            if kind == "close-waiters":
                waiters = [subscription.EventWaiter(f"never.{index}") for index in range(256)]
                started = time.perf_counter()
                await core.close_core()
                seconds = time.perf_counter() - started
                assert all(waiter._future.result() is None for waiter in waiters)
                assert not factory.get_handler_registry().registry
                return {"seconds": seconds, "operations": len(waiters), "closures": 1}
            if kind == "start-stop":
                await core.stop_core()
            started = time.perf_counter()
            for _ in range(512):
                if kind == "start-stop":
                    await core.start_core()
                    await core.stop_core()
                else:
                    local = create_components()
                    await local.close_core()
            seconds = time.perf_counter() - started
            assert core.state.value == ("stopped" if kind == "start-stop" else "created")
            return {"seconds": seconds, "operations": 512}
        finally:
            await core.close_core()

    report = {
        "environment": {"python": sys.version, "platform": platform.platform(), "gc_enabled": gc.isenabled(),
                        "asyncio_debug": asyncio.get_running_loop().get_debug(), "gc_thresholds": gc.get_threshold(),
                        "source_sha256_excluding_version": source_digest.hexdigest(),
                        "driver_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                        "logging": "ERROR", "loop_lag_probe_interval_ms": 1},
        "scenarios": {}, "memory": {},
    }
    for kind in ("cold", "hot", "mutation"):
        if not wanted(f"registry/{kind}"):
            continue
        registry_round(kind)
        report["scenarios"][f"registry/{kind}"] = {
            "rounds": [registry_round(kind) for _ in range(args.repeats)],
        }

    specs = {
        "graph/shared-chain": {"count": args.count, "nodes": args.nodes, "state": "visits"},
        "graph/independent-chain": {"count": args.count, "nodes": args.nodes, "state": "visits", "independent": True},
        "graph/shared-parallel": {"count": args.count, "nodes": args.nodes, "state": "visits", "width": 4},
        "graph/independent-parallel": {"count": args.count, "nodes": args.nodes, "state": "visits", "width": 4, "independent": True},
        "state/fixed-small": {"count": 256, "nodes": 32, "state": "fixed"},
        "state/large-snapshots": {"count": 32, "nodes": 16, "state": "fixed", "payload_items": 256},
        "state/large-no-snapshots": {"count": 32, "nodes": 16, "state": "fixed", "payload_items": 256, "no_snapshot": True},
    }
    core = await fresh_core(128)
    for name, spec in specs.items():
        if not wanted(name):
            continue
        await graph_round(spec, core)
        rounds = []
        for _ in range(args.repeats):
            gc.collect()
            rounds.append(await graph_round(spec, core))
        report["scenarios"][name] = {"workload": spec, "capacity": 128, "rounds": rounds}
    for capacity in (128, 512, 1024):
        if not wanted(f"sleep/capacity-{capacity}"):
            continue
        core = await fresh_core(capacity)
        spec = {"count": 2048, "nodes": 4, "state": "fixed", "sleep": .010}
        await graph_round(spec, core)
        rounds = []
        for _ in range(args.repeats):
            gc.collect()
            rounds.append(await graph_round(spec, core))
        report["scenarios"][f"sleep/capacity-{capacity}"] = {"workload": spec, "capacity": capacity, "rounds": rounds}
    core = await fresh_core(128)
    event_kinds = ["cached-pipe"]
    if hasattr(subscription, "post_event"):
        event_kinds.append("global-post")
    for kind in event_kinds:
        if not wanted(f"event/{kind}"):
            continue
        await event_round(kind, core)
        rounds = []
        for _ in range(args.repeats):
            gc.collect()
            rounds.append(await event_round(kind, core))
        report["scenarios"][f"event/{kind}"] = {
            "workload": {"events": args.events, "queue_capacity": factory.get_event_pipe().maxsize},
            "capacity": 128, "rounds": rounds,
        }
    if wanted("event/request-reply"):
        await request_reply_round(core)
        rounds = []
        for _ in range(args.repeats):
            gc.collect()
            rounds.append(await request_reply_round(core))
        report["scenarios"]["event/request-reply"] = {
            "workload": {"roundtrips": 2048}, "capacity": 128, "rounds": rounds,
        }
    for name, handlers, background in (
        ("event/fanout-16", 16, False),
        ("event/fanout-64", 64, False),
        ("event/background-16", 16, True),
    ):
        if not wanted(name):
            continue
        await fanout_round(core, handlers, background=background)
        rounds = []
        for _ in range(args.repeats):
            gc.collect()
            rounds.append(await fanout_round(core, handlers, background=background))
        report["scenarios"][name] = {
            "workload": {"events": args.events, "handlers": handlers, "background": background},
            "capacity": 128, "rounds": rounds,
        }
    if wanted("event/getter"):
        getter_round(core)
        report["scenarios"]["event/getter"] = {
            "rounds": [getter_round(core) for _ in range(args.repeats)],
        }
    for percent in (0, 25, 50, 75, 100):
        name = f"event/mixed-wait-{percent}"
        if not wanted(name):
            continue
        await mixed_wait_round(core, percent)
        rounds = []
        for _ in range(args.repeats):
            gc.collect()
            rounds.append(await mixed_wait_round(core, percent))
        waiting = args.mixed_listeners * percent // 100
        report["scenarios"][name] = {
            "workload": {
                "events": args.mixed_events, "total_listeners": args.mixed_listeners,
                "waiting_percent": percent, "waiting_listeners": waiting,
                "normal_subscribers": args.mixed_listeners - waiting,
                "received_waiters": waiting // 2, "processed_waiters": waiting // 2,
                "matching": "half exact, half glob in each listener category",
                "normal_registration": "persistent", "wait_registration": "each event",
                "queue_capacity": factory.get_event_pipe().maxsize,
            },
            "capacity": 128, "rounds": rounds,
            "cache_audit": await mixed_wait_round(core, percent, audit=True),
        }
    if hasattr(factory, "close_core"):
        for kind in ("start-stop", "create-close", "close-waiters"):
            name = f"lifecycle/{kind}"
            if not wanted(name):
                continue
            await lifecycle_round(kind)
            rounds = []
            for _ in range(args.repeats):
                gc.collect()
                rounds.append(await lifecycle_round(kind))
            report["scenarios"][name] = {
                "workload": {"operations": 256 if kind == "close-waiters" else 512},
                "rounds": rounds,
            }
    core = await fresh_core(128)
    for name in ("state/large-snapshots", "state/large-no-snapshots"):
        if selected:
            break
        gc.collect()
        tracemalloc.start()
        await graph_round(specs[name], core)
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        report["memory"][name] = {"peak_python_MiB": peak / 2**20}
    if not selected:
        gc.collect()
        registry = ApixHandlerRegistry(ApixEventRegistry())
        tracemalloc.start()
        for index in range(30000):
            registry.get_handlers_chain_for_event(f"transient.reply.{index:032d}")
        retained, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        report["memory"]["registry/unique-names"] = {"retained_python_MiB": retained / 2**20, "peak_python_MiB": peak / 2**20, "retained_names": len(registry.cached_chain), "queried_names": 30000}
    if selected - report["scenarios"].keys():
        raise ValueError(f"Unknown or unavailable scenarios: {selected - report['scenarios'].keys()}")
    await stop(core)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


def compare(args):
    if args.baseline_source is None:
        raise SystemExit("--baseline-source is required")
    root = Path(__file__).resolve().parents[1]
    args.output.parent.mkdir(parents=True, exist_ok=True)
    workers = []
    for index, label in enumerate(("before", "after", "after", "before")):
        path = args.output.parent / f"{args.output.stem}-{index + 1}-{label}.json"
        source = args.baseline_source if label == "before" else root / "src"
        print(f"Benchmark {index + 1}/4: {label}", flush=True)
        subprocess.run([
            sys.executable, str(Path(__file__).resolve()), "--worker-source", str(source),
            "--output", str(path), "--repeats", str(args.repeats),
            "--count", str(args.count), "--nodes", str(args.nodes),
            "--events", str(args.events),
            "--registry-hot-queries", str(args.registry_hot_queries),
            "--registry-cold-queries", str(args.registry_cold_queries),
            "--mixed-listeners", str(args.mixed_listeners),
            "--mixed-events", str(args.mixed_events),
            *(argument for scenario in args.scenario or () for argument in ("--scenario", scenario)),
        ], cwd=root, check=True, timeout=240)
        workers.append({"label": label, "file": path.name, "data": json.loads(path.read_text())})
    comparison = {"order": [worker["label"] for worker in workers], "repeats_per_worker": args.repeats, "summary": {}, "memory": {}, "workers": workers}
    for label in ("before", "after"):
        fingerprints = {worker["data"]["environment"]["source_sha256_excluding_version"] for worker in workers if worker["label"] == label}
        assert len(fingerprints) == 1, f"{label} runtime changed during measurement"
    common = set.intersection(*(set(worker["data"]["scenarios"]) for worker in workers))
    comparison["unpaired_scenarios"] = sorted(set.union(*(set(worker["data"]["scenarios"]) for worker in workers)) - common)
    for name in workers[0]["data"]["scenarios"]:
        if name not in common:
            continue
        for worker in workers:
            for field in ("workload", "capacity"):
                assert worker["data"]["scenarios"][name].get(field) == workers[0]["data"]["scenarios"][name].get(field)
        summary = {}
        for label in ("before", "after"):
            rounds = [row for worker in workers if worker["label"] == label for row in worker["data"]["scenarios"][name]["rounds"]]
            summary[label] = {key: statistics.median(row[key] for row in rounds) for key in rounds[0]}
            summary[label]["samples"] = len(rounds)
            summary[label]["min_seconds"] = min(row["seconds"] for row in rounds)
            summary[label]["max_seconds"] = max(row["seconds"] for row in rounds)
        summary["elapsed_change_pct"] = (summary["after"]["seconds"] / summary["before"]["seconds"] - 1) * 100
        summary["throughput_change_pct"] = (summary["before"]["seconds"] / summary["after"]["seconds"] - 1) * 100
        comparison["summary"][name] = summary
    for name in workers[0]["data"]["memory"]:
        comparison["memory"][name] = {label: {key: statistics.median(worker["data"]["memory"][name][key] for worker in workers if worker["label"] == label) for key in workers[0]["data"]["memory"][name]} for label in ("before", "after")}
    args.output.write_text(json.dumps(comparison, indent=2) + "\n", encoding="utf-8")
    print(f"Saved {args.output}", flush=True)


if __name__ == "__main__":
    arguments = parse_args()
    if arguments.worker_source is not None:
        asyncio.run(run_worker(arguments))
    else:
        compare(arguments)
