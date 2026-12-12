import asyncio
import gc
import hashlib
import json
import platform
import weakref
from pathlib import Path
from statistics import median
from time import perf_counter

from apixis import (
    Command, EventType, EventWaiter, GraphManager, close_core, create_core,
    post_and_wait, post_event, start_core,
)
from apixis.core.event.base.handler import ApixEventHandler
from apixis.core.event.factory import get_handler_registry
from apixis.core.event.handler_registry.registry import ApixHandlerRegistry
from apixis.core.event.event_registry import ApixEventRegistry
from apixis.core.graph.node import BaseNode
from apixis.core.graph.utils.namespace import get_graph_namespace


async def drain(core):
    await core._event_pipe.join()
    while core._event_loop._dispatch_tasks:
        await asyncio.gather(*tuple(core._event_loop._dispatch_tasks), return_exceptions=True)
        await asyncio.sleep(0)


async def gather_probe():
    original = BaseNode._gather_tasks_in_order

    async def direct_single(tasks):
        if len(tasks) == 1:
            caller = asyncio.current_task()
            cancellations = caller.cancelling()
            try:
                result = await tasks[0]
                if caller.cancelling() > cancellations:
                    raise asyncio.CancelledError
                return [result]
            except BaseException:
                if not tasks[0].done():
                    tasks[0].cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                raise
        return await original(tasks)

    create_core()
    await start_core()
    rows = {}
    for snapshots in (False, True):
        def work(state):
            count = state['count'] + 1
            return Command({'count': count}, 'work' if count < 8 else None)

        with GraphManager().add_node(work).compile_graph('work', no_snapshot=not snapshots) as graph:
            for mode in ('original', 'direct', 'direct', 'original', 'original', 'direct', 'direct', 'original'):
                BaseNode._gather_tasks_in_order = staticmethod(original if mode == 'original' else direct_single)
                for _ in range(20):
                    assert await graph.invoke({'count': 0}) == {'count': 8}
                gc.collect()
                started = perf_counter()
                for _ in range(1000):
                    assert await graph.invoke({'count': 0}) == {'count': 8}
                rows.setdefault(f'{snapshots=}/{mode}', []).append(perf_counter() - started)
    BaseNode._gather_tasks_in_order = staticmethod(original)
    await close_core()
    return {key: {'samples_s': values, 'median_s': median(values)} for key, values in rows.items()}


async def namespace_probe():
    create_core()
    rows = []
    for count in (1, 100, 1000, 5000):
        graphs = [GraphManager().compile_graph(None) for _ in range(count)]
        target_id = graphs[-1].graph_id
        samples = []
        queries = max(1000, 100000 // count)
        for _ in range(5):
            started = perf_counter()
            for _ in range(queries):
                assert get_graph_namespace(target_id) == graphs[-1].namespace
            samples.append((perf_counter() - started) / queries * 1e6)
        started = perf_counter()
        for graph in graphs:
            graph.decompose()
        rows.append({'graphs': count, 'lookup_median_us': median(samples), 'decompose_s': perf_counter() - started})
    await close_core()
    return rows


async def waiter_probe():
    rows = []
    for cached_names in (0, 1024, 8192):
        for kind in ('exact', 'glob'):
            samples = []
            for _ in range(5):
                core = create_core()
                await start_core()
                registry = get_handler_registry()
                anchor = EventWaiter('anchor')
                for index in range(cached_names):
                    await post_event(event_name=f'unrelated.{index}', event_type=EventType.TRANSIENT)
                await drain(core)
                assert len(registry._waiter_cache._chains) == cached_names
                started = perf_counter()
                for index in range(50):
                    name = f'response.{index}' + ('.*' if kind == 'glob' else '')
                    waiter = EventWaiter(name)
                    waiter.close()
                samples.append(perf_counter() - started)
                anchor.close()
                await close_core()
            rows.append({'cached_names': cached_names, 'kind': kind, 'pairs': 50, 'median_ms': median(samples) * 1000})
    return rows


async def empty_waiter_cache_probe():
    create_core()
    registry = get_handler_registry()
    original = registry._waiter_cache.get
    calls = []

    def counted(name):
        calls.append(name)
        return original(name)

    registry._waiter_cache.get = counted
    for index in range(8192):
        registry.get_handlers_chain_for_event(f'event.{index}')
    result = {'get_calls_without_waiters': len(calls), 'retained_empty_waiter_chains': len(registry._waiter_cache._chains)}
    await close_core()
    return result


async def partial_payload_probe():
    class Payload:
        def __init__(self):
            self.data = bytearray(4 * 1024 * 1024)

    rows = []
    for outcome in ('explicit_close', 'timeout', 'core_close'):
        create_core()
        await start_core()
        payload = Payload()
        reference = weakref.ref(payload)
        waiter = EventWaiter(['partial.ready', 'never.ready'], time_out=0.02 if outcome == 'timeout' else None)
        await post_and_wait(event_name='partial.ready', context=payload)
        del payload
        if outcome == 'core_close':
            await close_core()
            assert await waiter.wait() is None
        elif outcome == 'timeout':
            try:
                await waiter.wait()
            except TimeoutError:
                pass
            await close_core()
        else:
            waiter.close()
            await close_core()
        await asyncio.sleep(0)
        gc.collect()
        row = {'outcome': outcome, 'terminal': not waiter.active, 'payload_retained_with_waiter': reference() is not None}
        del waiter
        gc.collect()
        row['payload_retained_after_deleting_waiter'] = reference() is not None
        rows.append(row)
    return rows


async def group_removal_probe():
    async def noop(event):
        pass

    rows = []
    for count in (1000, 5000, 20000):
        samples = []
        for _ in range(3):
            registry = ApixHandlerRegistry(ApixEventRegistry())
            for index in range(count):
                handler = ApixEventHandler(noop, name=f'h.{index}', group='batch')
                handler._priority = 1
                handler._subscribe = (f'e.{index}',)
                registry.register_handler(handler)
            started = perf_counter()
            registry.unregister_group('batch')
            samples.append(perf_counter() - started)
            assert not registry.registry and not registry.priority_buckets
        rows.append({'handlers': count, 'samples_s': samples, 'median_s': median(samples)})
    return rows


async def main():
    report = {'python': platform.python_version(), 'platform': platform.platform()}
    source = Path(__import__('apixis').__file__).parent
    digest = hashlib.sha256()
    for path in sorted(source.rglob('*.py')):
        if path.name != '_version.py':
            digest.update(str(path.relative_to(source)).encode())
            digest.update(path.read_bytes())
    report['source_sha256_excluding_version'] = digest.hexdigest()
    report['driver_sha256'] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    for name, probe in (
        ('gather', gather_probe), ('namespace', namespace_probe),
        ('waiter_churn', waiter_probe), ('empty_waiter_cache', empty_waiter_cache_probe),
        ('partial_payload', partial_payload_probe), ('group_removal', group_removal_probe),
    ):
        report[name] = await probe()
        print(name, json.dumps(report[name]), flush=True)
    Path('/private/tmp/apixis-2026-12-13-optimization-probe.json').write_text(json.dumps(report, indent=2))


asyncio.run(main())
