"""Drain completion across resource, core, graph, stream and waiter lifetimes.

Operations under observation are joined with asyncio.wait: a test deadline must
not cancel them and then mistake injected cancellation for natural completion.
"""

import asyncio
from io import StringIO
from itertools import product

import pytest
import pytest_asyncio

from apixis import (
    CoreClosedError,
    CoreState,
    EventWaiter,
    Node,
    NodeGraph,
    ParallelNode,
    aunhandle,
    aunsubscribe,
    close_core,
    create_core,
    get_core,
    get_event_runtime_status,
    get_handler_meta,
    get_stream_writer,
    handle,
    handles,
    interrupt,
    is_registered,
    post_and_wait,
    post_event,
    start_core,
    stop_core,
    subscribe,
    subscriber,
)
from apixis.core.event import core as core_module
from apixis.core.event.base.handler import ApixEventHandler
from apixis.core.event.base.process import suspend_process
from apixis.core.event.event_pipe import ApixEventPipe


_LIMITS = list(product((1, 2, 3), repeat=2))
pytestmark = pytest.mark.parametrize(
    "event_runtime_capacity", _LIMITS, indirect=True,
    ids=[f"slots-{slots}-queue-{queue}" for slots, queue in _LIMITS],
)


@pytest.fixture
def event_runtime_capacity(request, monkeypatch):
    slots, queue = request.param
    monkeypatch.setattr(core_module, "ApixEventPipe", lambda: ApixEventPipe(maxsize=queue))
    return slots


async def _signal(event):
    """Bound setup signals without imposing cancellation on observed operations."""
    async with asyncio.timeout(2):
        await event.wait()


async def _finished(*tasks):
    _, pending = await asyncio.wait(tasks, timeout=3)
    assert not pending, [(t.get_name(), t.get_coro().__qualname__) for t in pending]


async def _pending(*tasks):
    done, _ = await asyncio.wait(tasks, timeout=0.001)
    assert not done, [(t.get_name(), t.cancelled()) for t in done]


@pytest_asyncio.fixture(params=[None, asyncio.eager_task_factory], ids=["normal", "eager"])
async def runtime(cleanup_event_runtime, monkeypatch, request):
    """Own test tasks, detect callback errors and check final ownership balance."""
    core = cleanup_event_runtime
    loop = asyncio.get_running_loop()
    old_factory, old_handler = loop.get_task_factory(), loop.get_exception_handler()
    loop.set_task_factory(request.param)
    errors, tasks, released = [], [], set()
    loop.set_exception_handler(lambda _, context: errors.append(context))
    release = ApixEventHandler._release_reference

    def checked_release(handler):
        release(handler)
        released.add(handler)
        assert handler._in_flight >= 0, handler._name

    monkeypatch.setattr(ApixEventHandler, "_release_reference", checked_release)

    def spawn(coroutine, name):
        task = asyncio.create_task(coroutine, name=name)
        tasks.append(task)
        return task

    try:
        yield core, spawn
    finally:
        try:
            cores = {core, get_core()}
            closing = [asyncio.create_task(c.close_core()) for c in cores]
            await _finished(*closing)
            for task in closing:
                task.result()
            for task in tasks:
                if not task.done():
                    task.cancel()
            if tasks:
                await _finished(*tasks)
                await asyncio.gather(*tasks, return_exceptions=True)
            assert not errors, errors
            for instance in cores:
                assert instance.state is CoreState.CLOSED
                assert not instance._event_loop._dispatch_tasks
                assert not instance._event_loop._background_handler_tasks
                assert instance._event_loop._pending_dispatch is None
                assert instance._event_loop._event_semaphore.in_use == 0
                assert not instance._handler_registry._retired_handlers
                assert instance._event_pipe.empty()
            for handler in released:
                assert handler._in_flight == 0, handler._name
                assert handler._drained is None, handler._name
                assert handler._on_drained is None, handler._name
        finally:
            loop.set_task_factory(old_factory)
            loop.set_exception_handler(old_handler)


@pytest.mark.parametrize("selector", ["name", "group", "object", "method"])
@pytest.mark.parametrize("background", [False, True])
async def test_resource_stop_retry_and_reregistration_cycles(runtime, selector, background):
    core, spawn = runtime

    @subscriber(init=False)
    class Owner:
        def __init__(self):
            self.entered, self.release, self.exited = (asyncio.Event() for _ in range(3))
            self.resource = StringIO()

        @handles("resource.work", group="resource-owner", background=background)
        async def use(self, event):
            self.resource.write("entered;")
            self.entered.set()
            await self.release.wait()
            self.resource.write("finished;")
            self.exited.set()

    owner = Owner()
    try:
        for cycle in range(2):
            handle(owner)
            name = get_handler_meta(owner.use)["name"]
            await post_event(event_name="resource.work")
            await _signal(owner.entered)
            stopping = spawn(stop_core(), f"stop-{cycle}")
            await _finished(stopping)
            stopping.result()
            assert core.state is CoreState.STOPPED

            def remove():
                if selector == "name":
                    return aunsubscribe(name, missing_ok=False)
                if selector == "group":
                    return aunsubscribe(group="resource-owner", missing_ok=False)
                return aunhandle(owner if selector == "object" else owner.use, missing_ok=False)

            first = spawn(remove(), f"interrupted-drain-{cycle}")
            await _pending(first)
            assert not is_registered(owner.use)
            first.cancel()
            await _finished(first)
            assert first.cancelled()
            drains = [spawn(remove(), f"retry-{cycle}-{i}") for i in range(3)]
            await _pending(*drains)
            assert not owner.exited.is_set()
            owner.release.set()
            await _finished(*drains)
            assert all(t.result() is None for t in drains)
            assert owner.exited.is_set()
            assert owner.resource.getvalue() == "entered;finished;"
            owner.resource.close()
            starting = spawn(start_core(), f"restart-{cycle}")
            await _finished(starting)
            starting.result()
            probe = spawn(post_and_wait(event_name="resource.work"), f"unregistered-{cycle}")
            await _finished(probe)
            assert probe.result().seen == []
            owner.resource = StringIO()
            owner.entered.clear()
            owner.release.clear()
            owner.exited.clear()
    finally:
        owner.release.set()


@pytest.mark.parametrize("background", [False, True])
async def test_core_close_waits_for_body_cleanup_notifications_and_waiter(runtime, background):
    core, spawn = runtime
    entered, body_cleanup, finish_body, notification, finish_notification = (
        asyncio.Event() for _ in range(5)
    )
    resource, calls = StringIO(), []
    waiter = EventWaiter("cleanup.never", point="processed")

    async def cancelled(event):
        assert await waiter.wait() is None
        resource.write("notification;")
        notification.set()
        await finish_notification.wait()
        calls.append("notification-ended")

    @subscribe("resource.work", name="target", background=background, on_cancelled=cancelled)
    async def use(event):
        entered.set()
        try:
            await asyncio.Future()
        finally:
            body_cleanup.set()
            await finish_body.wait()
            resource.write("body;")
            calls.append("body-ended")

    try:
        await post_event(event_name="resource.work")
        await _signal(entered)
        draining = spawn(aunsubscribe("target"), "drain-resource")
        await _pending(draining)
        closing = spawn(close_core(), "cancelled-close-caller")
        await _signal(body_cleanup)
        closing.cancel()
        await _finished(closing)
        assert closing.cancelled()
        retry = spawn(close_core(), "shared-close-retry")
        await _pending(draining, retry)
        finish_body.set()
        await _signal(notification)
        await _pending(draining, retry)
        assert calls == ["body-ended"]
        finish_notification.set()
        await _finished(draining, retry)
        draining.result()
        retry.result()
        assert calls == ["body-ended", "notification-ended"]
        assert resource.getvalue() == "body;notification;"
        resource.close()
        assert core.state is CoreState.CLOSED

        replacement = create_core()
        assert replacement is not core
        await start_core()
        probe = spawn(post_and_wait(event_name="resource.work"), "new-core-probe")
        await _finished(probe)
        assert probe.result().seen == []
        await aunsubscribe("target")
    finally:
        finish_body.set()
        finish_notification.set()
        waiter.close()


@pytest.mark.parametrize("background", [False, True])
@pytest.mark.parametrize("finish", ["restart", "close"])
async def test_full_queue_pending_capture_drain_and_blocked_publisher(runtime, background, finish):
    core, spawn = runtime
    capacity = core._event_loop._event_semaphore.capacity
    ready = asyncio.Barrier(capacity + 1)
    release_busy, entered, release_target, exited = (asyncio.Event() for _ in range(4))
    resource = StringIO()

    @subscribe("busy", group="busy")
    async def busy(event):
        await ready.wait()
        await release_busy.wait()

    @subscribe("pending", name="target", background=background)
    async def target(event):
        entered.set()
        await release_target.wait()
        resource.write("finished")
        exited.set()

    try:
        for _ in range(capacity):
            await post_event(event_name="busy")
        async with asyncio.timeout(2):
            await ready.wait()
        await post_event(event_name="pending")
        async with asyncio.timeout(2):
            while not get_event_runtime_status().event_loop.pending_dispatch:
                await asyncio.sleep(0)
        for _ in range(core._event_pipe.maxsize):
            await post_event(event_name="queued.unrelated")
        assert core._event_pipe.full()
        publisher = spawn(post_event(event_name="queued.external"), "blocked-publisher")
        stopping = spawn(stop_core(), "stop-with-pending")
        await _finished(stopping)
        stopping.result()
        draining = spawn(aunsubscribe("target", missing_ok=False), "drain-pending")
        await _pending(draining, publisher)
        release_busy.set()
        await _pending(draining, publisher)
        assert not entered.is_set()
        if finish == "restart":
            await start_core()
            await _signal(entered)
            await _pending(draining)
            release_target.set()
            await _finished(draining, publisher)
            draining.result()
            publisher.result()
            assert exited.is_set()
            assert resource.getvalue() == "finished"
        else:
            closing = spawn(close_core(), "close-with-pending")
            await _finished(draining, publisher, closing)
            draining.result()
            closing.result()
            assert isinstance(publisher.exception(), CoreClosedError)
            assert not entered.is_set()
        resource.close()
    finally:
        release_busy.set()
        release_target.set()


@pytest.mark.parametrize("finish", ["event", "waiter-close", "core-close"])
async def test_waiter_lifecycle_does_not_release_captured_listener_ownership_early(runtime, finish):
    _, spawn = runtime
    entered, release = asyncio.Event(), asyncio.Event()

    @subscribe("work", name="gate", group="business")
    async def gate(event):
        entered.set()
        await release.wait()

    waiter = EventWaiter("work", point="processed")
    try:
        await post_event(event_name="work")
        await _signal(entered)
        draining = spawn(aunsubscribe(group="global", missing_ok=False), "drain-listener")
        await _pending(draining)
        if finish == "waiter-close":
            waiter.close()
            await _pending(draining)
        if finish == "core-close":
            closing = spawn(close_core(), "close-waiter-core")
            await _finished(draining, closing)
            closing.result()
            assert await waiter.wait() is None
        else:
            release.set()
            await _finished(draining)
            if finish == "event":
                assert (await waiter.wait()).event_name == "work"
            else:
                with pytest.raises(asyncio.CancelledError):
                    await waiter.wait()
        assert draining.result() is None
    finally:
        release.set()
        waiter.close()


@pytest.mark.parametrize("mode", ["invoke", "stream"])
@pytest.mark.parametrize("finish", ["abort", "decompose", "replace", "cancel", "core-close"])
async def test_graph_termination_and_dispatch_drain_have_distinct_completion(runtime, mode, finish):
    _, spawn = runtime
    entered, run_release, cleanup, finish_cleanup, exited = (asyncio.Event() for _ in range(5))
    resource, chunks = StringIO(), []

    async def node(state):
        get_stream_writer()("entered")
        entered.set()
        try:
            await run_release.wait()
        finally:
            cleanup.set()
            await finish_cleanup.wait()
            resource.write("node-exited")
            exited.set()
        return {"late": True}

    graph = NodeGraph({"node": Node(node)}, "node")
    context = graph.create_context({"seed": 1})

    async def call():
        if mode == "invoke":
            return await graph.invoke(graph_context=context)
        async for chunk in graph.stream(graph_context=context):
            chunks.append(chunk)

    invocation = spawn(call(), "graph-invocation")
    replacement = None
    try:
        await _signal(entered)
        if finish == "abort":
            await graph.abort(context)
        elif finish == "decompose":
            graph.decompose()
        elif finish == "replace":
            replacement = NodeGraph({}, None, using_namespace=graph.namespace, exist_ok=True)
        elif finish == "cancel":
            invocation.cancel()
        if finish != "core-close":
            await _finished(invocation)
            if finish == "cancel":
                assert invocation.cancelled()
            else:
                invocation.result()
            assert context.status == "aborted"
        draining = spawn(aunsubscribe(group=graph.handler_group, missing_ok=False), "drain-graph")
        if finish == "core-close":
            closing = spawn(close_core(), "close-graph-core")
            await _signal(cleanup)
        await _pending(draining)
        assert not exited.is_set()
        run_release.set()
        await _signal(cleanup)
        await _pending(draining)
        finish_cleanup.set()
        await _finished(draining)
        draining.result()
        assert exited.is_set()
        assert resource.getvalue() == "node-exited"
        resource.close()
        if finish == "core-close":
            await _finished(closing, invocation)
            closing.result()
            assert invocation.cancelled()
        assert "late" not in context.state
        if replacement is not None:
            assert get_handler_meta(replacement.dispatch_name)["group"] == replacement.handler_group
            fresh = spawn(replacement.invoke({"fresh": True}), "replacement-graph")
            await _finished(fresh)
            assert fresh.result() == {"fresh": True}
    finally:
        run_release.set()
        finish_cleanup.set()
        graph.decompose()
        if replacement is not None:
            replacement.decompose()


async def test_stream_aclose_returns_before_node_exit_but_drain_waits(runtime):
    _, spawn = runtime
    entered, release, exited = (asyncio.Event() for _ in range(3))
    resource = StringIO()

    async def node(state):
        get_stream_writer()("first")
        entered.set()
        await release.wait()
        resource.write("done")
        exited.set()
        return {}

    graph = NodeGraph({"node": Node(node)}, "node")
    context = graph.create_context({})
    stream = graph.stream(graph_context=context)
    try:
        first = spawn(anext(stream), "first-stream-chunk")
        await _finished(first)
        assert first.result() == "first"
        await _signal(entered)
        closing = spawn(stream.aclose(), "close-stream")
        await _finished(closing)
        closing.result()
        assert context.status == "aborted"
        graph.decompose()
        draining = spawn(aunsubscribe(group=graph.handler_group, missing_ok=False), "drain-stream-node")
        await _pending(draining)
        assert not exited.is_set()
        release.set()
        await _finished(draining)
        draining.result()
        assert exited.is_set()
        assert resource.getvalue() == "done"
        resource.close()
    finally:
        release.set()
        graph.decompose()
        await stream.aclose()


@pytest.mark.parametrize("failure", ["raise", "timeout", "core-close", "raise-then-close", "timeout-then-close"])
@pytest.mark.parametrize("topology", ["batch", "parallel-node"])
async def test_parallel_node_failure_joins_sibling_cleanup_before_drain(runtime, failure, topology):
    _, spawn = runtime
    entered, trigger, cleanup, finish_cleanup, exited = (asyncio.Event() for _ in range(5))
    resource = StringIO()

    async def failing(state):
        await entered.wait()
        if failure.startswith("raise"):
            await trigger.wait()
            raise ValueError("parallel failure")
        await asyncio.Future()

    async def sibling(state):
        entered.set()
        try:
            await asyncio.Future()
        finally:
            cleanup.set()
            await finish_cleanup.wait()
            resource.write("sibling-cleaned")
            exited.set()

    if topology == "batch":
        graph = NodeGraph(
            {"failing": Node(failing, timeout=0.05 if failure.startswith("timeout") else None),
             "sibling": Node(sibling)},
            ["failing", "sibling"],
        )
    else:
        graph = NodeGraph(
            {"parallel": ParallelNode([failing, sibling], timeout=0.05 if failure.startswith("timeout") else None)},
            "parallel",
        )
    context = graph.create_context({})
    invocation = spawn(graph.invoke(graph_context=context), "parallel-invocation")
    try:
        await _signal(entered)
        draining = spawn(aunsubscribe(group=graph.handler_group), "drain-parallel")
        await _pending(draining)
        if failure == "core-close":
            closing = spawn(close_core(), "close-parallel-core")
        else:
            trigger.set()
        await _signal(cleanup)
        if failure.endswith("then-close"):
            closing = spawn(close_core(), "close-during-sibling-cleanup")
        await _pending(draining, invocation)
        assert not exited.is_set()
        finish_cleanup.set()
        await _finished(draining, invocation)
        draining.result()
        assert exited.is_set()
        assert resource.getvalue() == "sibling-cleaned"
        resource.close()
        if failure == "core-close" or failure.endswith("then-close"):
            await _finished(closing)
            closing.result()
            assert invocation.cancelled()
        else:
            with pytest.raises(ValueError if failure == "raise" else TimeoutError):
                invocation.result()
            assert context.status == "failed"
    finally:
        trigger.set()
        finish_cleanup.set()
        graph.decompose()


@pytest.mark.parametrize("finish", ["resolve", "abort", "core-close"])
async def test_interrupt_wait_and_owned_hook_drain_until_resolution_or_abort(runtime, finish):
    _, spawn = runtime
    accepted, exited = asyncio.Event(), asyncio.Event()
    resource, blocks = StringIO(), []

    async def node(state):
        try:
            answer = await interrupt()
            return {"answer": answer}
        finally:
            resource.write("node-left-interrupt")
            exited.set()

    graph = NodeGraph({"node": Node(node)}, "node")

    @graph.add_interrupted_hook
    async def hook(block):
        block.accept()
        blocks.append(block)
        accepted.set()

    context = graph.create_context({})
    invocation = spawn(graph.invoke(graph_context=context), "interrupted-invocation")
    try:
        await _signal(accepted)
        # Remove the already-running dispatch handler; the pending Block
        # still owns business progress and is deliberately not auto-resolved.
        draining = spawn(aunsubscribe(graph.dispatch_name), "drain-interrupted-node")
        await _pending(draining, invocation)
        assert not exited.is_set()
        if finish == "resolve":
            # Abort the context first so successful Block resolution cannot
            # require another dispatch through the removed handler.
            await graph.abort(context)
            blocks[0].resolve("answer")
        elif finish == "abort":
            await graph.abort(context)
        else:
            closing = spawn(close_core(), "close-interrupted-core")
        await _finished(draining, invocation)
        draining.result()
        assert exited.is_set()
        assert resource.getvalue() == "node-left-interrupt"
        resource.close()
        if finish == "core-close":
            await _finished(closing)
            closing.result()
            assert invocation.cancelled()
        else:
            invocation.result()
            assert context.status == "aborted"
    finally:
        graph.decompose()


async def test_draining_graph_handler_does_not_complete_the_graph_invocation(runtime):
    """Draining callback resources does not invent a missing graph terminal event."""
    _, spawn = runtime
    entered, release, exited = (asyncio.Event() for _ in range(3))

    async def node(state):
        entered.set()
        await release.wait()
        exited.set()
        return {"done": True}

    graph = NodeGraph({"node": Node(node)}, "node")
    context = graph.create_context({})
    invocation = spawn(graph.invoke(graph_context=context), "graph-with-removed-dispatch")
    try:
        await _signal(entered)
        draining = spawn(aunsubscribe(group=graph.handler_group), "drain-without-abort")
        await _pending(draining)
        release.set()
        await _finished(draining)
        draining.result()
        assert exited.is_set()
        await _pending(invocation)
        assert context.status == "running"
        # The application owns graph termination separately from handler drain.
        graph.decompose()
        await _finished(invocation)
        invocation.result()
        assert context.status == "aborted"
    finally:
        release.set()
        graph.decompose()


@pytest.mark.parametrize("kind", ["handler", "graph"])
@pytest.mark.parametrize("child", [False, True])
async def test_self_drain_dependency_requires_external_cancellation(runtime, kind, child):
    """Document unsupported self-joins and prove core closure can break the cycle."""
    _, spawn = runtime
    entered, exited = asyncio.Event(), asyncio.Event()
    returned = []
    graph = invocation = None

    async def work(state):
        entered.set()
        try:
            operation = (
                aunsubscribe("self-join") if kind == "handler"
                else aunsubscribe(group=graph.handler_group)
            )
            if child:
                await asyncio.create_task(operation)
            else:
                await operation
            returned.append(True)
        finally:
            exited.set()
        if kind == "graph":
            return {}

    try:
        if kind == "handler":
            subscribe("self-join", name="self-join")(work)
            await post_event(event_name="self-join")
        else:
            graph = NodeGraph({"work": Node(work)}, "work")
            invocation = spawn(graph.invoke({}), "self-joining-graph")
        await _signal(entered)
        async with asyncio.timeout(2):
            while is_registered("self-join" if kind == "handler" else graph.dispatch_name):
                await asyncio.sleep(0)
        assert not exited.is_set()
        closing = spawn(close_core(), "break-self-join")
        await _finished(closing)
        closing.result()
        assert exited.is_set()
        assert returned == []
        if invocation is not None:
            await _finished(invocation)
            assert invocation.cancelled()
    finally:
        if graph is not None:
            graph.decompose()


async def test_many_rpc_graphs_retire_replace_and_drain_with_shared_resources(runtime):
    _, spawn = runtime
    graph_count, calls_per_graph = 4, 6
    total = graph_count * calls_per_graph
    all_entered, release = asyncio.Event(), asyncio.Event()
    service_resource, graph_resource = StringIO(), StringIO()
    entered, service_exits, node_exits = [], [], []

    @subscriber(init=False)
    class Service:
        @handles("service.work", group="service")
        async def call(self, event):
            entered.append(event.context)
            if len(entered) == total:
                all_entered.set()
            async with suspend_process():
                await release.wait()
            service_resource.write("s")
            service_exits.append(event.context)

    service = Service()
    handle(service)

    async def node(state):
        reply = await post_and_wait(event_name="service.work", context=state["id"])
        assert not reply.error_stack
        graph_resource.write("n")
        node_exits.append(state["id"])
        return {"late": True}

    graphs = [NodeGraph({"node": Node(node)}, "node") for _ in range(graph_count)]
    invocations = [
        spawn(graph.invoke({"id": (index, call)}), f"rpc-graph-{index}-{call}")
        for index, graph in enumerate(graphs) for call in range(calls_per_graph)
    ]
    replacements = []
    try:
        await _signal(all_entered)
        first = spawn(aunhandle(service), "interrupted-service-drain")
        await _pending(first)
        first.cancel()
        await _finished(first)
        assert first.cancelled()
        service_drain = spawn(aunhandle(service, missing_ok=False), "service-drain-retry")
        for graph in graphs:
            graph.decompose()
            replacements.append(NodeGraph({}, None, using_namespace=graph.namespace))
        graph_drains = [
            spawn(aunsubscribe(group=g.handler_group, missing_ok=False), f"old-graph-drain-{i}")
            for i, g in enumerate(graphs)
        ]
        await _finished(*invocations)
        assert all("late" not in task.result() for task in invocations)
        await _pending(service_drain, *graph_drains)
        assert service_exits == node_exits == []
        release.set()
        await _finished(service_drain, *graph_drains)
        assert service_drain.result() is None
        assert all(t.result() is None for t in graph_drains)
        assert sorted(entered) == sorted(service_exits) == sorted(node_exits)
        assert len(node_exits) == total
        assert service_resource.getvalue() == "s" * total
        assert graph_resource.getvalue() == "n" * total
        service_resource.close()
        graph_resource.close()
        fresh = [spawn(g.invoke({"fresh": i}), f"new-graph-{i}") for i, g in enumerate(replacements)]
        await _finished(*fresh)
        assert [t.result() for t in fresh] == [{"fresh": i} for i in range(graph_count)]
        assert all(get_handler_meta(g.dispatch_name)["group"] == g.handler_group for g in replacements)
    finally:
        release.set()
        for graph in (*graphs, *replacements):
            graph.decompose()


@pytest.mark.parametrize("lend_capacity", [False, True], ids=["held-slot", "lent-slot"])
async def test_nested_graphs_keep_independent_drain_ownership(runtime, lend_capacity):
    core, spawn = runtime
    entered, release, inner_exited, outer_exited = (asyncio.Event() for _ in range(4))
    inner_resource, outer_resource = StringIO(), StringIO()

    async def inner_node(state):
        entered.set()
        if lend_capacity:
            async with suspend_process():
                await release.wait()
        else:
            await release.wait()
        inner_resource.write("inner-exited")
        inner_exited.set()
        return {}

    inner = NodeGraph({"inner": Node(inner_node)}, "inner")

    async def outer_node(state):
        await inner.invoke({})
        outer_resource.write("outer-exited")
        outer_exited.set()
        return {}

    outer = NodeGraph({"outer": Node(outer_node)}, "outer")
    invocation = spawn(outer.invoke({}), "nested-invocation")
    try:
        await _signal(entered)
        outer.decompose()
        inner.decompose()
        outer_drain = spawn(aunsubscribe(group=outer.handler_group), "drain-outer")
        inner_drain = spawn(aunsubscribe(group=inner.handler_group), "drain-inner")
        await _finished(invocation)
        invocation.result()
        outer_can_resume = lend_capacity or core._event_loop._event_semaphore.capacity > 1
        if outer_can_resume:
            await _finished(outer_drain)
            outer_drain.result()
            assert outer_exited.is_set()
            assert outer_resource.getvalue() == "outer-exited"
            outer_resource.close()
        else:
            # The inner node still holds the sole slot needed by the outer
            # invocation's permit recovery. Its release is a real dependency.
            await _pending(outer_drain)
            assert not outer_exited.is_set()
        assert not inner_exited.is_set()
        await _pending(inner_drain)
        release.set()
        await _finished(inner_drain, outer_drain)
        inner_drain.result()
        outer_drain.result()
        assert outer_exited.is_set()
        assert inner_exited.is_set()
        if not outer_can_resume:
            assert outer_resource.getvalue() == "outer-exited"
            outer_resource.close()
        assert inner_resource.getvalue() == "inner-exited"
        inner_resource.close()
    finally:
        release.set()
        inner.decompose()
        outer.decompose()


@pytest.mark.parametrize("mode", ["invoke", "stream"])
@pytest.mark.parametrize("phase", ["queued", "pending", "not-started"])
async def test_core_close_drains_graph_captures_before_node_start(runtime, monkeypatch, mode, phase):
    core, spawn = runtime
    capacity = core._event_loop._event_semaphore.capacity
    ready, release = asyncio.Barrier(capacity + 1), asyncio.Event()
    captured, calls, cancelled = asyncio.Event(), [], []

    @subscribe("busy", group="busy")
    async def busy(event):
        await ready.wait()
        await release.wait()

    def node(state):
        calls.append(True)
        return {}

    graph = NodeGraph({"node": Node(node)}, "node")
    context = graph.create_context({})

    async def call():
        if mode == "invoke":
            return await graph.invoke(graph_context=context)
        return [item async for item in graph.stream(graph_context=context)]

    try:
        if phase == "queued":
            await stop_core()
        elif phase == "pending":
            for _ in range(capacity):
                await post_event(event_name="busy")
            async with asyncio.timeout(2):
                await ready.wait()
        else:
            original = asyncio.create_task
            loop = asyncio.get_running_loop()

            def cancel_before_start(coroutine, *args, **kwargs):
                if coroutine.cr_code.co_name != "_dispatch_event":
                    return original(coroutine, *args, **kwargs)
                factory = loop.get_task_factory()
                loop.set_task_factory(None)
                try:
                    task = original(coroutine, *args, **kwargs)
                finally:
                    loop.set_task_factory(factory)
                task.cancel()
                cancelled.append(task)
                captured.set()
                return task

            monkeypatch.setattr(asyncio, "create_task", cancel_before_start)
        invocation = spawn(call(), "unstarted-graph-invocation")
        if phase == "not-started":
            await _signal(captured)
        else:
            async with asyncio.timeout(2):
                while not (
                    get_event_runtime_status().event_queue_size if phase == "queued"
                    else get_event_runtime_status().event_loop.pending_dispatch
                ):
                    await asyncio.sleep(0)
        draining = spawn(aunsubscribe(group=graph.handler_group, missing_ok=False), "drain-unstarted-graph")
        if phase == "pending":
            await _pending(draining)
        else:
            await _finished(draining)
            draining.result()
            await _pending(invocation)
        closing = spawn(close_core(), "close-unstarted-graph")
        await _finished(closing, draining, invocation)
        closing.result()
        draining.result()
        assert invocation.cancelled()
        assert context.completion.cancelled()
        assert calls == []
        assert all(task.cancelled() for task in cancelled)
    finally:
        release.set()
        graph.decompose()


async def test_unrelated_background_work_does_not_hold_foreground_resource_drain(runtime):
    _, spawn = runtime
    background_entered, release_background = asyncio.Event(), asyncio.Event()
    background_exited = asyncio.Event()
    resource = StringIO()

    @subscribe("work", name="foreground", group="foreground", priority=10)
    async def foreground(event):
        resource.write("foreground-done")

    @subscribe("work", name="background", group="background", background=True)
    async def background(event):
        background_entered.set()
        await release_background.wait()
        background_exited.set()

    try:
        await post_event(event_name="work")
        await _signal(background_entered)
        draining = spawn(aunsubscribe("foreground"), "drain-foreground-only")
        await _finished(draining)
        draining.result()
        assert resource.getvalue() == "foreground-done"
        resource.close()
        assert not background_exited.is_set()
        assert is_registered("background")
        release_background.set()
        other = spawn(aunsubscribe("background"), "drain-background-only")
        await _finished(other)
        other.result()
        assert background_exited.is_set()
    finally:
        release_background.set()


async def test_closed_core_graph_drain_cannot_affect_reused_namespace_on_new_core(runtime):
    old_core, spawn = runtime
    entered, cleanup, finish_cleanup, exited = (asyncio.Event() for _ in range(4))
    old_resource = StringIO()

    async def old_node(state):
        entered.set()
        try:
            await asyncio.Future()
        finally:
            cleanup.set()
            await finish_cleanup.wait()
            old_resource.write("old-cleaned")
            exited.set()

    old = NodeGraph({"old": Node(old_node)}, "old")
    invocation = spawn(old.invoke({}), "old-core-graph")
    replacement = None
    release_new = asyncio.Event()
    try:
        await _signal(entered)
        draining = spawn(aunsubscribe(group=old.handler_group), "old-core-drain")
        closing = spawn(close_core(), "close-old-core")
        await _signal(cleanup)
        await _pending(draining, closing)
        finish_cleanup.set()
        await _finished(draining, closing, invocation)
        draining.result()
        closing.result()
        assert invocation.cancelled()
        assert exited.is_set()
        assert old_resource.getvalue() == "old-cleaned"
        old_resource.close()
        new_core = create_core()
        assert new_core is not old_core
        await start_core()
        new_entered = asyncio.Event()

        async def new_node(state):
            new_entered.set()
            await release_new.wait()
            return {"new": True}

        replacement = NodeGraph(
            {"new": Node(new_node)}, "new", using_namespace=old.namespace, exist_ok=True,
        )
        fresh = spawn(replacement.invoke({}), "new-core-graph")
        await _signal(new_entered)
        old_again = spawn(aunsubscribe(group=old.handler_group), "old-group-on-new-core")
        await _finished(old_again)
        assert old_again.result() is None
        assert not fresh.done()
        assert get_handler_meta(replacement.dispatch_name)["group"] == replacement.handler_group
        old.decompose()
        release_new.set()
        await _finished(fresh)
        assert fresh.result() == {"new": True}
    finally:
        finish_cleanup.set()
        release_new.set()
        old.decompose()
        if replacement is not None:
            replacement.decompose()


async def test_graph_node_cleanup_must_not_wait_for_the_core_that_is_joining_it(runtime):
    """Observe the documented child-to-owner cycle without timing it out as success."""
    _, spawn = runtime
    entered, cleanup, exited = (asyncio.Event() for _ in range(3))
    node_tasks, returned = [], []

    async def node(state):
        node_tasks.append(asyncio.current_task())
        entered.set()
        try:
            await asyncio.Future()
        finally:
            cleanup.set()
            try:
                await close_core()
                returned.append(True)
            finally:
                exited.set()

    graph = NodeGraph({"node": Node(node)}, "node")
    invocation = spawn(graph.invoke({}), "node-awaiting-owner-close")
    try:
        await _signal(entered)
        draining = spawn(aunsubscribe(group=graph.handler_group), "drain-owner-cycle")
        closing = spawn(close_core(), "close-owner-cycle")
        await _signal(cleanup)
        await _pending(draining, closing)
        assert not exited.is_set()
        # Explicitly break the invalid application dependency. The test's
        # observation deadline never cancels either operation under test.
        node_tasks[0].cancel()
        await _finished(draining, closing, invocation)
        draining.result()
        closing.result()
        assert invocation.cancelled()
        assert exited.is_set()
        assert returned == []
    finally:
        for task in node_tasks:
            if not task.done():
                task.cancel()
        graph.decompose()
