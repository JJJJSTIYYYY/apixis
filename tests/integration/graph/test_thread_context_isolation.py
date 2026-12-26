"""Graph invocation bindings stay local when business context crosses threads."""

import asyncio
from contextvars import ContextVar

import pytest

from apixis import (
    GraphManager,
    close_core,
    create_core,
    get_current_namespace,
    get_current_run_id,
    get_graph_context,
    get_stream_writer,
    start_core,
)


_request_context = ContextVar("thread_graph_test_request", default=None)


@pytest.fixture
def event_runtime_capacity():
    return 2


@pytest.mark.parametrize(
    "task_factory", [None, asyncio.eager_task_factory], ids=["default", "eager"],
)
async def test_thread_workers_bind_their_own_graphs_and_preserve_caller_bindings(
    task_factory,
):
    owner_loop = asyncio.get_running_loop()
    previous_factory = owner_loop.get_task_factory()
    owner_loop.set_task_factory(task_factory)
    parent_core = create_core()
    parent_nodes_entered = asyncio.Barrier(2)
    request = object()
    request_token = _request_context.set(request)
    getters = (
        get_graph_context, get_current_namespace, get_current_run_id,
        get_stream_writer,
    )

    def assert_no_graph_binding():
        for getter in getters:
            try:
                getter()
            except RuntimeError as exc:
                assert "only available" in str(exc)
            else:
                # Raise an ordinary assertion so node execution reports this
                # failure through its graph completion rather than timing out.
                raise AssertionError(f"{getter.__name__} exposed a foreign graph binding")

    async def node(state):
        parent_context = get_graph_context()
        parent_run_id = get_current_run_id()
        parent_writer = get_stream_writer()
        assert _request_context.get() is request
        parent_writer((state["value"], "before"))
        await parent_nodes_entered.wait()

        def worker():
            async def run():
                asyncio.get_running_loop().set_task_factory(task_factory)
                assert create_core() is not parent_core
                child_graph = None
                try:
                    # Ordinary business context still propagates to_thread;
                    # the parent's live graph binding must not propagate.
                    assert _request_context.get() is request
                    assert_no_graph_binding()

                    async def child_node(child_state):
                        context = get_graph_context()
                        run_id = get_current_run_id()
                        writer = get_stream_writer()
                        assert context is not parent_context
                        assert context.graph_id == child_graph.graph_id
                        assert get_current_namespace() == "thread.context"
                        assert run_id != parent_run_id
                        assert writer is not parent_writer
                        await asyncio.sleep(0)
                        # Concurrent invocations in this worker thread must
                        # retain distinct task-local bindings after yielding.
                        assert get_graph_context() is context
                        assert get_current_run_id() == run_id
                        assert get_stream_writer() is writer
                        assert _request_context.get() is request
                        writer(child_state["value"])
                        return {}

                    child_graph = (
                        GraphManager().add_node(child_node, "child")
                        .compile_graph("child", using_namespace="thread.context")
                    )
                    await start_core()

                    async def collect(value):
                        return [
                            chunk async for chunk in child_graph.stream({"value": value})
                        ]

                    chunks = await asyncio.gather(collect("left"), collect("right"))
                    assert chunks == [["left"], ["right"]]
                    assert_no_graph_binding()
                finally:
                    if child_graph is not None:
                        child_graph.decompose()
                    await close_core()

            asyncio.run(run())

        await asyncio.to_thread(worker)
        assert get_graph_context() is parent_context
        assert get_current_namespace() == "thread.context"
        assert get_current_run_id() == parent_run_id
        assert get_stream_writer() is parent_writer
        parent_writer((state["value"], "after"))
        return {}

    graph = (
        GraphManager().add_node(node)
        .compile_graph("node", using_namespace="thread.context")
    )
    try:
        async def collect(value):
            return [chunk async for chunk in graph.stream({"value": value})]

        async with asyncio.timeout(8):
            chunks = await asyncio.gather(collect("first"), collect("second"))
        assert chunks == [
            [("first", "before"), ("first", "after")],
            [("second", "before"), ("second", "after")],
        ]
        assert_no_graph_binding()
    finally:
        graph.decompose()
        _request_context.reset(request_token)
        owner_loop.set_task_factory(previous_factory)
