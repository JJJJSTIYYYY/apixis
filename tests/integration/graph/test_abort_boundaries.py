"""Context state transitions and graph-owned abort cleanup have separate owners."""

import asyncio

import pytest

from apixis import Command, GraphManager, get_graph_context, subscribe


@pytest.mark.parametrize("entry", ["context", "graph"])
async def test_abort_signal_does_not_yield_and_invocation_cleans_up(entry):
    started, release, stopped = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def work(state):
        started.set()
        try:
            await release.wait()
            return {"value": "late"}
        finally:
            stopped.set()

    graph = GraphManager().add_node(work).compile_graph("work")
    context = graph.create_context({"value": "saved"})
    event_loop_advanced = False

    def advance():
        nonlocal event_loop_advanced
        event_loop_advanced = True

    invocation = asyncio.create_task(graph.invoke(graph_context=context))
    try:
        await asyncio.wait_for(started.wait(), 1)
        asyncio.get_running_loop().call_soon(advance)
        if entry == "context":
            context.abort()
        else:
            await graph.abort(context)
        assert not event_loop_advanced
        assert context.status == "aborted"
        assert context in graph._contexts
        assert context.completion.result() == {"value": "saved"}
        assert await asyncio.wait_for(invocation, 1) == {"value": "saved"}
        assert context not in graph._contexts
        assert context.steps == 0
        assert not stopped.is_set()
    finally:
        release.set()
        await asyncio.gather(invocation, return_exceptions=True)
        await asyncio.wait_for(stopped.wait(), 1)


async def test_aborting_batch_member_prevents_unstarted_siblings_and_next_nodes():
    called = []

    def first(state):
        called.append("first")
        get_graph_context().abort()
        return Command(update={"value": "late"}, goto="after")

    def sibling(state):
        called.append("sibling")
        return {}

    def after(state):
        called.append("after")
        return {}

    graph = GraphManager().add_nodes([first, sibling, after]).compile_graph(
        ["first", "sibling"],
    )
    context = graph.create_context({"value": "saved"})

    assert await graph.invoke(graph_context=context) == {"value": "saved"}
    assert called == ["first"]
    assert context.steps == 0
    assert not graph._contexts


async def test_plugin_abort_is_settled_before_node_dispatch():
    called = []

    def work(state):
        called.append("work")
        return {"value": "late"}

    graph = GraphManager().add_node(work).compile_graph("work")
    context = graph.create_context({"value": "saved"})

    @subscribe(
        graph.dispatch_name, group=graph.handler_group,
        between_handlers=(None, graph.dispatch_name),
    )
    async def abort_before_dispatch(event):
        event.context.abort()

    assert await graph.invoke(graph_context=context) == {"value": "saved"}
    assert called == []
    assert context.get_snapshot() is None
    assert not graph._contexts


async def test_stream_cancelled_before_execution_starts_does_not_register_context():
    graph = GraphManager().compile_graph(None)
    context = graph.create_context({})
    stream = graph.stream(graph_context=context)
    loop = asyncio.get_running_loop()
    previous_factory = loop.get_task_factory()

    def cancel_before_start(loop, coroutine, **kwargs):
        task = asyncio.Task(coroutine, loop=loop, **kwargs)
        task.cancel()
        return task

    loop.set_task_factory(cancel_before_start)
    try:
        with pytest.raises(asyncio.CancelledError):
            await anext(stream)
    finally:
        loop.set_task_factory(previous_factory)
        await stream.aclose()

    assert context.status == "pending"
    assert context.completion is None
    assert not graph._contexts
