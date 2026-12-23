"""IMPORTANT retries and graph node sequencing through the event runtime."""

import asyncio

import pytest

from apixis import (
    Command,
    EventType,
    GraphManager,
    post_and_wait,
    subscribe,
)


pytestmark = [
    pytest.mark.asyncio(loop_scope="session"),
    pytest.mark.parametrize("event_runtime_capacity", [1, 2], indirect=True),
]


async def test_node_waits_for_important_retry_and_accepted_tail_before_next_node():
    trace = []
    events = []
    tail_started, release_tail = asyncio.Event(), asyncio.Event()

    @subscribe("graph.important.work", idempotent="depends_on")
    async def process(event):
        events.append(event)
        trace.append(f"attempt-{len(events)}")
        if len(events) == 2:
            event.context["result"] = "ready"
            event.accept()

    async def accepted_tail(event):
        trace.append("tail-start")
        tail_started.set()
        await release_tail.wait()
        trace.append("tail-finish")

    @subscribe(
        "graph.important.work",
        between_handlers=(process.__name__, None),
        on_accepted=accepted_tail,
        idempotent="depends_on",
    )
    async def tail(event):
        pass

    async def prepare(state):
        trace.append("prepare")
        event = await post_and_wait(
            event_type=(EventType.WORKFLOW, EventType.IMPORTANT),
            event_name="graph.important.work",
            context={},
            time_out=1,
        )
        trace.append("prepared")
        assert event.accepted
        return Command(update={"result": event.context["result"]}, goto="finish")

    def finish(state):
        trace.append("finish")
        assert state["result"] == "ready"
        return {"finished": True}

    graph = GraphManager().add_nodes([prepare, finish]).compile_graph("prepare")
    invocation = asyncio.create_task(graph.invoke({}))
    try:
        async with asyncio.timeout(2):
            await tail_started.wait()
            assert not invocation.done()
            assert trace == ["prepare", "attempt-1", "attempt-2", "tail-start"]
            release_tail.set()
            assert await invocation == {"result": "ready", "finished": True}
    finally:
        release_tail.set()
        if not invocation.done():
            invocation.cancel()
        await asyncio.gather(invocation, return_exceptions=True)

    assert events[0] is events[1]
    assert trace == [
        "prepare", "attempt-1", "attempt-2", "tail-start", "tail-finish",
        "prepared", "finish",
    ]
