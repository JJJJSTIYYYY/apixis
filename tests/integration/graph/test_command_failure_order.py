"""Commit boundaries when custom nodes return malformed command data."""

import asyncio

import pytest

from apixis import BaseNode, Command, GraphManager
from apixis.core.event import CoreClosedError


class ResultNode(BaseNode):
    def __init__(self, name, result):
        self.name = name
        self.result = result

    async def execute(self, state):
        return self.result


@pytest.mark.parametrize(
    ("second_result", "expected_state", "message"),
    [
        pytest.param(
            {"second": 1}, {"first": 0, "second": 0}, "must return a Command", id="mapping-result",
        ),
        pytest.param(
            [[Command(update={"second": 1})]],
            {"first": 0, "second": 0}, "must return a Command", id="nested-command-list",
        ),
        pytest.param(
            [Command(update={"second": 1}), None],
            {"first": 0, "second": 0}, "must return a Command", id="mixed-command-list",
        ),
        pytest.param(
            Command(update=[]),
            {"first": 1, "second": 0}, "Command.update must be a dict", id="invalid-update",
        ),
        pytest.param(
            Command(update={"second": 1}, goto=42),
            {"first": 1, "second": 1}, "Command.goto must be a string or None", id="invalid-goto",
        ),
    ],
)
async def test_custom_node_failure_preserves_the_correct_commit_boundary(
    second_result, expected_state, message,
):
    """Result shapes reject the batch; command errors retain prior writes."""
    initial = {"first": 0, "second": 0}
    graph = (
        GraphManager()
        .add_node(ResultNode("first", Command(update={"first": 1})))
        .add_node(ResultNode("second", second_result))
        .compile_graph(["first", "second"])
    )
    context = graph.create_context(initial)

    with pytest.raises(TypeError, match=message):
        await graph.invoke(graph_context=context)

    assert context.state == expected_state
    assert initial == {"first": 0, "second": 0}
    assert context.status == "failed"
    assert context.steps == 0
    checkpoint = context.get_snapshot()
    assert checkpoint["state"] == {"first": 0, "second": 0}
    assert checkpoint["target_node_name"] == ["first", "second"]


async def test_custom_command_lists_keep_their_source_node_for_conflicts():
    """One node may overwrite its field before a sibling's write conflicts."""
    initial = {"first": 0, "second": 0}
    graph = (
        GraphManager()
        .add_node(ResultNode("first", [
            Command(update={"first": 1}), Command(update={"first": 2}),
        ]))
        .add_node(ResultNode("second", Command(update={"first": 3})))
        .compile_graph(["first", "second"])
    )
    context = graph.create_context(initial)

    with pytest.raises(ValueError, match="non-AutoMerge state field `first`"):
        await graph.invoke(graph_context=context)

    assert context.state == {"first": 2, "second": 0}
    assert context.get_snapshot()["state"] == {"first": 0, "second": 0}
    assert context.status == "failed"


async def test_core_closing_rejects_node_updates_before_commit(
    cleanup_event_runtime, monkeypatch,
):
    """Closing admission wins even while asynchronous cleanup is still pending."""
    core = cleanup_event_runtime
    node_started, release_node = asyncio.Event(), asyncio.Event()
    cleanup_started, release_cleanup = asyncio.Event(), asyncio.Event()
    close_event_loop = core._event_loop.close

    async def delay_cleanup():
        # Hold the cleanup boundary so the graph observes CLOSING, not CLOSED.
        cleanup_started.set()
        await release_cleanup.wait()
        await close_event_loop()

    monkeypatch.setattr(core._event_loop, "close", delay_cleanup)

    async def work(state):
        node_started.set()
        await release_node.wait()
        return {"first": 1}

    graph = GraphManager().add_node(work).compile_graph("work")
    context = graph.create_context({"first": 0})
    invocation = asyncio.create_task(graph.invoke(graph_context=context))
    closing = None
    try:
        await asyncio.wait_for(node_started.wait(), 1)
        closing = asyncio.create_task(core.close_core())
        await asyncio.wait_for(cleanup_started.wait(), 1)
        release_node.set()
        with pytest.raises(CoreClosedError):
            await asyncio.wait_for(invocation, 1)
        assert context.state == {"first": 0}
        assert context.steps == 0
        assert context.get_snapshot()["state"] == {"first": 0}
    finally:
        release_node.set()
        release_cleanup.set()
        tasks = [invocation] if closing is None else [invocation, closing]
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 1)
