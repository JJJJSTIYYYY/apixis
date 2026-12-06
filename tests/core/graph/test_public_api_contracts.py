"""Explicit graph API inputs do not depend on hidden defaults."""

import asyncio
from dataclasses import dataclass
from typing import Annotated

import pytest

from apixis import (
    AutoMerge, GraphManager, Node, get_graph_dispatch_name,
    get_graph_interrupted_name, interrupted_hook,
)


@pytest.mark.parametrize("override", ["omitted", None, 0])
async def test_registration_distinguishes_inherited_and_disabled_timeout(override):
    release = asyncio.Event()

    async def work(state):
        await release.wait()
        return {"finished": True}

    node = Node(work, timeout=0.005)
    manager = GraphManager()
    if override == "omitted":
        manager.add_node(node)
    else:
        manager.add_node(node, timeout=override)
    graph = manager.compile_graph("work")
    timer = asyncio.get_running_loop().call_later(0.03, release.set)
    try:
        if override == "omitted":
            with pytest.raises(TimeoutError, match="timed out"):
                await graph.invoke({})
        else:
            assert await asyncio.wait_for(graph.invoke({}), 1) == {"finished": True}
    finally:
        timer.cancel()
        release.set()
    assert node.timeout == 0.005


@pytest.mark.parametrize("name_function", [get_graph_dispatch_name, get_graph_interrupted_name])
def test_event_name_requires_an_explicit_graph_or_namespace(name_function):
    with pytest.raises(TypeError):
        name_function()
    with pytest.raises(TypeError, match="explicit namespace"):
        name_function(None)
    with pytest.raises(ValueError, match="must not be empty"):
        name_function("")
    graph = GraphManager().compile_graph(None)
    assert name_function(graph) == name_function(graph.namespace)
    assert name_function("<global>") != name_function(graph)


def test_standalone_hook_requires_explicit_namespace():
    with pytest.raises(TypeError):
        interrupted_hook()
    with pytest.raises(TypeError, match="explicit namespace"):
        interrupted_hook(None)
    with pytest.raises(ValueError, match="must not be empty"):
        interrupted_hook("")


class MergePolicy:
    messages: Annotated[list[str], AutoMerge()]


async def test_policy_schema_only_controls_merge_behavior():
    def append(state):
        return {"messages": ["new"], "count": 1}

    graph = GraphManager(MergePolicy).add_node(append).compile_graph("append")
    assert await graph.invoke({"messages": ["initial"], "extra": True}) == {
        "messages": ["initial", "new"], "extra": True, "count": 1,
    }


@dataclass(slots=True)
class ObjectState:
    count: int = 0


@dataclass(frozen=True)
class FrozenState:
    count: int = 0


@pytest.mark.parametrize(
    "bad_state", [ObjectState(), ObjectState, FrozenState(), FrozenState, [], object(), None],
)
async def test_non_dictionary_state_is_rejected_before_invocation(bad_state):
    graph = GraphManager().compile_graph(None)
    with pytest.raises(TypeError, match="Graph state must be a dict"):
        graph.create_context(bad_state)
    with pytest.raises(TypeError, match="Graph state must be a dict"):
        await graph.invoke(bad_state)
    with pytest.raises(TypeError, match="Graph state must be a dict"):
        _ = [chunk async for chunk in graph.stream(bad_state)]

    context = graph.create_context({})
    context.state = bad_state
    with pytest.raises(TypeError, match="Graph state must be a dict"):
        await graph.invoke(graph_context=context)
    assert context.status == "pending"
    assert context.completion is None


def test_restore_rejects_non_dictionary_state():
    graph = GraphManager().compile_graph(None)
    snapshot = {
        "timestamp": 0.0,
        "state": ObjectState(),
        "target_node_name": "__end__",
        "steps": 0,
        "graph_id": graph.graph_id,
    }
    with pytest.raises(TypeError, match="snapshot state must be a dict"):
        graph.restore_context(snapshot)


async def test_dictionary_values_can_contain_dataclass_objects():
    original = ObjectState(3)
    graph = GraphManager().compile_graph(None)
    result = await graph.invoke({"nested": original})
    assert result == {"nested": original}
    assert result["nested"] is not original
