"""Namespace ownership remains local while another thread executes its graph."""

import asyncio

import pytest

from apixis import (
    GraphManager,
    close_core,
    create_core,
    get_core,
    get_graph_dispatch_name,
    get_graph_interrupted_name,
    is_registered,
    start_core,
)


@pytest.mark.parametrize(
    "task_factory", [None, asyncio.eager_task_factory], ids=["default", "eager"],
)
@pytest.mark.parametrize("exist_ok", [False, True], ids=["distinct-owner", "replace-local"])
async def test_same_namespace_is_independent_of_another_threads_active_graph(
    cleanup_event_runtime, task_factory, exist_ok,
):
    owner_core = get_core()
    entered, release = asyncio.Event(), asyncio.Event()

    async def owner_node(state):
        entered.set()
        await release.wait()
        return {"owner": "main"}

    graph = GraphManager().add_node(owner_node, "node").compile_graph(
        "node", using_namespace="thread.shared",
    )
    owner_only = GraphManager().add_node(lambda state: {}, "node").compile_graph(
        "node", using_namespace="thread.owner-only",
    )
    owner_loop = asyncio.get_running_loop()
    previous_factory = owner_loop.get_task_factory()
    owner_loop.set_task_factory(task_factory)
    invocation = asyncio.create_task(graph.invoke({}))
    thread_task = None

    def worker():
        async def run():
            loop = asyncio.get_running_loop()
            loop.set_task_factory(task_factory)
            loop.set_debug(True)
            local_core = create_core()
            assert local_core is not owner_core
            local = replacement = None
            try:
                for getter in (get_graph_dispatch_name, get_graph_interrupted_name):
                    for namespace in ("thread.shared", "thread.owner-only"):
                        with pytest.raises(KeyError):
                            getter(namespace, missing_ok=False)

                local = GraphManager().add_node(
                    lambda state: {"owner": "worker"}, "node",
                ).compile_graph(
                    "node", using_namespace="thread.shared", exist_ok=exist_ok,
                )
                await start_core()
                assert await local.invoke({}) == {"owner": "worker"}
                for getter in (get_graph_dispatch_name, get_graph_interrupted_name):
                    assert getter("thread.shared", missing_ok=False) == getter(local)

                with pytest.raises(ValueError, match="already in use"):
                    GraphManager().add_node(lambda state: {}, "node").compile_graph(
                        "node", using_namespace="thread.shared",
                    )
                replacement = GraphManager().add_node(
                    lambda state: {"owner": "replacement"}, "node",
                ).compile_graph("node", using_namespace="thread.shared", exist_ok=True)
                with pytest.raises(RuntimeError, match="decomposed"):
                    await local.invoke({})
                assert await replacement.invoke({}) == {"owner": "replacement"}
                replacement.decompose()
                for getter in (get_graph_dispatch_name, get_graph_interrupted_name):
                    with pytest.raises(KeyError):
                        getter("thread.shared", missing_ok=False)
            finally:
                if replacement is not None:
                    replacement.decompose()
                if local is not None:
                    local.decompose()
                await close_core()

        asyncio.run(run())

    try:
        await asyncio.wait_for(entered.wait(), 2)
        thread_task = asyncio.create_task(asyncio.to_thread(worker))
        await asyncio.wait_for(thread_task, 5)
        assert not invocation.done()
        assert is_registered(graph.dispatch_name)
        for getter in (get_graph_dispatch_name, get_graph_interrupted_name):
            assert getter("thread.shared", missing_ok=False) == getter(graph)
            assert getter("thread.owner-only", missing_ok=False) == getter(owner_only)
        release.set()
        assert await asyncio.wait_for(invocation, 2) == {"owner": "main"}
        assert await graph.invoke({}) == {"owner": "main"}
    finally:
        release.set()
        if thread_task is not None:
            await asyncio.gather(thread_task, return_exceptions=True)
        await asyncio.gather(invocation, return_exceptions=True)
        graph.decompose()
        owner_only.decompose()
        owner_loop.set_task_factory(previous_factory)
