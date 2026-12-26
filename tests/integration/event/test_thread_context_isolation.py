"""A worker thread's local publication must not lend another core's permit."""

import asyncio
from threading import Event

import pytest

from apixis import (
    close_core,
    create_core,
    post_and_wait,
    start_core,
    subscribe,
)


@pytest.fixture
def event_runtime_capacity():
    return 1


@pytest.mark.parametrize(
    "task_factory", [None, asyncio.eager_task_factory], ids=["default", "eager"],
)
async def test_worker_publication_cannot_release_parent_core_capacity(task_factory):
    owner_loop = asyncio.get_running_loop()
    previous_factory = owner_loop.get_task_factory()
    owner_loop.set_task_factory(task_factory)
    parent_core = create_core()
    worker_entered = asyncio.Event()
    release_worker = Event()
    first_finished = asyncio.Event()
    second_started = asyncio.Event()

    def worker():
        async def run():
            asyncio.get_running_loop().set_task_factory(task_factory)
            assert create_core() is not parent_core

            @subscribe("thread.child")
            async def child(event):
                owner_loop.call_soon_threadsafe(worker_entered.set)
                assert await asyncio.to_thread(release_worker.wait, 3)

            try:
                await start_core()
                event = await post_and_wait(event_name="thread.child", time_out=3)
                assert event is not None and not event.error_stack
            finally:
                await close_core()

        asyncio.run(run())

    @subscribe("thread.parent.first")
    async def first(event):
        await asyncio.to_thread(worker)
        first_finished.set()

    @subscribe("thread.parent.second")
    async def second(event):
        second_started.set()

    tasks = []
    try:
        first_call = asyncio.create_task(post_and_wait(
            event_name="thread.parent.first", time_out=5,
        ))
        tasks.append(first_call)
        await asyncio.wait_for(worker_entered.wait(), 3)
        second_call = asyncio.create_task(post_and_wait(
            event_name="thread.parent.second", time_out=5,
        ))
        tasks.append(second_call)

        # Observe without cancelling a publication which is correctly waiting
        # for the sole permit still owned by the first parent handler.
        completed, _ = await asyncio.wait({second_call}, timeout=0.1)
        assert not completed
        assert not first_finished.is_set()
        assert not second_started.is_set()

        release_worker.set()
        _, pending = await asyncio.wait(tasks, timeout=3)
        assert not pending
        for task in tasks:
            event = task.result()
            assert event is not None and not event.error_stack
        assert first_finished.is_set() and second_started.is_set()
    finally:
        release_worker.set()
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=4)
            for task in pending:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        owner_loop.set_task_factory(previous_factory)
