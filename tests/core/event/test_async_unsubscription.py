"""Resource release after captured chains, background work and cancellation."""

import asyncio

import pytest
import pytest_asyncio

from apixis import (
    EventHandlerNotRegisteredError,
    Logger,
    aunhandle,
    aunsubscribe,
    close_core,
    get_event_runtime_status,
    handles,
    is_registered,
    post_and_wait,
    post_event,
    start_core,
    stop_core,
    subscribe,
    subscriber,
    unhandle,
    unsubscribe,
)
from apixis.core.event.base.handler import ApixEventHandler
from apixis.core.event.factory import get_event_pipe


@pytest_asyncio.fixture(autouse=True, params=[False, True], ids=["normal", "eager"])
async def scheduling(request):
    loop = asyncio.get_running_loop()
    original = loop.get_task_factory()
    loop.set_task_factory(asyncio.eager_task_factory if request.param else None)
    try:
        yield request.param
    finally:
        loop.set_task_factory(original)


async def test_removal_waits_for_captured_handler_before_resource_release():
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []
    resource = ["open"]

    @subscribe("work", priority=10)
    async def gate(event):
        entered.set()
        await release.wait()

    @subscribe("work", name="target")
    async def target(event):
        calls.append(resource[0])

    await post_event(event_name="work")
    await entered.wait()
    removal = asyncio.create_task(aunsubscribe("target"))
    await asyncio.sleep(0)
    assert not is_registered("target")
    assert not removal.done()
    release.set()
    await asyncio.wait_for(removal, 1)
    resource[0] = "closed"
    await post_and_wait(event_name="work")
    assert calls == ["open"]


@pytest.mark.parametrize("background_created", [False, True])
async def test_removal_joins_background_tasks_created_before_or_after_removal(background_created):
    foreground, finish_foreground = asyncio.Event(), asyncio.Event()
    background, finish_background = asyncio.Event(), asyncio.Event()
    finished = []

    @subscribe("work", priority=0 if background_created else 10)
    async def gate(event):
        foreground.set()
        await finish_foreground.wait()

    @subscribe("work", name="target", background=True)
    async def target(event):
        background.set()
        await finish_background.wait()
        finished.append(True)

    await post_event(event_name="work")
    await foreground.wait()
    removal = asyncio.create_task(aunsubscribe("target"))
    await asyncio.sleep(0)
    assert not removal.done()
    finish_foreground.set()
    await background.wait()
    await asyncio.sleep(0)
    assert not removal.done()
    finish_background.set()
    await asyncio.wait_for(removal, 1)
    assert finished == [True]


@pytest.mark.parametrize("background", [False, True])
async def test_removal_waits_until_cancellation_notification_finishes(background):
    entered, cleanup_started, finish_cleanup = (asyncio.Event() for _ in range(3))
    calls = []

    async def cleanup(event):
        cleanup_started.set()
        await finish_cleanup.wait()
        calls.append("cleaned")

    @subscribe("work", name="target", priority=10, background=background, on_cancelled=cleanup)
    async def target(event):
        calls.append("ran")
        if background:
            entered.set()
            await asyncio.Future()

    @subscribe("work", priority=1)
    async def gate(event):
        if not background:
            entered.set()
        await asyncio.Future()

    await post_event(event_name="work")
    await entered.wait()
    removal = asyncio.create_task(aunsubscribe("target"))
    await asyncio.sleep(0)
    closing = asyncio.create_task(close_core())
    await cleanup_started.wait()
    assert not removal.done()
    finish_cleanup.set()
    await asyncio.wait_for(asyncio.gather(removal, closing), 1)
    assert calls == ["ran", "cleaned"]


@pytest.mark.parametrize("event_runtime_capacity", [1], indirect=True)
@pytest.mark.parametrize("finish", ["restart", "close"])
async def test_stopped_pending_dispatch_keeps_reference_until_resumed_or_discarded(finish):
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    @subscribe("busy")
    async def gate(event):
        entered.set()
        await release.wait()

    @subscribe("pending", name="target")
    async def target(event):
        calls.append(True)

    await post_event(event_name="busy")
    await entered.wait()
    await post_event(event_name="pending")
    async with asyncio.timeout(1):
        while not get_event_runtime_status().event_loop.pending_dispatch:
            await asyncio.sleep(0)
    await stop_core()
    removal = asyncio.create_task(aunsubscribe("target"))
    await asyncio.sleep(0)
    assert not removal.done()
    if finish == "restart":
        release.set()
        await start_core()
    else:
        await close_core()
    await asyncio.wait_for(removal, 1)
    assert calls == ([True] if finish == "restart" else [])


@pytest.mark.parametrize("previous_removal", ["method", "group", "replacement", "cancelled"])
async def test_object_drain_finds_previously_removed_declarations(previous_removal):
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    @subscribe("work", priority=10)
    async def gate(event):
        entered.set()
        await release.wait()

    @subscriber
    class Worker:
        @handles("work", group="workers")
        async def receive(self, event):
            calls.append("declared")

    worker = Worker()
    subscribe("manual", name="manual")(worker.receive)
    await post_event(event_name="work")
    await entered.wait()
    if previous_removal == "method":
        unhandle(worker.receive)
    elif previous_removal == "group":
        unsubscribe(group="workers")
    elif previous_removal == "replacement":
        from apixis import get_handler_meta

        name = get_handler_meta(worker.receive)["name"]
        subscribe("other", name=name)(worker.receive)
    else:
        interrupted = asyncio.create_task(aunhandle(worker))
        await asyncio.sleep(0)
        interrupted.cancel()
        with pytest.raises(asyncio.CancelledError):
            await interrupted
    removal = asyncio.create_task(aunhandle(worker, missing_ok=False))
    await asyncio.sleep(0)
    assert not removal.done()
    assert is_registered("manual")
    release.set()
    await asyncio.wait_for(removal, 1)
    assert calls == ["declared"]
    await post_and_wait(event_name="manual")
    assert calls == ["declared", "declared"]


async def test_concurrent_waiters_share_completion_and_ignore_new_registrations():
    entered, release = asyncio.Event(), asyncio.Event()

    @subscribe("work", group="workers")
    async def target(event):
        entered.set()
        await release.wait()

    await post_event(event_name="work")
    await entered.wait()
    first = asyncio.create_task(aunsubscribe(group="workers"))
    second = asyncio.create_task(aunsubscribe(group="workers", missing_ok=False))
    await asyncio.sleep(0)
    await asyncio.wait_for(aunhandle(None), 1)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first

    @subscribe("new", group="workers")
    async def replacement(event):
        await asyncio.Future()

    await post_and_wait(event_name="unrelated")
    assert not second.done()
    release.set()
    await asyncio.wait_for(second, 1)
    assert is_registered("replacement")


async def test_object_removal_keeps_selection_when_logging_removes_another_method(monkeypatch):
    entered, release = asyncio.Event(), asyncio.Event()

    @subscriber
    class Worker:
        @handles("other")
        async def first(self, event):
            pass

        @handles("work")
        async def second(self, event):
            entered.set()
            await release.wait()

    worker = Worker()
    await post_event(event_name="work")
    await entered.wait()

    def log(message):
        if message.startswith("Unregistered handler") and ".first." in message:
            unhandle(worker.second)

    monkeypatch.setattr(Logger, "_debug", log)
    removal = asyncio.create_task(aunhandle(worker))
    await asyncio.sleep(0)
    assert not removal.done()
    assert not is_registered(worker.second)
    release.set()
    await asyncio.wait_for(removal, 1)


@pytest.mark.parametrize("background", [False, True])
@pytest.mark.parametrize("child", [False, True])
async def test_handler_can_unregister_unrelated_work_without_context_restrictions(background, child):
    checked = asyncio.Event()

    @subscribe("unrelated", name="other")
    async def other(event):
        pass

    @subscribe("work", name="target", background=background)
    async def target(event):
        async def attempt():
            await aunsubscribe("other", missing_ok=False)
            assert not is_registered("other")
            assert is_registered("target")

        if child:
            await asyncio.create_task(attempt())
        else:
            await attempt()
        checked.set()

    await post_event(event_name="work")
    await asyncio.wait_for(checked.wait(), 1)
    await aunsubscribe("target")


@pytest.mark.parametrize("coroutine_name", ["_dispatch_event", "_run_background_handler"])
async def test_task_creation_failure_releases_all_references(monkeypatch, coroutine_name):
    called = []

    @subscribe("work", name="target", background=coroutine_name == "_run_background_handler")
    async def target(event):
        called.append(True)

    create_task = asyncio.create_task

    def fail_creation(coroutine, *args, **kwargs):
        if coroutine.cr_code.co_name == coroutine_name:
            raise RuntimeError("task creation failed")
        return create_task(coroutine, *args, **kwargs)

    monkeypatch.setattr(asyncio, "create_task", fail_creation)
    await post_event(event_name="work")
    await get_event_pipe().join()
    await asyncio.wait_for(aunsubscribe("target", missing_ok=False), 1)
    assert called == []


@pytest.mark.parametrize("coroutine_name", ["_dispatch_event", "_run_background_handler"])
async def test_cancellation_before_task_starts_releases_references(monkeypatch, coroutine_name):
    called = []

    @subscribe("work", name="target", background=coroutine_name == "_run_background_handler")
    async def target(event):
        called.append(True)

    create_task = asyncio.create_task
    loop = asyncio.get_running_loop()

    def cancel_before_start(coroutine, *args, **kwargs):
        if coroutine.cr_code.co_name != coroutine_name:
            return create_task(coroutine, *args, **kwargs)
        factory = loop.get_task_factory()
        loop.set_task_factory(None)
        try:
            task = create_task(coroutine, *args, **kwargs)
        finally:
            loop.set_task_factory(factory)
        task.cancel()
        return task

    monkeypatch.setattr(asyncio, "create_task", cancel_before_start)
    await post_event(event_name="work")
    await get_event_pipe().join()
    await asyncio.wait_for(aunsubscribe("target", missing_ok=False), 1)
    assert called == []


async def test_removal_waits_for_every_event_using_the_same_handler():
    started = asyncio.Event()
    releases = [asyncio.Event() for _ in range(3)]
    entered, completed = [], []

    @subscribe("work", name="target")
    async def target(event):
        entered.append(event.context)
        if len(entered) == 3:
            started.set()
        await releases[event.context].wait()
        completed.append(event.context)

    for index in range(3):
        await post_event(event_name="work", context=index)
    await started.wait()
    removal = asyncio.create_task(aunsubscribe("target"))
    releases[0].set()
    releases[1].set()
    await asyncio.sleep(0)
    assert not removal.done()
    releases[2].set()
    await asyncio.wait_for(removal, 1)
    assert sorted(completed) == [0, 1, 2]


async def test_reregistering_handler_preserves_its_live_counter_and_waiters():
    entered, release = asyncio.Event(), asyncio.Event()

    async def target(event):
        entered.set()
        await release.wait()

    handler = ApixEventHandler(target, name="target").register("work")
    await post_event(event_name="work")
    await entered.wait()
    first = asyncio.create_task(aunsubscribe("target"))
    await asyncio.sleep(0)
    handler.register("new")
    second = asyncio.create_task(aunsubscribe("target"))
    await asyncio.sleep(0)
    assert not first.done() and not second.done()
    release.set()
    await asyncio.wait_for(asyncio.gather(first, second), 1)


async def test_async_unregistration_validates_selectors_and_missing_targets():
    with pytest.raises(ValueError):
        await aunsubscribe()
    with pytest.raises(ValueError):
        await aunsubscribe("one", group="two")
    with pytest.raises(TypeError):
        await aunsubscribe(group=1)
    with pytest.raises(EventHandlerNotRegisteredError):
        await aunsubscribe("missing", missing_ok=False)
    with pytest.raises(EventHandlerNotRegisteredError):
        await aunhandle(object(), missing_ok=False)
    await aunsubscribe("missing")
    await aunhandle(object())
