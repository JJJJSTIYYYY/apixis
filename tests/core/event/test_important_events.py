"""IMPORTANT retries preserve received observation and require acceptance for processed."""

import asyncio
from contextvars import ContextVar

import pytest

from apixis import EventType, EventWaiter, post_and_wait, post_event, subscribe
from apixis.core.event.event_pipe import ApixEventPipe


@pytest.mark.parametrize("event_runtime_capacity", [1], indirect=True)
async def test_retry_moves_the_original_event_behind_already_published_events(
    event_runtime_capacity, cleanup_event_runtime, wait_for_dispatch,
):
    core = cleanup_event_runtime
    await core._event_loop.stop()
    order, attempts = [], []
    payload = {"attempts": 0}

    @subscribe("important.retry", idempotent="depends_on")
    async def retry(event):
        attempts.append(event)
        payload["attempts"] += 1
        order.append(f"important.{payload['attempts']}")
        if payload["attempts"] == 2:
            event.accept()

    @subscribe("important.between")
    async def between(event):
        order.append("between")

    async with EventWaiter("important.retry", point="processed") as waiter:
        await post_event(
            event_type=[EventType.IMPORTANT, EventType.WORKFLOW],
            event_name="important.retry", context=payload,
        )
        await post_event(event_name="important.between")
        await core._event_loop.start()
        result = await asyncio.wait_for(waiter.wait(), 1)
        await wait_for_dispatch(core._event_loop)

    assert order == ["important.1", "between", "important.2"]
    assert attempts == [result, result]
    assert attempts[0] is attempts[1]
    assert result.context is payload
    assert result.seen == ["retry", "retry"]
    assert result.accepted


@pytest.mark.parametrize("kind", [EventType.INFO, EventType.IMPORTANT])
async def test_received_observes_before_handlers_without_waiting_for_acceptance(kind):
    entered, release = asyncio.Event(), asyncio.Event()
    observations = []

    @subscribe("important.received")
    async def process(event):
        entered.set()
        await release.wait()
        event.accept()

    def predicate(event):
        observations.append((event.accepted, tuple(event.seen)))
        return True

    async with EventWaiter("important.received", predicate=predicate) as received:
        async with EventWaiter("important.received", point="processed") as processed:
            await post_event(event_type=kind, event_name="important.received")
            try:
                await asyncio.wait_for(entered.wait(), 1)
                result = await asyncio.wait_for(received.wait(), 1)
                assert observations == [(False, ())]
                assert not result.accepted
                assert processed.active
                release.set()
                assert await asyncio.wait_for(processed.wait(), 1) is result
            finally:
                release.set()


async def test_processed_defers_predicate_and_result_until_the_accepted_chain_finishes():
    accepted, release, tail_entered = asyncio.Event(), asyncio.Event(), asyncio.Event()
    predicates = []
    attempts = 0

    @subscribe("important.wait", priority=10, idempotent="depends_on")
    async def accept_second_attempt(event):
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            event.accept()
            accepted.set()

    async def after_accept(event):
        tail_entered.set()
        await release.wait()
        event.context["finished"] = True

    @subscribe("important.wait", on_accepted=after_accept, idempotent="depends_on")
    async def tail(event):
        pass

    def predicate(event):
        predicates.append((event.accepted, event.context.get("finished")))
        return True

    async with EventWaiter("important.wait", point="processed", predicate=predicate) as waiter:
        await post_event(
            event_type=EventType.IMPORTANT, event_name="important.wait", context={},
        )
        try:
            await asyncio.wait_for(accepted.wait(), 1)
            await asyncio.wait_for(tail_entered.wait(), 1)
            assert waiter.active
            assert predicates == []
            release.set()
            result = await asyncio.wait_for(waiter.wait(), 1)
        finally:
            release.set()

    assert attempts == 2
    assert result.context == {"finished": True}
    assert predicates == [(True, True)]


async def test_post_and_wait_keeps_error_history_when_a_later_attempt_accepts():
    events = []

    @subscribe("important.error", stop_when_error=False, idempotent="depends_on")
    async def retry_failure(event):
        events.append(event)
        if len(events) == 1:
            raise ValueError("first attempt failed")
        event.accept()

    result = await post_and_wait(
        event_type=EventType.IMPORTANT, event_name="important.error", time_out=1,
    )

    assert events[0] is events[1] is result
    assert result.accepted
    assert result.seen == ["retry_failure", "retry_failure"]
    assert [error.message for error in result.error_stack] == ["first attempt failed"]


@pytest.mark.parametrize("event_runtime_capacity", [1, 2], indirect=True)
@pytest.mark.parametrize("eager", [False, True])
async def test_retries_restore_updated_context_without_leaking_between_publishers(
    event_runtime_capacity, eager, cleanup_event_runtime, wait_for_dispatch,
):
    request = ContextVar("important_request", default="consumer")
    revision = ContextVar("important_revision", default=0)
    nested_contexts = []

    @subscribe("important.context.child")
    async def child(event):
        nested_contexts.append((request.get(), revision.get()))
        # A nested dispatch must not change its parent's ContextVar bindings.
        request.set("child")
        revision.set(-1)

    @subscribe("important.context", idempotent="depends_on")
    async def retry(event):
        owner = event.context["owner"]
        attempt = len(event.context["observed"])
        event.context["observed"].append((request.get(), revision.get()))
        request.set(f"{owner}.{attempt + 1}")
        revision.set(attempt + 1)
        if attempt == 1:
            await post_and_wait(event_name="important.context.child", time_out=1)
            assert (request.get(), revision.get()) == (f"{owner}.2", 2)
        if attempt == 2:
            event.accept()

    async def publish(owner):
        request_token = request.set(f"{owner}.0")
        revision_token = revision.set(0)
        try:
            event = await post_and_wait(
                event_type=EventType.IMPORTANT, event_name="important.context",
                context={"owner": owner, "observed": []}, time_out=2,
            )
            assert (request.get(), revision.get()) == (f"{owner}.0", 0)
            return event
        finally:
            revision.reset(revision_token)
            request.reset(request_token)

    loop = asyncio.get_running_loop()
    previous_factory = loop.get_task_factory()
    if eager:
        loop.set_task_factory(asyncio.eager_task_factory)
    try:
        results = await asyncio.gather(publish("first"), publish("second"))
        await wait_for_dispatch(cleanup_event_runtime._event_loop)
    finally:
        loop.set_task_factory(previous_factory)

    for event, owner in zip(results, ("first", "second"), strict=True):
        assert event.accepted
        assert event.context["observed"] == [(f"{owner}.{i}", i) for i in range(3)]
    assert sorted(nested_contexts) == [("first.2", 2), ("second.2", 2)]
    assert (request.get(), revision.get()) == ("consumer", 0)


@pytest.mark.parametrize("eager", [False, True])
async def test_unhandled_important_event_retries_and_finds_a_later_subscription(
    eager, cleanup_event_runtime, monkeypatch, wait_for_dispatch,
):
    core = cleanup_event_runtime
    requeued = asyncio.Event()
    published = []
    received = []
    put = core._event_pipe.put

    async def observe_admission(event):
        if published:
            assert event is published[0]
            requeued.set()
        else:
            published.append(event)
        await put(event)

    monkeypatch.setattr(core._event_pipe, "put", observe_admission)
    running_loop = asyncio.get_running_loop()
    previous_factory = running_loop.get_task_factory()
    if eager:
        running_loop.set_task_factory(asyncio.eager_task_factory)
    try:
        await post_event(event_type=EventType.IMPORTANT, event_name="important.unhandled")
        await asyncio.wait_for(requeued.wait(), 1)

        @subscribe("important.unhandled")
        async def late_subscription(event):
            received.append(event)
            event.accept()

        async with EventWaiter("important.unhandled", point="processed") as waiter:
            result = await asyncio.wait_for(waiter.wait(), 1)
        await wait_for_dispatch(core._event_loop)
    finally:
        running_loop.set_task_factory(previous_factory)

    assert received == [result]
    assert result is published[0]
    assert result.accepted


async def test_eager_synchronous_rejections_allow_other_tasks_to_make_progress(
    cleanup_event_runtime, wait_for_dispatch,
):
    entered, ready_to_accept = asyncio.Event(), asyncio.Event()
    attempts = []

    @subscribe("important.eager", idempotent="depends_on")
    async def reject_until_ready(event):
        attempts.append(event)
        entered.set()
        if ready_to_accept.is_set():
            event.accept()

    running_loop = asyncio.get_running_loop()
    previous_factory = running_loop.get_task_factory()
    running_loop.set_task_factory(asyncio.eager_task_factory)
    task = asyncio.create_task(post_and_wait(
        event_type=EventType.IMPORTANT, event_name="important.eager", time_out=1,
    ))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        ready_to_accept.set()
        result = await asyncio.wait_for(task, 1)
        await wait_for_dispatch(cleanup_event_runtime._event_loop)
    finally:
        ready_to_accept.set()
        running_loop.set_task_factory(previous_factory)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert len(attempts) >= 2
    assert all(event is result for event in attempts)
    assert result.accepted


async def test_timed_out_post_and_wait_keeps_the_admitted_event_retrying(
    cleanup_event_runtime, wait_for_dispatch,
):
    entered, release = asyncio.Event(), asyncio.Event()
    attempts = []

    @subscribe("important.timeout", idempotent="depends_on")
    async def accept_later(event):
        attempts.append(event)
        if len(attempts) == 1:
            entered.set()
            await release.wait()
        else:
            event.accept()

    task = asyncio.create_task(post_and_wait(
        event_type=EventType.IMPORTANT, event_name="important.timeout", time_out=0.01,
    ))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        with pytest.raises(TimeoutError):
            await task
        assert len(attempts) == 1
        assert not attempts[0].cancelled
        assert not attempts[0].accepted
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
        await wait_for_dispatch(cleanup_event_runtime._event_loop)

    assert len(attempts) == 2
    assert attempts[0] is attempts[1]
    assert attempts[1].accepted


@pytest.mark.parametrize("point", ["received", "processed"])
async def test_overlapping_patterns_observe_at_the_selected_point(
    point, cleanup_event_runtime, wait_for_dispatch,
):
    attempts = 0
    observations = []

    @subscribe("important.overlap", idempotent="depends_on")
    async def accept_second(event):
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            event.accept()

    def predicate(event):
        observations.append(event.accepted)
        return True

    async with EventWaiter(
        ["important.*", "important.overlap"], point=point, predicate=predicate,
    ) as waiter:
        await post_event(event_type=EventType.IMPORTANT, event_name="important.overlap")
        results = await asyncio.wait_for(waiter.wait(), 1)
        assert observations == [point == "processed"] * 2
        await wait_for_dispatch(cleanup_event_runtime._event_loop)

    assert set(results) == {"important.*", "important.overlap"}
    assert results["important.*"] is results["important.overlap"]
    assert results["important.*"].accepted
    assert attempts == 2


@pytest.mark.parametrize("point", ["received", "processed"])
async def test_cancelled_important_dispatch_completes_waiter_without_retry(
    point, cleanup_event_runtime, wait_for_dispatch,
):
    events = []

    @subscribe("important.cancel")
    async def cancel(event):
        events.append(event)
        raise asyncio.CancelledError

    async with EventWaiter("important.cancel", point=point) as waiter:
        await post_event(event_type=EventType.IMPORTANT, event_name="important.cancel")
        result = await asyncio.wait_for(waiter.wait(), 1)
        await wait_for_dispatch(cleanup_event_runtime._event_loop)

    assert result is (events[0] if point == "received" else None)
    assert len(events) == 1
    assert events[0].cancelled
    assert cleanup_event_runtime._event_pipe.empty()


async def test_close_cancels_an_unaccepted_important_event_and_its_waiter(cleanup_event_runtime):
    entered = asyncio.Event()
    events = []

    @subscribe("important.close")
    async def block(event):
        events.append(event)
        entered.set()
        await asyncio.Future()

    async with EventWaiter("important.close", point="processed") as waiter:
        await post_event(event_type=EventType.IMPORTANT, event_name="important.close")
        await asyncio.wait_for(entered.wait(), 1)
        await asyncio.wait_for(cleanup_event_runtime.close_core(), 1)
        assert await waiter.wait() is None

    assert len(events) == 1
    assert events[0].cancelled
    assert cleanup_event_runtime._event_pipe.empty()


@pytest.mark.parametrize("event_runtime_capacity", [1], indirect=True)
async def test_retry_releases_capacity_while_waiting_for_a_full_queue(
    event_runtime_capacity, cleanup_event_runtime, monkeypatch, wait_for_dispatch,
):
    core = cleanup_event_runtime
    loop = core._event_loop
    await loop.stop()
    pipe = ApixEventPipe(maxsize=1)
    monkeypatch.setattr(core, "_event_pipe", pipe)
    monkeypatch.setattr(loop, "_event_pipe", pipe)
    entered, release, pending_dequeued = asyncio.Event(), asyncio.Event(), asyncio.Event()
    order = []
    attempts = 0
    get = pipe.get

    async def observe_dequeue():
        event = await get()
        if event.event_name == "important.pending":
            pending_dequeued.set()
        return event

    monkeypatch.setattr(pipe, "get", observe_dequeue)

    @subscribe("important.full", idempotent="depends_on")
    async def retry(event):
        nonlocal attempts
        attempts += 1
        order.append(f"important.{attempts}")
        if attempts == 1:
            entered.set()
            await release.wait()
        else:
            event.accept()

    @subscribe("important.pending", "important.queued")
    async def ordinary(event):
        order.append(event.event_name)

    await loop.start()
    task = asyncio.create_task(post_and_wait(
        event_type=EventType.IMPORTANT, event_name="important.full", time_out=2,
    ))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        await post_event(event_name="important.pending")
        await asyncio.wait_for(pending_dequeued.wait(), 1)
        await post_event(event_name="important.queued")
        assert pipe.full()
        release.set()
        result = await asyncio.wait_for(task, 2)
        await wait_for_dispatch(loop)
    finally:
        release.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert result.accepted
    assert order == ["important.1", "important.pending", "important.queued", "important.2"]
