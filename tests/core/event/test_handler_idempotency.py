"""Seen-based execution guards through public handler and subscription APIs."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from apixis import (
    ApixEvent, EventType, get_handler_meta, handle, handles, post_and_wait,
    subscribe, subscriber,
)
from apixis.core.event.base.handler import ApixEventHandler


@pytest.mark.parametrize("idempotent", [True, False])
@pytest.mark.parametrize("background", [True, False])
async def test_repeated_core_entry_obeys_idempotent_option(idempotent, background):
    core = AsyncMock()
    handler = ApixEventHandler(core, name="worker", idempotent=idempotent, background=background)
    event = ApixEvent("same", EventType.DEFAULT, "job", None, 0)

    await handler(event)
    await handler(event)

    assert core.await_count == (1 if idempotent else 2)
    assert event.seen == ["worker"] * core.await_count


@pytest.mark.parametrize("dependency_seen", [False, True])
@pytest.mark.parametrize("self_seen", [False, True])
@pytest.mark.parametrize("idempotent", [True, False])
async def test_explicit_predecessor_and_self_are_checked_in_seen(
    dependency_seen, self_seen, idempotent,
):
    ApixEventHandler(AsyncMock(), name="left").register("other")
    core = AsyncMock()
    handler = ApixEventHandler(core, name="worker", idempotent=idempotent).register(
        "job", between_handlers=("left", None),
    )
    event = ApixEvent("same", EventType.DEFAULT, "job", None, 0)
    if dependency_seen:
        event.seen.append("left")
    if self_seen:
        event.seen.append("worker")
    previous_seen = event.seen.copy()

    await handler(event)

    should_run = not idempotent or (dependency_seen and not self_seen)
    assert core.await_count == int(should_run)
    assert event.seen == previous_seen + (["worker"] if should_run else [])


async def test_unmatched_predecessor_skips_but_right_boundary_does_not_gate_execution():
    trace = []

    @subscribe("other", name="anchor")
    async def anchor(event):
        trace.append("anchor")

    @subscribe("job", between_handlers=(None, "anchor"))
    async def before(event):
        trace.append("before")

    @subscribe("job", between_handlers=("anchor", None))
    async def after(event):
        trace.append("after")

    result = await post_and_wait(event_name="job", time_out=1)

    assert trace == ["before"]
    assert result.seen == ["before"]


async def test_failed_core_is_seen_and_skipped_with_its_normal_notifications():
    core = AsyncMock(side_effect=ValueError("failed"))
    on_error, on_has_error, on_accepted, on_cancelled = (AsyncMock() for _ in range(4))
    handler = ApixEventHandler(
        core, name="worker", on_error=on_error, on_has_error=on_has_error,
        on_accepted=on_accepted, on_cancelled=on_cancelled,
    )
    event = ApixEvent("same", EventType.DEFAULT, "job", None, 0)

    await handler(event)
    event.accept()
    await handler(event)
    await handler.notify_cancelled(event)

    assert event.seen == ["worker"]
    core.assert_awaited_once()
    on_error.assert_awaited_once()
    on_has_error.assert_not_awaited()
    on_accepted.assert_not_awaited()
    on_cancelled.assert_awaited_once_with(event)


async def test_concurrent_calls_mark_seen_before_suspending_in_core():
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def core(event):
        calls.append(event)
        entered.set()
        await release.wait()

    handler = ApixEventHandler(core, name="worker")
    event = ApixEvent("same", EventType.DEFAULT, "job", None, 0)
    first = asyncio.create_task(handler(event))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        await handler(event)
        assert calls == [event]
    finally:
        release.set()
        await first


def test_registration_preserves_and_overrides_idempotency():
    handler = ApixEventHandler(AsyncMock(), name="worker", idempotent=False).register("job")
    assert get_handler_meta("worker")["idempotent"] is False
    subscribe("job")(handler)
    assert get_handler_meta("worker")["idempotent"] is False
    handler.register("job", idempotent=True)
    assert get_handler_meta("worker")["idempotent"] is True
    subscribe("job", idempotent=False)(handler)
    assert get_handler_meta("worker")["idempotent"] is False


async def test_important_retries_skip_completed_handlers_and_allow_explicit_retry():
    calls = []

    @subscribe("job")
    async def prepare(event):
        calls.append("prepare")

    @subscribe("job", between_handlers=("prepare", None), idempotent=False)
    async def retry(event):
        calls.append("retry")
        if calls.count("retry") == 2:
            event.accept()

    result = await post_and_wait(event_type=EventType.IMPORTANT, event_name="job", time_out=1)

    assert result.accepted
    assert calls == ["prepare", "retry", "retry"]
    assert result.seen == calls
    assert get_handler_meta("prepare")["idempotent"] is True


async def test_instance_declarations_forward_idempotency_and_resolve_predecessor_names():
    @subscriber
    class Worker:
        def __init__(self):
            self.calls = []

        @handles("job")
        async def prepare(self, event):
            self.calls.append("prepare")

        @handles("job", between_handlers=(prepare, None), idempotent=False)
        async def retry(self, event):
            self.calls.append("retry")
            if self.calls.count("retry") == 2:
                event.accept()

    worker = Worker()
    handle(worker)
    result = await post_and_wait(event_type=EventType.IMPORTANT, event_name="job", time_out=1)

    assert result.accepted
    assert worker.calls == ["prepare", "retry", "retry"]
    prepare_meta, retry_meta = get_handler_meta(worker.prepare), get_handler_meta(worker.retry)
    assert prepare_meta["idempotent"] is True
    assert retry_meta["idempotent"] is False
    assert retry_meta["between_handlers"][0] == prepare_meta["name"]
