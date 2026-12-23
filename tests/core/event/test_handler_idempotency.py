"""Seen-based execution guards through public handler and subscription APIs."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from apixis import (
    ApixEvent, EventType, get_handler_meta, handle, handles, post_and_wait,
    subscribe, subscriber,
)
from apixis.core.event.base.handler import ApixEventHandler


@pytest.mark.parametrize("idempotent", ["depends_on", "self", "all"])
@pytest.mark.parametrize("background", [True, False])
async def test_repeated_core_entry_obeys_idempotent_option(idempotent, background):
    core = AsyncMock()
    handler = ApixEventHandler(core, name="worker", idempotent=idempotent, background=background)
    event = ApixEvent("same", EventType.DEFAULT, "job", None, 0)

    await handler(event)
    await handler(event)

    assert core.await_count == (2 if idempotent == "depends_on" else 1)
    assert event.seen == ["worker"] * core.await_count


@pytest.mark.parametrize("dependency_seen", [False, True])
@pytest.mark.parametrize("self_seen", [False, True])
@pytest.mark.parametrize("idempotent", ["depends_on", "self", "all"])
async def test_explicit_predecessor_and_self_are_checked_in_seen(
    dependency_seen, self_seen, idempotent,
):
    ApixEventHandler(AsyncMock(), name="left").register("other")
    core = AsyncMock()
    handler = ApixEventHandler(core, name="worker", idempotent=idempotent).register(
        "job", depends_on="left",
    )
    event = ApixEvent("same", EventType.DEFAULT, "job", None, 0)
    if dependency_seen:
        event.seen.append("left")
    if self_seen:
        event.seen.append("worker")
    previous_seen = event.seen.copy()

    await handler(event)

    should_run = {
        "depends_on": dependency_seen,
        "self": not self_seen,
        "all": dependency_seen and not self_seen,
    }[idempotent]
    assert core.await_count == int(should_run)
    assert event.seen == previous_seen + (["worker"] if should_run else [])


async def test_ordering_boundaries_do_not_imply_seen_dependencies():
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

    assert trace == ["before", "after"]
    assert result.seen == ["before", "after"]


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
    handler = ApixEventHandler(AsyncMock(), name="worker", idempotent="depends_on").register("job")
    assert get_handler_meta("worker")["idempotent"] == "depends_on"
    subscribe("job")(handler)
    assert get_handler_meta("worker")["idempotent"] == "depends_on"
    handler.register("job", idempotent="all")
    assert get_handler_meta("worker")["idempotent"] == "all"
    subscribe("job", idempotent="depends_on")(handler)
    assert get_handler_meta("worker")["idempotent"] == "depends_on"


async def test_important_retries_skip_completed_handlers_and_allow_explicit_retry():
    calls = []

    @subscribe("job")
    async def prepare(event):
        calls.append("prepare")

    @subscribe("job", between_handlers=("prepare", None), idempotent="depends_on")
    async def retry(event):
        calls.append("retry")
        if calls.count("retry") == 2:
            event.accept()

    result = await post_and_wait(event_type=EventType.IMPORTANT, event_name="job", time_out=1)

    assert result.accepted
    assert calls == ["prepare", "retry", "retry"]
    assert result.seen == calls
    assert get_handler_meta("prepare")["idempotent"] == "all"


async def test_instance_declarations_forward_idempotency_and_resolve_predecessor_names():
    @subscriber
    class Worker:
        def __init__(self):
            self.calls = []

        @handles("job")
        async def prepare(self, event):
            self.calls.append("prepare")

        @handles("job", between_handlers=(prepare, None), depends_on=prepare, idempotent="depends_on")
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
    assert prepare_meta["idempotent"] == "all"
    assert retry_meta["idempotent"] == "depends_on"
    assert retry_meta["between_handlers"][0] == prepare_meta["name"]
    assert retry_meta["depends_on"] == prepare_meta["name"]


@pytest.mark.parametrize("with_ordering", [False, True])
async def test_depends_on_is_independent_of_ordering_and_can_use_numeric_priority(with_ordering):
    calls = []

    @subscribe("job", name="first", priority=10)
    async def first(event):
        calls.append("first")

    options = {"between_handlers": ("first", None)} if with_ordering else {"priority": 1}

    @subscribe("job", depends_on="missing", **options)
    async def skipped(event):
        calls.append("skipped")

    @subscribe("job", depends_on="first", priority=0)
    async def allowed(event):
        calls.append("allowed")

    event = await post_and_wait(event_name="job", time_out=1)
    assert calls == ["first", "allowed"]
    assert event.seen == calls


async def test_depends_on_does_not_implicitly_move_handler_after_its_predecessor():
    calls = []

    @subscribe("job", name="later", priority=0)
    async def later(event):
        calls.append("later")

    @subscribe("job", depends_on="later", priority=10)
    async def earlier(event):
        calls.append("earlier")

    event = await post_and_wait(event_name="job", time_out=1)
    assert calls == ["later"]
    assert event.seen == calls


def test_depends_on_registration_metadata_can_be_replaced_and_cleared():
    handler = ApixEventHandler(AsyncMock(), name="worker").register("job", depends_on="first")
    assert get_handler_meta("worker")["depends_on"] == "first"
    subscribe("job", depends_on="second")(handler)
    assert get_handler_meta("worker")["depends_on"] == "second"
    handler.register("job")
    assert get_handler_meta("worker")["depends_on"] is None


async def test_bound_method_dependency_uses_automatic_registered_name():
    @subscriber
    class Worker:
        @handles("job", priority=10)
        async def first(self, event):
            pass

    worker = Worker()
    handle(worker)

    @subscribe("job", depends_on=worker.first)
    async def second(event):
        pass

    event = await post_and_wait(event_name="job", time_out=1)
    assert event.seen == [get_handler_meta(worker.first)["name"], "second"]
    assert get_handler_meta("second")["depends_on"] == get_handler_meta(worker.first)["name"]


@pytest.mark.parametrize("value", ["", 1, []])
def test_invalid_dependency_preserves_existing_registration(value):
    handler = ApixEventHandler(AsyncMock(), name="worker").register("job", depends_on="first")
    with pytest.raises((ValueError, TypeError)):
        subscribe("job", depends_on=value)(handler)
    assert get_handler_meta("worker")["depends_on"] == "first"


async def test_constructor_dependency_applies_to_direct_execution():
    core = AsyncMock()
    handler = ApixEventHandler(core, name="worker", depends_on="first")
    event = ApixEvent("same", EventType.DEFAULT, "job", None, 0)
    await handler(event)
    core.assert_not_awaited()
    event.seen.append("first")
    await handler(event)
    await handler(event)
    core.assert_awaited_once_with(event)
    assert event.seen == ["first", "worker"]


@pytest.mark.parametrize("matches", [False, True])
async def test_instance_dependency_without_ordering_boundaries(matches):
    @subscriber
    class Worker:
        @handles("job" if matches else "other", priority=10)
        async def first(self, event):
            pass

        @handles("job", depends_on=first)
        async def second(self, event):
            pass

    worker = Worker()
    handle(worker)
    event = await post_and_wait(event_name="job", time_out=1)
    first, second = get_handler_meta(worker.first), get_handler_meta(worker.second)
    assert second["between_handlers"] is None
    assert second["depends_on"] == first["name"]
    assert event.seen == ([first["name"], second["name"]] if matches else [])


@pytest.mark.parametrize("mode", [True, False, "none", "", 0, []])
def test_constructor_rejects_invalid_modes(mode):
    with pytest.raises(ValueError):
        ApixEventHandler(AsyncMock(), idempotent=mode)


@pytest.mark.parametrize("mode", [True, False, "none", "", 0, []])
def test_invalid_mode_preserves_existing_registration(mode):
    handler = ApixEventHandler(AsyncMock(), name="worker", idempotent="self").register("job")
    with pytest.raises(ValueError):
        subscribe("other", idempotent=mode)(handler)
    meta = get_handler_meta("worker")
    assert meta["idempotent"] == "self"
    assert meta["subscribe"] == ["job"]


@pytest.mark.parametrize("mode", ["depends_on", "self", "all"])
async def test_instance_declarations_forward_each_mode(mode):
    @subscriber
    class Worker:
        @handles("job", depends_on="missing", idempotent=mode)
        async def work(self, event):
            pass

    worker = Worker()
    handle(worker)
    event = await post_and_wait(event_name="job", time_out=1)
    meta = get_handler_meta(worker.work)
    assert meta["idempotent"] == mode
    assert event.seen == ([meta["name"]] if mode == "self" else [])
