"""Tests for the registry of exact event names observed at runtime."""

import asyncio
import time
from unittest.mock import Mock

import pytest

import apixis.core.event as event_package
from apixis import EventWaiter, post_event, subscribe
from apixis.core.event.event_loop import ApixEventLoop
from apixis.core.event.handler_registry import ApixHandlerRegistry
from apixis.core.event.base.handler import ApixEventHandler
from apixis.core.event.base import ApixEvent, EventType
from apixis.core.event.event_pipe import ApixEventPipe
from apixis.core.event.event_registry import ApixEventRegistry
from apixis.core.event.factory import get_event_registry
from apixis.core.event.factory import get_handler_registry


async def test_transient_dispatch_preserves_hot_caches_and_does_not_retain_unique_names(
    cleanup_event_runtime, wait_for_dispatch,
):
    registry = get_handler_registry()
    seen = []

    @subscribe("cache.*", filter_event=["cache.skip.*"])
    async def receive(event):
        seen.append(event.event_name)

    # Keep both exact and glob listeners active across all observations.
    waiters = [EventWaiter(pattern, point=point, predicate=lambda event: False)
               for pattern in ("cache.*", "cache.hot.0")
               for point in ("received", "processed")]
    loop = cleanup_event_runtime._event_loop

    async def dispatch(name, kind):
        await post_event(event_type=kind, event_name=name)
        await wait_for_dispatch(loop)

    try:
        hot = [f"cache.hot.{index}" for index in range(4)]
        for name in hot:
            await dispatch(name, EventType.DEFAULT)
        ordinary = list(registry.cached_chain.items())
        listeners = list(registry._waiter_cache._chains.items())
        for name in [hot[0], *(f"cache.once.{index}" for index in range(128)),
                     "cache.skip.one", "unmatched.once"]:
            await dispatch(name, EventType.TRANSIENT)
        assert list(registry.cached_chain.items()) == ordinary
        assert list(registry._waiter_cache._chains.items()) == listeners
        assert get_event_registry().get_registered_events() == frozenset(hot)
        assert seen == [*hot, hot[0], *(f"cache.once.{index}" for index in range(128))]
        # A later normal event with a formerly transient name is cached normally.
        await dispatch("cache.once.0", EventType.INFO)
        assert "cache.once.0" in registry.cached_chain
        assert "cache.once.0" in registry._waiter_cache._chains
        assert "cache.once.0" in get_event_registry().get_registered_events()
    finally:
        for waiter in waiters:
            waiter.close()


@pytest.mark.parametrize("point", ["received", "processed"])
async def test_transient_event_still_completes_waiter(point, cleanup_event_runtime, wait_for_dispatch):
    registry = get_handler_registry()
    async with EventWaiter("once.reply", point=point) as waiter:
        await post_event(event_type=EventType.TRANSIENT, event_name="once.reply", context=42)
        await wait_for_dispatch(cleanup_event_runtime._event_loop)
        event = await waiter.wait()
        assert event.context == 42
        assert "once.reply" not in registry.cached_chain
        assert "once.reply" not in registry._waiter_cache._chains


def make_event(event_name: str) -> ApixEvent:
    """Create one event for registry tests."""
    return ApixEvent(
        event_id=f"event-{event_name}",
        event_type=EventType.WORKFLOW,
        event_name=event_name,
        context=None,
        timestamp=time.time(),
    )


def test_event_registry_class_and_factory_getter_are_internal():
    assert not hasattr(event_package, "ApixEventRegistry")
    assert not hasattr(event_package, "get_event_registry")
    assert ApixEventRegistry() is not get_event_registry()


def test_record_event_stores_exact_case_sensitive_names_once():
    get_event_registry().record_event(make_event("Graph.Start"))
    get_event_registry().record_event(make_event("Graph.Start"))
    get_event_registry().record_event(make_event("graph.start"))

    assert get_event_registry().get_registered_events() == frozenset(
        {"Graph.Start", "graph.start"}
    )


def test_get_registered_events_returns_immutable_snapshot():
    get_event_registry().record_event(make_event("event.one"))
    snapshot = get_event_registry().get_registered_events()
    get_event_registry().record_event(make_event("event.two"))

    assert snapshot == frozenset({"event.one"})
    assert get_event_registry().get_registered_events() == frozenset(
        {"event.one", "event.two"}
    )


def test_clear_forgets_observed_names():
    get_event_registry().record_event(make_event("event.one"))

    get_event_registry().clear()

    assert get_event_registry().get_registered_events() == frozenset()


def test_record_event_validates_input():
    with pytest.raises(TypeError, match="ApixEvent"):
        get_event_registry().record_event(object())
    with pytest.raises(ValueError, match="event_name"):
        get_event_registry().record_event(make_event(""))


@pytest.mark.asyncio
async def test_post_event_only_buffers_before_dispatch():
    pipe = ApixEventPipe()

    await pipe.post_event(
        event_type=EventType.INFO,
        event_name="runtime.posted",
    )

    assert get_event_registry().get_registered_events() == frozenset()
    await pipe.get()
    pipe.task_done()


def test_put_nowait_only_buffers_events_and_other_queue_values():
    pipe = ApixEventPipe()

    pipe.put_nowait(make_event("runtime.nowait"))
    pipe.put_nowait("raw-value")

    assert get_event_registry().get_registered_events() == frozenset()
    assert pipe.get_nowait().event_name == "runtime.nowait"
    pipe.task_done()
    assert pipe.get_nowait() == "raw-value"
    pipe.task_done()


@pytest.mark.parametrize("publication", ["post_event", "put", "put_nowait"])
@pytest.mark.parametrize("event_type, name", [
    (EventType.INFO, "runtime.observed"),
    (EventType.TRANSIENT, "runtime.transient"),
    (EventType.INFO, ""),
])
async def test_recording_occurs_once_after_dispatch_capacity_is_acquired(
    publication, event_type, name, monkeypatch, wait_for_dispatch,
):
    """A pending event is observed only after it can enter dispatch."""
    registry = ApixEventRegistry()
    handlers = ApixHandlerRegistry(registry)
    pipe = ApixEventPipe()
    loop = ApixEventLoop(handlers, pipe, registry)
    capacity = asyncio.Semaphore(0)
    loop._event_semaphore = capacity
    record = Mock(wraps=registry.record_event)
    monkeypatch.setattr(registry, "record_event", record)
    observed_in_handler = []

    async def receive(event):
        observed_in_handler.append(registry.get_registered_events())

    handler = ApixEventHandler(receive)
    handler._subscribe = ('runtime.*',)
    handler._priority = 1
    handlers.register_handler(handler)
    event = make_event(name)
    event.event_type = event_type
    try:
        if publication == "post_event":
            await pipe.post_event(event_type=event_type, event_name=name)
        elif publication == "put":
            await pipe.put(event)
        elif publication == "put_nowait":
            pipe.put_nowait(event)
        assert registry.get_registered_events() == frozenset()
        record.assert_not_called()
        await loop.start()
        # The consumer may dequeue one event before dispatch capacity is available.
        await asyncio.sleep(0)
        assert pipe.empty()
        expected = frozenset({name}) if name and event_type != EventType.TRANSIENT else frozenset()
        assert registry.get_registered_events() == frozenset()
        record.assert_not_called()
        assert observed_in_handler == []
        capacity.release()
        await wait_for_dispatch(loop)
        assert registry.get_registered_events() == expected
        assert record.call_count == (1 if name else 0)
        assert observed_in_handler == ([expected] if name else [])
    finally:
        await loop.stop()


