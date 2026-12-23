"""Event categories compose without changing publication or transient behavior."""

import pytest

from apixis import ApixEvent, EventType, EventWaiter, post_and_wait, post_event, subscribe
from apixis.core.event.event_pipe import ApixEventPipe


@pytest.mark.parametrize("kind", list(EventType))
def test_single_type_uses_the_same_membership_interface(kind):
    event = ApixEvent("event-id", kind, "typed", None, 0)

    assert event.event_type is kind
    for candidate in EventType:
        assert event.is_type(candidate) is (candidate is kind)


@pytest.mark.parametrize("collection", [list, tuple, set, frozenset])
def test_multiple_types_are_an_independent_membership_snapshot(collection):
    kinds = collection([EventType.WORKFLOW, EventType.IMPORTANT])
    event = ApixEvent("event-id", kinds, "typed", None, 0)
    if isinstance(kinds, (list, set)):
        kinds.clear()

    assert event.is_type(EventType.WORKFLOW)
    assert event.is_type(EventType.IMPORTANT)
    assert not event.is_type(EventType.TRANSIENT)


@pytest.mark.parametrize("kind", [
    "info", [EventType.INFO, "warning"], [EventType.INFO, "info"], 1, None,
])
def test_invalid_event_type_input_is_rejected(kind):
    with pytest.raises(TypeError):
        ApixEvent("event-id", kind, "typed", None, 0)


@pytest.mark.parametrize("kinds", [[], (), set(), frozenset()])
def test_empty_event_types_are_rejected(kinds):
    with pytest.raises(ValueError):
        ApixEvent("event-id", kinds, "typed", None, 0)


async def test_local_pipe_captures_multiple_types_before_publication_returns():
    pipe = ApixEventPipe()
    kinds = [EventType.INFO, EventType.TRANSIENT]
    await pipe.post_event(event_type=kinds, event_name="typed.local")
    kinds.clear()
    event = pipe.get_nowait()
    pipe.task_done()

    assert event.is_type(EventType.INFO)
    assert event.is_type(EventType.TRANSIENT)
    assert not event.is_type(EventType.IMPORTANT)


@pytest.mark.parametrize("publication", [post_event, post_and_wait])
async def test_multiple_transient_types_keep_dispatch_and_waiter_caches_unchanged(
    publication, cleanup_event_runtime, wait_for_dispatch,
):
    core = cleanup_event_runtime
    registry = core._handler_registry
    observed = []

    @subscribe("typed.*")
    async def receive(event):
        observed.append(event)

    # A rejecting listener keeps the waiter matching cache observable after dispatch.
    async with EventWaiter("typed.*", predicate=lambda event: False):
        await post_event(event_name="typed.hot")
        await wait_for_dispatch(core._event_loop)
        ordinary_cache = list(registry.cached_chain.items())
        waiter_cache = list(registry._waiter_cache._chains.items())
        await publication(
            event_type=[EventType.INFO, EventType.TRANSIENT],
            event_name="typed.once",
        )
        await wait_for_dispatch(core._event_loop)

        assert observed[-1].is_type(EventType.INFO)
        assert observed[-1].is_type(EventType.TRANSIENT)
        assert list(registry.cached_chain.items()) == ordinary_cache
        assert list(registry._waiter_cache._chains.items()) == waiter_cache
        assert core._event_registry.get_registered_events() == frozenset({"typed.hot"})
