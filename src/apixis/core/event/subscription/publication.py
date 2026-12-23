"""Publication and foreground completion on the shared event loop."""

import asyncio
from collections.abc import Collection
from glob import escape
from typing import Any

from apixis.core.event.base.event import ApixEvent, EventType, create_event
from apixis.core.event.base.process import suspend_process
from apixis.core.event.factory import get_event_pipe
from apixis.core.event.subscription.waiter import expect_event
from apixis.core.utils.validation import validate_number


async def post_event(
    *,
    event_type: EventType | Collection[EventType] = EventType.DEFAULT,
    event_name: str,
    context: Any = None,
) -> None:
    """Create and publish an event through the shared event pipe.

    Publication waits for queue capacity, not handler completion. The local
    pipe captures the publisher's context variables and temporarily returns
    the current managed handler's dispatch permit during publication.

    Args:
        event_type: An EventType or non-empty collection of EventType members.
            Defaults to ``EventType.DEFAULT``. Collections are copied to an
            immutable set. IMPORTANT retries at the queue tail until accepted;
            this call only waits for admission. Query with ``event.is_type(...)``.
        event_name: Name used by the registry to select handlers.
        context: Optional event payload or runtime context.
    """
    await get_event_pipe().post_event(
        event_type=event_type,
        event_name=event_name,
        context=context,
    )


async def post_and_wait(
    *,
    event_type: EventType | Collection[EventType] = EventType.DEFAULT,
    event_name: str,
    context: Any = None,
    time_out: float | None = None,
) -> ApixEvent | None:
    """Publish one event and return it after its foreground handlers finish.

    ``event_type`` accepts an EventType or non-empty collection of EventType
    members and defaults to ``EventType.DEFAULT``. IMPORTANT events complete
    only after an accepted foreground chain, including its remaining callbacks.
    Register before publishing and match the generated ``event_id`` so
    concurrent events with the same name cannot supply another call's result.
    Completion follows ``point="processed"``: background handlers and events
    published by handlers are not awaited. Handler failures remain available
    in the returned event's ``error_stack``.

    ``time_out`` bounds queue admission and processing together, starting on
    the owner loop. ``None`` waits indefinitely. Expiry raises ``TimeoutError``
    and removes the listener, including while waiting for queue admission.
    Cancellation removes the listener. Neither timeout nor cancellation retracts
    an admitted event or cancels its handlers. Managed callers lend their dispatch
    permit throughout publication and waiting. Publication and collection
    use the shared event loop.

    Core closure rejects unadmitted publications with CoreClosedError. An
    admitted event cancelled before foreground completion returns None, so
    callers do not observe a partially processed event. Cancellation still
    matches this call's event_id rather than another concurrent request.
    """
    if time_out is not None:
        time_out = validate_number(time_out, "time_out")
    pipe = get_event_pipe()
    event = create_event(event_type=event_type, event_name=event_name, context=context)
    event_id = event.event_id
    loop = asyncio.get_running_loop()
    deadline = None if time_out is None else loop.time() + time_out
    async with expect_event(
        escape(event_name), point="processed", time_out=time_out,
        predicate=lambda event: event.event_id == event_id,
    ) as waiter:
        async with suspend_process():
            async with asyncio.timeout_at(deadline):
                await pipe.put(event)
            return await waiter.wait()


__all__ = [
    "post_event",
    "post_and_wait",
]
