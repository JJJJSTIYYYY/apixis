"""Explicit lifecycle and synchronous access to the current thread's core."""

from threading import local

from apixis.core.event.base.status import CoreState, EventRuntimeStatus
from apixis.core.event.core import ApixisCore
from apixis.core.event.event_loop import ApixEventLoop
from apixis.core.event.event_pipe import ApixEventPipe
from apixis.core.event.event_registry import ApixEventRegistry
from apixis.core.event.handler_registry import ApixHandlerRegistry


class _CoreContext(local):
    def __init__(self) -> None:
        self.core: ApixisCore | None = None


_context = _CoreContext()


def create_core() -> ApixisCore:
    """Create components without consumption for the current thread.

    All tasks in the same thread share its core; other threads create their
    own instances explicitly. Use each core on one asyncio event loop in its
    owning thread. Repeated calls preserve a live core and its registrations.
    After await close_core() completes, create a new instance; references to
    the old pipe and registry remain closed. Creation during closure raises
    RuntimeError.
    """
    core = _context.core
    if core is not None and core.state is CoreState.CLOSING:
        raise RuntimeError("Wait for close_core() before creating another core.")
    if core is None or core.state is CoreState.CLOSED:
        core = _context.core = ApixisCore._create_core()
    return core


def get_core() -> ApixisCore:
    """Return this thread's core synchronously, without creating or starting it.

    Raises RuntimeError if create_core() has not been called in this thread.
    A closed instance remains inspectable until the application explicitly
    creates a replacement.
    The returned handle exposes state, lifecycle methods and close completion
    callback registration. Its components and their construction are internal;
    use publication, subscription and status helpers for application work.
    """
    core = _context.core
    if core is None:
        raise RuntimeError("Call create_core() before accessing the event core.")
    return core


async def start_core() -> None:
    """Start or resume consumption using this thread's explicitly created core.

    Never construct components or replace existing registrations. Repeated
    calls share the startup task and do not duplicate the consumer. Cancelling
    a caller only cancels its wait. Returns
    after consumer startup, without waiting for event processing.

    Raises:
        RuntimeError: If create_core() has not been called in this thread.
        CoreClosedError: If terminal closure has begun; explicitly create a
            replacement after awaiting close_core() instead of restarting it.
    """
    await get_core().start_core()


async def stop_core() -> None:
    """Stop this thread's consumer, keeping admission and scheduled chains intact.

    Safe before creation and on repeated calls. Resume using start_core().
    Concurrent callers share the stop operation; cancelling a caller's wait
    does not cancel that operation. An interrupted internal operation is retried
    on the next call without rolling back completed steps.
    """
    core = _context.core
    if core is not None:
        await core.stop_core()


async def close_core() -> None:
    """Close this thread's core, including all of its active event waiters.

    Seal the pipe and registration, join startup/stop, then cancel foreground/background
    tasks. Running handler chains deliver on_cancelled; queued and pending
    events are discarded directly. Complete remaining event waiters before
    joining cleanup, so cleanup can itself await events.
    Notification failures do not abort the other cancellations.

    Safe before creation and on repeated calls. Concurrent callers await one
    protected cleanup task. Await completion before calling create_core() to
    construct a replacement; start_core() cannot reopen the closed instance.
    A failed or cancelled internal task is replaced on the next close call.
    Calling close on a CLOSED instance repeats cleanup with admission sealed.
    """
    core = _context.core
    if core is not None:
        await core.close_core()


def get_event_runtime_status() -> EventRuntimeStatus:
    """Read this thread's lifecycle and counters without creating components."""
    core = _context.core
    if core is None:
        return EventRuntimeStatus()
    return EventRuntimeStatus(
        initialized=True,
        state=core.state,
        running=core.state is CoreState.RUNNING,
        event_queue_size=core._event_pipe.qsize(),
        event_queue_capacity=core._event_pipe.maxsize,
        wait_listeners=core._handler_registry.waiter_count,
        event_loop=core._event_loop.get_status(),
    )


def get_event_registry() -> ApixEventRegistry:
    """Return this thread's name registry; call create_core() first."""
    return get_core()._event_registry


def get_event_pipe() -> ApixEventPipe:
    """Return this thread's pipe without creating components or starting consumption."""
    return get_core()._event_pipe


def get_handler_registry() -> ApixHandlerRegistry:
    """Return this thread's handler registry without changing core state."""
    return get_core()._handler_registry


def get_event_loop() -> ApixEventLoop:
    """Return this thread's dispatcher without creating or starting its consumer."""
    return get_core()._event_loop


__all__ = [
    "create_core",
    "get_core",
    "start_core",
    "stop_core",
    "close_core",
    "get_event_runtime_status",
]
