"""Event values and callback type contracts, independent of runtime state."""

from collections.abc import Collection
from contextvars import Context, copy_context
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
import time
from typing import Any, Awaitable, Callable, Literal
from uuid import uuid4


class EventType(str, Enum):
    TRANSIENT = 'transient' # Dispatch without retaining diagnostic names or writing matching caches.
    IMPORTANT = 'important' # Requeue after foreground dispatch until accepted.
    WORKFLOW = 'workflow'
    LIFECYCLE = 'lifecycle'
    INFO = 'info'
    WARNING = 'warning'
    ERROR = 'error'
    DEFAULT = 'default' # Default events are dispatched and recorded without a specific type.


@dataclass(frozen=True, slots=True)
class ApixEventError:
    """Serializable failure details without references to live traceback frames."""

    handler_name: str
    phase: Literal["core_func", "on_has_error", "on_accepted", "on_error"]
    exception_type: str
    message: str
    traceback: str


@dataclass(slots=True)
class ApixEvent:
    """A mutable event carrying one category or an immutable set of categories.

    ``event_type`` accepts an EventType or a non-empty collection of EventType
    members. Collections are copied to a frozenset at construction; a single
    member passed directly retains its original representation. Use
    :meth:`is_type` to query either representation.
    """

    event_id: str
    event_type: EventType | Collection[EventType]
    event_name: str
    context: Any
    timestamp: float
    accepted: bool = False
    seen: list[str] = field(default_factory=list) # Handler names recorded immediately before core execution.
    error_stack: list[ApixEventError] = field(default_factory=list)
    cancelled: bool = False
    _execution_context: Context | None = field(
        default=None, init=False, repr=False, compare=False,
    )

    def __post_init__(self) -> None:
        if isinstance(self.event_type, EventType):
            return
        if isinstance(self.event_type, (str, bytes)) or not isinstance(self.event_type, Collection):
            raise TypeError("event_type must be an EventType or a collection of EventType members.")
        if not self.event_type:
            raise ValueError("event_type must contain at least one EventType member.")
        if any(not isinstance(value, EventType) for value in self.event_type):
            raise TypeError("event_type must contain only EventType members.")
        self.event_type = frozenset(self.event_type)

    def is_type(self, event_type: EventType) -> bool:
        """Return whether this event carries the given EventType member.

        This query works for both single-category and multi-category events::

            if event.is_type(EventType.IMPORTANT):
                event.accept()
        """
        if isinstance(self.event_type, EventType):
            return self.event_type == event_type
        return event_type in self.event_type

    def accept(self) -> None:
        '''
        Mark this event item as accepted.

        Once accepted, subsequent handlers skip their core functions but
        still receive applicable error and acceptance notifications.
        IMPORTANT events stop retrying after this foreground chain completes.
        '''
        self.accepted = True

    @property
    def has_error(self) -> bool:
        """Return whether a foreground handler has recorded a failure."""
        return bool(self.error_stack)

    @property
    def datetime(self) -> datetime:
        '''
        Convert timestamp to datetime object.
        '''
        return datetime.fromtimestamp(self.timestamp)


EventPredicate = Callable[[ApixEvent], bool]


EventHandlerFunc = Callable[[ApixEvent], Awaitable[None]]


EventHandlerErrorFunc = Callable[[ApixEvent, Exception], Awaitable[None]]


def create_event(
    *, event_type: EventType | Collection[EventType], event_name: str, context: Any = None,
) -> ApixEvent:
    """Create a local event with a unique ID and the publisher's context."""
    event = ApixEvent(
        event_id="event-" + uuid4().hex,
        event_type=event_type,
        event_name=event_name,
        context=context,
        timestamp=time.time(),
    )
    event._execution_context = copy_context()
    return event


__all__ = [
    "EventType",
    "ApixEventError",
    "ApixEvent",
    "EventPredicate",
    "EventHandlerFunc",
    "EventHandlerErrorFunc",
    "create_event",
]
