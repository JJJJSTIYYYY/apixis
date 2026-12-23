"""Function and instance subscriptions, removal, and registration inspection."""

from collections.abc import Awaitable, Callable, Iterator
from copy import copy
from dataclasses import dataclass
from functools import wraps
from graphlib import TopologicalSorter
from inspect import isclass, iscoroutinefunction, isfunction, ismethod
from types import FunctionType
from typing import Literal, overload

from apixis.core.event.base.event import EventHandlerFunc, EventHandlerErrorFunc
from apixis.core.event.base.handler import ApixEventHandler
from apixis.core.event.factory import get_handler_registry
from apixis.core.utils.exception import EventHandlerNotRegisteredError
from apixis.core.utils.validation import validate_number, validate_non_empty_string


_DECLARATION = "__apixis_handles__"
_SUBSCRIBER = "__apixis_subscriber__"

type _HandlerReference = str | Callable[..., Awaitable[None]]


@dataclass(frozen=True, slots=True)
class _HandlerDeclaration:
    event_names: tuple[str, ...]
    options: dict


@dataclass(frozen=True, slots=True)
class _DeclaredMethod:
    name: str
    declaration: _HandlerDeclaration


@dataclass(frozen=True, slots=True)
class _SubscriberDefinition:
    methods: dict[FunctionType, _DeclaredMethod]
    function_names: dict[FunctionType, str]


def subscribe(
    *event_names: str,
    name: str | None = None,
    exist_ok: bool = True,
    priority: float | None = None,
    between_handlers: tuple[_HandlerReference | None, _HandlerReference | None] | None = None,
    filter_event: list[str] | None = None,
    stop_when_error: bool | None = None,
    idempotent: Literal["depends_on", "self", "all"] | None = None,
    depends_on: _HandlerReference | None = None,
    time_out: float | None = None,
    background: bool | None = None,
    group: str | None = None,
    on_accepted: EventHandlerFunc | None = None,
    on_has_error: EventHandlerFunc | None = None,
    on_error: EventHandlerErrorFunc | None = None,
    on_cancelled: EventHandlerFunc | None = None,
):
    """Register an async handler for one or more event-name patterns.

    Handler names are unique across the shared registry. The decorated
    function is returned unchanged. Registration records remain internal;
    inspect copies with get_handler_meta() and replace them with subscribe().

    Registration is synchronous. Call create_core() before applying decorators;
    registration and getters never start the consumer. Call start_core()
    explicitly when the application is ready to consume events.

    Event subscription and filtering use case-sensitive
    :func:`fnmatch.fnmatchcase` semantics. The handler chain is resolved lazily
    from the priority buckets when an event is dequeued or the chain is queried.

    Args:
        name:
            Optional non-empty registration name. Defaults to the decorated
            function's name. The registered name is captured at registration;
            changing the function's __name__ afterwards does not rename it.
        event_names:
            One or more event-name patterns to subscribe to. Exact names and
            ``fnmatchcase`` wildcards are both supported, including ``*``,
            ``?``, and character classes such as ``[a-z]``.

            Duplicate patterns are removed while preserving their first
            occurrence. At least one non-empty pattern is required.

            Matching is case-sensitive. For example, ``"Job.*"`` matches
            ``"Job.Start"`` but does not match ``"job.start"``.

        exist_ok:
            If ``True``, replace an existing same-name entry with this handler
            and configuration. Validation failures preserve the old registration.

            If ``False``, a duplicate function name raises
            :class:`EventHandlerAlreadyRegisteredError`.

            Uniqueness is based on the handler name, regardless of subscribed
            patterns or callback identity.

        priority:
            Numeric handler priority. Higher values are dispatched first.
            Handlers with the same priority retain registration order.

            Defaults to ``1`` when ``between_handlers`` is not specified.
            ``priority`` and ``between_handlers`` cannot be supplied together.

        between_handlers:
            Insert relative to active handler names or bound instance methods
            registered through handles(). Strings identify full registered
            names. Bound methods identify the current core's automatic
            registration, even when the method was also subscribed manually.
            Missing automatic method registrations raise
            EventHandlerNotRegisteredError. Unbound functions and bound class
            methods cannot identify an automatic instance registration.

            Supported forms:

            1. ``(left_handler, right_handler)``

               Insert after ``left_handler`` and immediately before
               ``right_handler``. Existing handlers between the boundaries
               remain before the new handler.

               Example::

                   Existing order:
                       left_handler
                       handler_a
                       handler_b
                       right_handler

                   Registration:
                       between_handlers=(
                           "left_handler",
                           "right_handler",
                       )

                   Result:
                       left_handler
                       handler_a
                       handler_b
                       new_handler
                       right_handler

               The left boundary must already dispatch before the right
               boundary. Reversed boundaries raise ``ValueError``.

            2. ``(None, right_handler)``

               Insert immediately before ``right_handler``.

               Example::

                   Existing:
                       handler_a
                       right_handler
                       handler_b

                   Result:
                       handler_a
                       new_handler
                       right_handler
                       handler_b

            3. ``(left_handler, None)``

               Insert immediately after ``left_handler``.

               Example::

                   Existing:
                       handler_a
                       left_handler
                       handler_b

                   Result:
                       handler_a
                       left_handler
                       new_handler
                       handler_b

            When a right boundary is present, the new handler is inserted into
            the right boundary's priority bucket. With only a left boundary,
            it is inserted into the left boundary's bucket. The handler's own
            ``priority`` metadata remains ``None``.

            ``(None, None)`` is invalid. The two boundaries cannot name the
            same handler, and every non-``None`` boundary must be a non-empty
            string.

        filter_event:
            Optional case-sensitive event-name patterns to exclude after a
            subscription matches. A handler is selected only when the exact
            event name matches at least one ``event_names`` pattern and does
            not match any ``filter_event`` pattern.

            Example::

                @subscribe(
                    "job.*",
                    filter_event=["job.internal.*"],
                )
                async def public_job_handler(event):
                    ...

            The example receives ``"job.started"`` but not
            ``"job.internal.snapshot"``.

        stop_when_error:
            If ``True``, skip this handler's core function when the event has
            upstream errors. Error notifications still run. If ``False``, the
            core may run after notification unless the event is accepted.
            Background-handler failures are logged without changing event errors.

        idempotent:
            "depends_on" checks only the configured predecessor in event.seen;
            "self" checks only this handler's own record; "all" checks both
            (default for new handlers). None preserves an existing instance's
            mode. A missing selected predecessor or an already seen selected
            self skips normal execution and notifications. Seen records core
            entry even on failure. Cancellation cleanup remains independent.

        depends_on:
            Required predecessor name or active automatically registered bound
            method. In "depends_on" or "all" mode, skip if absent from event.seen.
            This does not change dispatch order or require string names to be
            registered. None clears an existing dependency.

        time_out:
            Maximum execution time in seconds for each invoked core or
            notification function. None or non-positive values mean unlimited.

        background:
            If ``True``, schedule the handler as a background task without
            waiting for it before dispatching subsequent handlers.

        group:
            Non-empty, case-sensitive group name for indexed batch removal.
            Defaults to "global". Names remain unique across groups.

        on_accepted:
            Optional async callback(event) for an already accepted event,
            instead of running this handler's core function.
        on_has_error:
            Optional async callback(event) for errors in preceding handlers.
            Runs before the acceptance check and the stop_when_error rule.
        on_error:
            Optional async callback(event, error) for this handler's own
            callback failure. Does not receive normal task cancellation.
        on_cancelled:
            Optional async callback(event) for cancellation cleanup, including
            core closure of an already running event. Queued events discarded
            during closure do not receive this notification.

    Dispatch rules:
        1. Each event instance is dispatched in its own task.
        2. Higher-priority buckets dispatch before lower-priority buckets.
        3. Handlers in one bucket retain their explicit or registration order.
        4. ``between_handlers`` determines placement when supplied and cannot
           be combined with an explicit priority.
        5. Matching handler references and their order are captured when the
           event is dequeued, before waiting for dispatch capacity. Foreground
           execution, background tasks and cancellation notifications use this
           list without registry lookups or matching checks. Registration
           changes affect subsequent dequeues. Replacing a subscription does
           not modify the captured handler record of an earlier event.
        6. Events with different exact names may dispatch concurrently.
        7. Calling :meth:`ApixEvent.accept` skips subsequent core functions,
           while applicable error and acceptance notifications still run.
        8. Replacing a named subscription installs its new configuration as one
           operation; validation failure preserves the old registration.

    Examples:
        Register handlers by priority::

            @subscribe("job.*", priority=10)
            async def validate_job_event(event):
                ...

            @subscribe("job.*", priority=1)
            async def persist_job_event(event):
                ...

        Insert a handler before an existing handler::

            @subscribe(
                "job.*",
                between_handlers=(None, "persist_job_event"),
            )
            async def enrich_job_event(event):
                ...

    Returns:
        A decorator that returns the supplied function unchanged after
        successful registration or replacement.

    Raises:
        ValueError:
            If no event-name pattern is supplied; a pattern is empty;
            ``between_handlers`` is malformed; both boundaries are ``None``;
            boundary names are empty or equal; explicit priority is combined
            with boundaries; boundaries are reversed; or priority is not
            finite; or the group is empty.

        TypeError:
            If a priority is not numeric or the decorated callback is not
            callable, or the group is not a string.

        EventHandlerNotRegisteredError:
            If a non-``None`` boundary handler is not actively registered.

        EventHandlerAlreadyRegisteredError:
            If ``exist_ok`` is ``False`` and the function name already exists
            in the handler registry.
    """
    if priority is not None:
        priority = validate_number(priority, "priority")
    if name is not None:
        name = validate_non_empty_string(name, "Handler name")

    def decorator[HandlerT: EventHandlerFunc | ApixEventHandler](
        func: HandlerT,
    ) -> HandlerT:
        boundaries = between_handlers
        if isinstance(boundaries, tuple) and len(boundaries) == 2:
            boundaries = tuple(
                _resolve_handler_name(reference) if ismethod(reference) else reference
                for reference in boundaries
            )
        entry = _prepare_handler(
            func, event_names, name=name, priority=priority,
            between_handlers=boundaries, filter_event=filter_event,
            stop_when_error=stop_when_error, idempotent=idempotent,
            depends_on=None if depends_on is None else _resolve_handler_name(depends_on),
            time_out=time_out,
            background=background, group=group, on_accepted=on_accepted,
            on_has_error=on_has_error, on_error=on_error, on_cancelled=on_cancelled,
        )
        registry = get_handler_registry()
        registry.register_handler(entry, exist_ok=exist_ok)
        if isinstance(func, ApixEventHandler):
            for field in ApixEventHandler._CONFIG_FIELDS:
                setattr(func, field, getattr(entry, field))
            registry.registry[entry._name] = func
        return func

    return decorator


def unsubscribe(
    handler_name: str | None = None,
    *,
    group: str | None = None,
    missing_ok: bool = True,
) -> None:
    """Remove one handler by name or all handlers in an exact group.

    Supply exactly one of ``handler_name`` and ``group``. Group removal uses
    the group index and compacts affected priority buckets in a batch, without
    scanning the handler registry. The selected registrations are all removed
    before application logging callbacks run. Unknown names or groups are
    ignored unless ``missing_ok=False``.
    Already dequeued events retain their captured handler references.

    Removal is synchronous on the shared runtime.
    """
    _remove_subscriptions(handler_name, group=group, missing_ok=missing_ok)


async def aunsubscribe(
    handler_name: str | None = None, *, group: str | None = None,
    missing_ok: bool = True,
) -> None:
    """Remove registrations and await their captured chains and background work.

    Args:
        handler_name: One exact registered name, mutually exclusive with group.
        group: One exact group, mutually exclusive with handler_name.
        missing_ok: Ignore missing registrations by default. False raises
            EventHandlerNotRegisteredError if neither current nor removed
            in-flight registrations match.

    Removal happens before the first suspension and preserves already captured
    chains. Successful return means the selected handlers can no longer be
    called by the runtime, including cancellation notifications and background
    work. Removed in-flight registrations under the same name/group are also
    joined, allowing retries after cancellation or earlier synchronous removal.
    New registrations installed after removal are outside this call's scope.

    Only target-handler usage is drained, not unrelated handlers' background
    work, downstream events or application-created tasks. Call from an external
    lifecycle task on the owning loop, before stopping consumption: a stopped
    pending event retains its references until restart or closure. A handler
    must not await its own unregistration, directly or through a child task:
    its remaining reference cannot be released until that handler returns.
    The caller owns these task dependencies; execution contexts are not tracked.

    Cancelling or timing out this call leaves removal in effect and does not
    cancel event work or other callers. Retry to join the remaining work;
    release resources only after a successful return.

    Raises:
        ValueError: If both or neither selector is supplied, or group is invalid.
        TypeError: If group is not a string.
        RuntimeError: If no core exists.
        EventHandlerNotRegisteredError: If missing_ok=False and nothing matches.

    Example::

        await aunsubscribe(group="workers")
        await worker_resources.close()
    """
    handlers = _remove_subscriptions(
        handler_name, group=group, missing_ok=missing_ok, drain=True,
    )
    for handler in handlers:
        await handler._wait_drained()


def _remove_subscriptions(
    handler_name: str | None, *, group: str | None, missing_ok: bool,
    drain: bool = False,
) -> tuple[ApixEventHandler, ...]:
    """Share selector validation/removal and optionally include retired entries."""
    if (handler_name is None) == (group is None):
        raise ValueError("Supply exactly one of handler_name and group.")
    registry = get_handler_registry()
    retired = registry.get_retired_handlers(handler_name=handler_name, group=group) if drain else ()
    if group is not None:
        removed = registry.unregister_group(group, missing_ok=missing_ok or bool(retired))
    else:
        removed = registry.unregister_handler(handler_name, missing_ok=missing_ok or bool(retired))
    return retired + removed


def get_handler(
    handler_name: str,
) -> ApixEventHandler | None:
    return get_handler_registry().get_handler(handler_name)


def get_handler_meta(
    handler_name: _HandlerReference,
) -> dict | None:
    """Return an independent snapshot of one registered handler's metadata.

    Args:
        handler_name: A full registration name, or a bound instance method with
            an automatic handles() registration in the current core. Method
            lookup ignores manual registrations of the same function.

    Unknown names and inactive automatic methods return None. Subscription and
    exclusion patterns are copied into lists, so modifying the snapshot cannot
    change routing. The returned name can be used by subscribe() or unsubscribe().
    Registration records and their writable fields remain internal.

    Raises:
        TypeError: If the reference is neither a string nor a bound instance
            method, including unbound functions and bound class methods.
        RuntimeError: If create_core() has not been called.
    """
    name = _resolve_handler_name(handler_name, missing_ok=True)
    handler = None if name is None else get_handler_registry().get_handler(name)
    if handler is None:
        return None
    return {
        'id': handler._id,
        'name': handler._name,
        'group': handler._group,
        'register_order': handler._register_order,
        'subscribe': list(handler._subscribe),
        'filter_event': list(handler._filter_event),
        'priority': handler._priority,
        'between_handlers': handler._between_handlers,
        'stop_when_error': handler._stop_when_error,
        'idempotent': handler._idempotent,
        'depends_on': handler._depends_on,
        'time_out': handler._time_out,
        'background': handler._background,
    }


def is_registered(
    handler_name: _HandlerReference,
) -> bool:
    """Check a full name or an automatically registered bound instance method.

    Inactive methods return False, including methods also registered manually.
    Reference types and exceptions follow get_handler_meta().
    """
    name = _resolve_handler_name(handler_name, missing_ok=True)
    return name is not None and name in get_handler_registry()


def get_unmatched_subscriptions(handler_name: _HandlerReference) -> list[str]:
    """Return patterns that matched no observed event name for one registration.

    Accepts a full registration name or an automatically registered bound
    instance method in the current core. Missing registrations raise
    EventHandlerNotRegisteredError. Reference types and other exceptions follow
    get_handler_meta(). Manual subscriptions are located by their string names.
    """
    return get_handler_registry().get_unmatched_subscriptions(
        _resolve_handler_name(handler_name),
    )


def handles[HandlerT: Callable[..., Awaitable[None]]](
    *event_names: str,
    priority: float | None = None,
    between_handlers: tuple[_HandlerReference | None, _HandlerReference | None] | None = None,
    filter_event: list[str] | None = None,
    stop_when_error: bool | None = None,
    idempotent: Literal["depends_on", "self", "all"] | None = None,
    depends_on: _HandlerReference | None = None,
    time_out: float | None = None,
    background: bool | None = None,
    group: str | None = None,
    on_accepted: Callable[..., Awaitable[None]] | None = None,
    on_has_error: Callable[..., Awaitable[None]] | None = None,
    on_error: Callable[..., Awaitable[None]] | None = None,
    on_cancelled: Callable[..., Awaitable[None]] | None = None,
) -> Callable[[HandlerT], HandlerT]:
    """Declare one automatic subscription on an ordinary async instance method.

    Returns the original function unchanged and does not access the core.
    Decorate its concrete class with :func:`subscriber` to register the bound
    method after initialization. Each function accepts one declaration, which
    may contain multiple event-name patterns. Stacking with staticmethod,
    classmethod or property is unsupported and raises TypeError.

    Args:
        event_names: One or more case-sensitive event-name patterns.
        priority: Higher values run first; defaults to 1 without boundaries.
        between_handlers: Two boundaries, at least one non-None. A function
            declared on this object refers to its automatic handler; a bound
            method of another object refers to that object's active automatic
            handler. Strings retain subscribe()'s full handler-name semantics.
            Dependencies register first. Missing references raise
            EventHandlerNotRegisteredError and cycles raise ValueError during
            registration. Cannot be combined with priority.
        filter_event: Excluded event patterns, captured as an independent tuple.
        stop_when_error: Skip the core function after upstream errors (default
            True); applicable notifications still run.
        idempotent: "depends_on" checks only the predecessor, "self" only this
            handler's own seen record, "all" both (default). Cancellation
            cleanup remains independent. None uses the default for a new handler.
        depends_on: Required predecessor name, own declared function or active
            automatically registered bound method. Checked only in seen when
            idempotent is "depends_on" or "all"; does not change ordering. None means no dependency.
        time_out: Per-callback seconds; None or non-positive means unlimited.
        background: Schedule without waiting for completion (default False).
        group: Exact removal group; defaults to "global".
        on_accepted: Async callback(event) for accepted events.
        on_has_error: Async callback(event) for upstream errors.
        on_error: Async callback(event, error) for this handler's own errors.
        on_cancelled: Async callback(event) for cancellation cleanup.

    Notification functions defined on the class are bound to the initialized
    object; independent functions and already bound callbacks stay unchanged.
    Remaining option, dispatch and validation rules match subscribe(). There
    are no name or exist_ok options: names are generated per object and
    registration never replaces an existing handler. Registration errors
    propagate from construction or explicit handle() calls after rolling back
    this attempt's handlers.

    Raises:
        TypeError: If the target is not an ordinary async function.
        ValueError: If the function already has a handles declaration.

    Example::

        @subscriber
        class Worker:
            @handles("job.ready", group="workers")
            async def process(self, event):
                ...
    """
    declaration = _HandlerDeclaration(tuple(event_names), {
        "priority": priority,
        "between_handlers": between_handlers,
        "filter_event": tuple(filter_event) if filter_event is not None else (),
        "stop_when_error": stop_when_error,
        "idempotent": idempotent,
        "depends_on": depends_on,
        "time_out": time_out,
        "background": background,
        "group": group,
        "on_accepted": on_accepted,
        "on_has_error": on_has_error,
        "on_error": on_error,
        "on_cancelled": on_cancelled,
    })

    def decorate(func: HandlerT) -> HandlerT:
        if not isfunction(func) or not iscoroutinefunction(func):
            raise TypeError("handles requires an ordinary async instance method.")
        if _DECLARATION in vars(func):
            raise ValueError("Each method supports only one handles declaration.")
        setattr(func, _DECLARATION, declaration)
        return func

    return decorate


@overload
def subscriber[ClassT: type](cls: ClassT, *, init: bool = False) -> ClassT: ...


@overload
def subscriber[ClassT: type](
    cls: None = None, *, init: bool = False,
) -> Callable[[ClassT], ClassT]: ...


def subscriber[ClassT: type](
    cls: ClassT | None = None, *, init: bool = False,
) -> ClassT | Callable[[ClassT], ClassT]:
    """Declare a subscriber class with optional registration at initialization.

    Args:
        cls: The decorated class. Omit when using @subscriber(init=False)
            or @subscriber(). Both forms return the same class.
        init: Register declared methods after successful initialization when
            True. Defaults to False: construction does not access the core or
            register handlers; call handle(instance) explicitly after
            create_core() when registration is needed.

    With init=True, returns the same class with its __init__ wrapped. When
    combined with dataclass (including slots=True or frozen=True), place
    subscriber outermost so the dataclass initializer is generated first. The
    caller is responsible for this decorator order. Class decoration needs no
    core; call create_core() before constructing an object with declarations
    and init=True.
    The original initializer must return normally before registration begins.
    Construction succeeds only after all registrations succeed. Failure removes
    this attempt's registrations and re-raises the original exception. Async
    resource startup such as await obj.start() remains application-owned.

    Python's method resolution order determines effective declarations. An
    override without handles removes the inherited subscription; aliases of the
    same function register once. Every concrete class requiring automatic
    registration must carry this decorator with init=True. Decorated base
    initializers do not register early, and undecorated subclasses do not
    register automatically.
    Each concrete class's init setting applies independently of its bases.

    One uuid4().hex prefix is shared by an object's current automatic handlers.
    The registry holds the object until its final registration is removed or
    the core closes; unhandle() removes registrations explicitly and handle()
    registers the same object again after full removal. Objects need
    no writable attributes, hash implementation, name or __name__. Repeated
    initialization while any automatic registration remains does not add or
    restore handlers. A new registration cycle after full removal uses a new
    prefix. Existing dequeued events retain their captured bound methods.

    Raises:
        TypeError: If cls is not a class, or a declared method is wrapped in
            staticmethod, classmethod or property.
        ValueError: If this exact class has already been decorated.
        RuntimeError: During automatic registration if the core has not been
            created.
        CoreClosedError: During automatic registration if core closure has begun.
        EventHandlerNotRegisteredError: During automatic registration for missing
            insertion boundaries; invalid options and dependency cycles also
            propagate as registration errors.
    """
    if cls is None:
        return lambda cls: subscriber(cls, init=init)
    if not isclass(cls):
        raise TypeError("subscriber requires a class.")
    if _SUBSCRIBER in vars(cls):
        raise ValueError("This class already has a subscriber decorator.")

    seen_names = set()
    function_names = {}
    methods = {}
    for base in cls.__mro__:
        for name, value in vars(base).items():
            if name in seen_names:
                continue
            seen_names.add(name)
            if isinstance(value, (staticmethod, classmethod)):
                descriptor_functions = (value.__func__,)
            elif isinstance(value, property):
                descriptor_functions = (value.fget, value.fset, value.fdel)
            else:
                descriptor_functions = None
            if descriptor_functions is not None:
                if any(
                    isfunction(function) and _DECLARATION in vars(function)
                    for function in descriptor_functions
                ):
                    raise TypeError(
                        "handles cannot be combined with staticmethod, classmethod or property."
                    )
                continue
            if not isfunction(value):
                continue
            function = value
            declaration = vars(function).get(_DECLARATION)
            if function in function_names:
                continue
            function_names[function] = name
            if declaration is not None:
                methods[function] = _DeclaredMethod(name, declaration)

    if init:
        original_init = cls.__init__

        @wraps(original_init)
        def init_and_subscribe(self, *args, **kwargs):
            result = original_init(self, *args, **kwargs)
            if result is None and type(self) is cls:
                handle(self)
            return result

        cls.__init__ = init_and_subscribe

    setattr(cls, _SUBSCRIBER, _SubscriberDefinition(methods, function_names))
    return cls


def unhandle(target: object, *, missing_ok: bool = True) -> None:
    """Remove automatic subscriptions of an object or one bound instance method.

    Args:
        target: A subscriber instance, or obj.method. A bound method is located
            by its owning object and original function, so repeated attribute
            reads work. Removing a method removes all its event patterns.
        missing_ok: Ignore absent automatic registrations by default; False
            raises EventHandlerNotRegisteredError if none belongs to target.

    Only the current core's automatic registrations are affected. Manual
    subscribe() registrations, other objects and replacement handlers remain
    intact. Removal is synchronous; captured in-flight handlers can finish.
    Removing the final handler releases the registry's object record; no
    additional unsubscribe() call is needed. Captured executions still retain
    the object until they finish, including retired registrations used for
    async drain retries. Use aunhandle() to wait for that execution to finish.
    This does not run application cleanup callbacks or repeat initialization.

    Raises:
        TypeError: If target is an unbound function or a bound class method.
        RuntimeError: If create_core() has not been called.
        EventHandlerNotRegisteredError: If missing_ok=False and no automatic
            registration remains for this object or method.

    Example::

        unhandle(worker.process)
        unhandle(worker, missing_ok=False)  # Remove remaining methods.
    """
    _remove_declared_subscriptions(target, missing_ok=missing_ok)


async def aunhandle(target: object, *, missing_ok: bool = True) -> None:
    """Remove an object's declared subscriptions and await safe resource release.

    Args:
        target: A subscriber instance or one bound instance method, as in
            unhandle(). Only handles declarations are selected; independent
            subscribe() registrations of that method are unaffected.
        missing_ok: Ignore absent registrations by default. False raises
            EventHandlerNotRegisteredError if no current or removed in-flight
            declaration belongs to target.

    Joins captured foreground chains, their cancellation notifications, and
    target handlers' background tasks. Also joins declarations removed earlier
    by unhandle(), unsubscribe(), replacement, or an interrupted aunhandle().
    Removal precedes the first suspension. Successful return permits releasing
    resources used exclusively by these declarations. Application-created
    tasks and independently registered resource users remain caller-owned.

    Run on the owning loop in an external lifecycle task before stopping
    consumption. A handler must not await its own unregistration, directly or
    through a child task; the caller owns task dependencies. Cancellation
    preserves removal and remaining execution; retry before releasing resources.
    Registration after removal is outside this call's scope and must be
    coordinated by the application.

    Raises:
        TypeError: If target is an unbound function or a bound class method.
        RuntimeError: If no core exists.
        EventHandlerNotRegisteredError: If missing_ok=False and nothing matches.

    Example::

        await aunhandle(worker)
        await worker.close_resources()
    """
    handlers = _remove_declared_subscriptions(target, missing_ok=missing_ok, drain=True)
    for handler in handlers:
        await handler._wait_drained()


def _remove_declared_subscriptions(
    target: object, *, missing_ok: bool, drain: bool = False,
) -> tuple[ApixEventHandler, ...]:
    """Resolve object/method ownership and remove current declarations."""
    function = None
    if isfunction(target):
        raise TypeError("unhandle requires an object or a bound instance method.")
    if ismethod(target):
        if isclass(target.__self__):
            raise TypeError("unhandle requires an instance, not a bound class method.")
        function = target.__func__
        target = target.__self__
    registry = get_handler_registry()
    retired = registry.get_retired_handlers(subscriber=(target, function)) if drain else ()
    removed = registry.unregister_declared_handlers(
        target, function=function, missing_ok=missing_ok or bool(retired),
    )
    return retired + removed


def handle(instance: object) -> None:
    """Register a subscriber object or one declared bound method in the current core.

    Args:
        instance: An initialized object whose concrete class carries subscriber,
            or one of its bound instance methods declared with handles().
            Construction calls this automatically with subscriber(init=True).
            With subscriber(init=False), call it explicitly for the initial
            registration. Call it after unhandle(instance) or after creating a
            replacement core to reuse the object without rerunning its
            initializer.

    With an object, any remaining automatic registration makes this a no-op.
    With a bound method, only that declaration is installed; an already active
    method is a no-op. Remaining registrations keep their names and order, and
    the restored method shares their prefix. No other method is restored
    implicitly, including insertion boundaries: those must already be active.
    After full removal, registration uses a new shared name prefix.
    Boundaries must be active in the current core. Each failed attempt rolls
    back its own registrations and preserves the original error. Application
    resource startup and cleanup remain the caller's responsibility.

    Raises:
        TypeError: If the concrete class is not decorated with subscriber, or
            the target is an unbound function, a class method, or a method
            without an effective handles() declaration.
        RuntimeError: If create_core() has not been called.
        CoreClosedError: If new registration is attempted after closure begins.
        EventHandlerNotRegisteredError: If an insertion boundary is absent.
        ValueError: If declarations contain a dependency cycle or invalid options.

    Example::

        unhandle(worker)
        handle(worker)  # Reuse initialized resources and register again.
        unhandle(worker.process)
        handle(worker.process)  # Restore only this method.
    """
    function = None
    if ismethod(instance):
        if isclass(instance.__self__):
            raise TypeError("handle requires an instance, not a bound class method.")
        function = instance.__func__
        instance = instance.__self__
    definition = vars(type(instance)).get(_SUBSCRIBER)
    if definition is None:
        raise TypeError("handle requires an instance of a concrete @subscriber class.")
    if function is not None and function not in definition.methods:
        raise TypeError("handle requires a method with an effective handles declaration.")
    if not definition.methods:
        return
    registry = get_handler_registry()
    with registry.subscriber_registration(instance, function=function) as record:
        if record is None:
            return
        for method_name, function, event_names, options in _prepare_declared_handlers(
            instance, definition, record.prefix, function=function,
        ):
            bound_method = getattr(instance, method_name)
            if options["priority"] is not None:
                options["priority"] = validate_number(options["priority"], "priority")
            entry = _prepare_handler(
                bound_method, event_names,
                name=f"{record.prefix}.{method_name}", **options,
            )
            registry.register_handler(entry, exist_ok=False, subscriber=(record, function))


def _prepare_declared_handlers(
    instance: object, definition: _SubscriberDefinition, prefix: str,
    *, function: FunctionType | None = None,
) -> Iterator[tuple[str, FunctionType, tuple[str, ...], dict]]:
    """Resolve method references, bind notifications, and order declarations."""
    names = {
        function: f"{prefix}.{method.name}"
        for function, method in definition.methods.items()
    }
    dependencies = {}
    options_by_function = {}
    methods = definition.methods if function is None else {function: definition.methods[function]}
    for function, method in methods.items():
        options = method.declaration.options.copy()
        dependencies[function] = set()
        for option in ("between_handlers", "depends_on"):
            value = options[option]
            if value is None:
                continue
            if option == "between_handlers":
                if not isinstance(value, tuple) or len(value) != 2:
                    raise ValueError("between_handlers must be a tuple containing exactly two boundaries.")
                references = value
            else:
                references = (value,)
            resolved = []
            for reference in references:
                referenced_function = reference.__func__ if ismethod(reference) else reference
                if isfunction(reference) or (ismethod(reference) and reference.__self__ is instance):
                    if referenced_function not in names:
                        raise EventHandlerNotRegisteredError(
                            "Referenced method has no effective handles declaration on this object."
                        )
                    resolved.append(names[referenced_function])
                    if option == "between_handlers" and referenced_function in methods:
                        dependencies[function].add(referenced_function)
                elif ismethod(reference):
                    resolved.append(_resolve_handler_name(reference))
                else:
                    resolved.append(reference)
            options[option] = tuple(resolved) if option == "between_handlers" else resolved[0]
        for option in ("on_accepted", "on_has_error", "on_error", "on_cancelled"):
            callback = options[option]
            if isfunction(callback) and callback in definition.function_names:
                options[option] = getattr(instance, definition.function_names[callback])
        options_by_function[function] = options

    # Materialize the order so a cycle fails before installing any handlers.
    order = tuple(TopologicalSorter(dependencies).static_order())
    for function in order:
        method = definition.methods[function]
        yield method.name, function, method.declaration.event_names, options_by_function[function]


def _resolve_handler_name(
    reference: _HandlerReference, *, missing_ok: bool = False,
) -> str | None:
    """Resolve public name/method references without exposing handler records."""
    if isinstance(reference, str):
        return reference
    if not ismethod(reference) or isclass(reference.__self__):
        raise TypeError("Expected a handler name or a bound instance method.")
    name = get_handler_registry().get_declared_handler_name(
        reference.__self__, reference.__func__,
    )
    if name is None and not missing_ok:
        raise EventHandlerNotRegisteredError(
            "Referenced bound method has no active automatic subscription."
        )
    return name


def _prepare_handler(
    func: EventHandlerFunc | ApixEventHandler,
    event_names: tuple[str, ...],
    *,
    name: str | None = None,
    priority: float | None = None,
    between_handlers: tuple[str | None, str | None] | None = None,
    filter_event: list[str] | tuple[str, ...] | None = None,
    stop_when_error: bool | None = None,
    idempotent: Literal["depends_on", "self", "all"] | None = None,
    depends_on: str | None = None,
    time_out: float | None = None,
    background: bool | None = None,
    group: str | None = None,
    on_accepted: EventHandlerFunc | None = None,
    on_has_error: EventHandlerFunc | None = None,
    on_error: EventHandlerErrorFunc | None = None,
    on_cancelled: EventHandlerFunc | None = None,
) -> ApixEventHandler:
    """Stage shared subscription metadata without mutating a live handler.

    None execution options preserve an existing handler's settings. This is
    shared by ordinary and automatic registration. Entry points validate explicit
    priorities and ordinary names; automatic names use the registry's prefix.
    """
    handler_name = func.__name__ if name is None else name
    if isinstance(func, ApixEventHandler):
        entry = copy(func)
        entry._in_flight = 0
        entry._drained = None
        entry._on_drained = None
    else:
        entry = ApixEventHandler(func)
    entry._name = handler_name
    entry._subscribe = event_names
    entry._filter_event = tuple(filter_event) if filter_event is not None else ()
    entry._priority = 1 if priority is None and between_handlers is None else priority
    entry._between_handlers = between_handlers
    entry._depends_on = (
        None if depends_on is None else validate_non_empty_string(depends_on, "Handler depends_on")
    )
    if group is not None:
        entry._group = group
    if stop_when_error is not None:
        entry._stop_when_error = stop_when_error
    if idempotent is not None:
        if idempotent not in ("depends_on", "self", "all"):
            raise ValueError("idempotent must be 'depends_on', 'self' or 'all'.")
        entry._idempotent = idempotent
    if time_out is not None:
        entry._time_out = time_out
    if background is not None:
        entry._background = background
    for field, callback in (
        ("_on_accepted", on_accepted), ("_on_has_error", on_has_error),
        ("_on_error", on_error), ("_on_cancelled", on_cancelled),
    ):
        if callback is not None:
            setattr(entry, field, callback)
    return entry


__all__ = [
    "subscribe",
    "unsubscribe",
    "aunsubscribe",
    "handles",
    "subscriber",
    "handle",
    "unhandle",
    "aunhandle",
    "get_handler_meta",
    "is_registered",
    "get_unmatched_subscriptions",
]
