"""Instance subscriptions through construction, dispatch and every removal path."""

import asyncio
from dataclasses import dataclass, field
import gc
import weakref

import pytest

from apixis import (
    EventHandlerAlreadyRegisteredError,
    EventHandlerNotRegisteredError,
    close_core,
    create_core,
    get_handler_meta,
    get_unmatched_subscriptions,
    handle,
    is_registered,
    Logger,
    handles,
    post_and_wait,
    start_core,
    subscribe,
    subscriber,
    unhandle,
    unsubscribe,
)
from apixis.core.event import factory
from apixis.core.event.factory import get_handler_registry


def names(event_name="job.ready"):
    return get_handler_registry().get_handlers_chain_for_event(event_name)


async def test_restore_one_method_preserves_other_registrations_and_prefix():
    seen = []

    @subscriber(init=True)
    class Worker:
        @handles("job.ready", priority=2)
        async def first(self, event):
            seen.append("first")

        @handles("job.ready")
        async def second(self, event):
            seen.append("second")

    worker = Worker()
    first_meta, second_meta = get_handler_meta(worker.first), get_handler_meta(worker.second)
    unhandle(worker.first)
    handle(worker)  # Existing object-wide idempotency remains unchanged.
    assert not is_registered(worker.first)
    handle(worker.first)
    handle(worker.first)
    assert get_handler_meta(worker.first)["name"] == first_meta["name"]
    assert get_handler_meta(worker.second) == second_meta
    await post_and_wait(event_name="job.ready")
    assert seen == ["first", "second"]


@pytest.mark.parametrize("remove_all", [False, True])
async def test_method_registration_selects_only_requested_inherited_alias(remove_all):
    seen = []

    class Base:
        @handles("job.ready")
        async def first(self, event):
            seen.append("first")

    @subscriber(init=False)
    class Worker(Base):
        alias = Base.first

        @handles("job.ready")
        async def second(self, event):
            seen.append("second")

    worker = Worker()
    if remove_all:
        handle(worker)
        unhandle(worker)
    handle(worker.alias)
    handle(worker.first)
    assert is_registered(worker.first)
    assert not is_registered(worker.second)
    await post_and_wait(event_name="job.ready")
    assert seen == ["first"]
    unhandle(worker.first)
    assert names() == []


def test_method_restore_requires_active_boundaries_without_restoring_them():
    @subscriber(init=True)
    class Worker:
        @handles("job.ready")
        async def first(self, event):
            pass

        @handles("job.ready", between_handlers=(first, None))
        async def second(self, event):
            pass

        @handles("job.ready")
        async def third(self, event):
            pass

    worker = Worker()
    unhandle(worker.first)
    unhandle(worker.second)
    third_meta = get_handler_meta(worker.third)
    with pytest.raises(EventHandlerNotRegisteredError):
        handle(worker.second)
    assert not is_registered(worker.first)
    assert not is_registered(worker.second)
    assert get_handler_meta(worker.third) == third_meta
    handle(worker.first)
    handle(worker.second)
    assert names().index(get_handler_meta(worker.first)["name"]) < names().index(
        get_handler_meta(worker.second)["name"]
    )


def test_failed_method_restore_rolls_back_only_new_method(monkeypatch):
    @subscriber(init=True)
    class Worker:
        @handles("job.ready")
        async def first(self, event):
            pass

        @handles("job.ready")
        async def second(self, event):
            pass

    worker = Worker()
    unhandle(worker.first)
    second_meta = get_handler_meta(worker.second)

    def fail_logging(message):
        if message.startswith("Registered handler"):
            raise RuntimeError("logging failed")

    with monkeypatch.context() as patch:
        patch.setattr(Logger, "debug", fail_logging)
        with pytest.raises(RuntimeError, match="logging failed"):
            handle(worker.first)
    assert not is_registered(worker.first)
    assert get_handler_meta(worker.second) == second_meta
    handle(worker.first)
    assert is_registered(worker.first)


def test_method_registration_rejects_non_declared_or_non_instance_methods():
    @subscriber(init=False)
    class Worker:
        @handles("job.ready")
        async def first(self, event):
            pass

        async def plain(self, event):
            pass

        @classmethod
        async def class_method(cls, event):
            pass

    worker = Worker()
    for target in (Worker.first, worker.plain, Worker.class_method):
        with pytest.raises(TypeError):
            handle(target)
    assert names() == []


def test_method_restore_preserves_manual_same_name_replacement():
    @subscriber(init=True)
    class Worker:
        @handles("job.ready")
        async def first(self, event):
            pass

        @handles("other")
        async def second(self, event):
            pass

    worker = Worker()
    name = get_handler_meta(worker.first)["name"]

    @subscribe("job.ready", name=name)
    async def replacement(event):
        pass

    with pytest.raises(EventHandlerAlreadyRegisteredError):
        handle(worker.first)
    assert names() == [name]
    assert not is_registered(worker.first)
    assert is_registered(worker.second)
    unsubscribe(name)
    handle(worker.first)
    assert get_handler_meta(worker.first)["name"] == name


@pytest.mark.parametrize("decorate", [subscriber(init=True)])
def test_declarations_and_class_decoration_do_not_need_core(monkeypatch, decorate):
    monkeypatch.setattr(factory._context, "core", None)

    async def receive(self, event):
        pass

    assert handles("job.ready")(receive) is receive

    class Worker:
        handle = receive

        @property
        def unrelated(self):
            pytest.fail("Class inspection must not evaluate properties")

    assert decorate(Worker) is Worker
    with pytest.raises(RuntimeError, match="create_core"):
        Worker()
    assert factory._context.core is None


@pytest.mark.parametrize("decorate", [subscriber, subscriber(), subscriber(init=False)])
async def test_manual_subscriber_can_be_initialized_before_core_creation(monkeypatch, decorate):
    monkeypatch.setattr(factory._context, "core", None)

    @decorate
    class Worker:
        def __init__(self):
            self.seen = []

        @handles("job.ready")
        async def receive(self, event):
            self.seen.append(event.context)

    worker = Worker()
    assert factory._context.core is None
    with pytest.raises(RuntimeError, match="create_core"):
        handle(worker)
    create_core()
    await start_core()
    await post_and_wait(event_name="job.ready", context="before")
    assert not is_registered(worker.receive)
    assert worker.seen == []

    handle(worker)
    name = get_handler_meta(worker.receive)["name"]
    handle(worker)
    assert get_handler_meta(worker.receive)["name"] == name
    await post_and_wait(event_name="job.ready", context="registered")
    unhandle(worker, missing_ok=False)
    await post_and_wait(event_name="job.ready", context="removed")
    assert worker.seen == ["registered"]
    handle(worker)
    await post_and_wait(event_name="job.ready", context="registered again")
    assert worker.seen == ["registered", "registered again"]


@pytest.mark.parametrize("decorate", [subscriber, subscriber(), subscriber(init=False)])
def test_manual_subscriber_preserves_initializer_and_has_no_core_dependency(monkeypatch, decorate):
    monkeypatch.setattr(factory._context, "core", None)

    class Worker:
        def __init__(self, value):
            self.value = value

        @handles("job.ready")
        async def receive(self, event):
            pass

    initializer = Worker.__init__
    decorate(Worker)
    assert Worker.__init__ is initializer
    assert Worker(42).value == 42
    assert factory._context.core is None


@pytest.mark.parametrize("decorate", [subscriber, subscriber()])
def test_default_subscriber_does_not_inherit_automatic_registration(monkeypatch, decorate):
    monkeypatch.setattr(factory._context, "core", None)

    @subscriber(init=True)
    class Base:
        @handles("job.ready")
        async def receive(self, event):
            pass

    @decorate
    class Child(Base):
        pass

    Child()
    assert factory._context.core is None


@pytest.mark.parametrize("base_init", [False, True])
@pytest.mark.parametrize("child_init", [False, True])
@pytest.mark.parametrize("inherit_init", [False, True])
async def test_concrete_subscriber_controls_initial_registration(
    base_init, child_init, inherit_init,
):
    @subscriber(init=base_init)
    class Base:
        def __init__(self):
            self.seen = []

        @handles("job.ready")
        async def receive(self, event):
            self.seen.append(event.context)

    if inherit_init:
        @subscriber(init=child_init)
        class Child(Base):
            pass
    else:
        @subscriber(init=child_init)
        class Child(Base):
            def __init__(self):
                super().__init__()
                assert not is_registered(self.receive)

    worker = Child()
    assert is_registered(worker.receive) is child_init
    await post_and_wait(event_name="job.ready", context="initial")
    assert worker.seen == (["initial"] if child_init else [])
    handle(worker)
    await post_and_wait(event_name="job.ready", context="handled")
    assert worker.seen == (["initial", "handled"] if child_init else ["handled"])
    unhandle(worker, missing_ok=False)
    assert not is_registered(worker.receive)


async def test_objects_have_independent_names_and_removal_scopes():
    @subscriber(init=True)
    class Worker:
        def __init__(self):
            self.seen = []

        @handles("job.ready", "job.retry", priority=10)
        async def handle(self, event):
            self.seen.append(event.event_name)

        @handles("job.saved")
        async def persist(self, event):
            self.seen.append(event.event_name)

    first, second = Worker(), Worker()
    first_name, second_name = names()
    first_prefix = first_name.split(".")[0]
    assert len(first_prefix) == 32 and int(first_prefix, 16) >= 0
    assert first_prefix != second_name.split(".")[0]
    assert names("job.saved")[0] == f"{first_prefix}.persist"
    assert get_handler_meta(first_name)["priority"] == 10
    assert get_handler_meta(first_name)["subscribe"] == ["job.ready", "job.retry"]
    await post_and_wait(event_name="job.ready")
    unhandle(first.handle, missing_ok=False)
    assert names("job.retry") == [second_name]
    await post_and_wait(event_name="job.retry")
    await post_and_wait(event_name="job.saved")
    unhandle(first, missing_ok=False)
    await post_and_wait(event_name="job.saved")
    assert first.seen == ["job.ready", "job.saved"]
    assert second.seen == ["job.ready", "job.retry", "job.saved", "job.saved"]
    unhandle(first.handle)
    unhandle(first)
    with pytest.raises(EventHandlerNotRegisteredError):
        unhandle(first, missing_ok=False)
    with pytest.raises(EventHandlerNotRegisteredError):
        unhandle(first.persist, missing_ok=False)
    with pytest.raises(TypeError):
        unhandle(Worker.handle)


async def test_unhashable_slotted_objects_need_no_private_state():
    @subscriber(init=True)
    class Worker:
        __slots__ = ("count",)
        __hash__ = None

        def __init__(self):
            self.count = 0

        def __eq__(self, other):
            pytest.fail("Object lookup must use identity")

        @handles("job.ready")
        async def receive(self, event):
            self.count += 1

    first, second = Worker(), Worker()
    await post_and_wait(event_name="job.ready")
    unhandle(first)
    await post_and_wait(event_name="job.ready")
    assert (first.count, second.count) == (1, 2)
    assert not hasattr(first, "__dict__")


@pytest.mark.parametrize("slots", [False, True])
@pytest.mark.parametrize("frozen", [False, True])
@pytest.mark.parametrize("init", [False, True])
async def test_subscriber_wraps_generated_dataclass_initialization(slots, frozen, init):
    @subscriber(init=init)
    @dataclass(slots=slots, frozen=frozen)
    class Worker:
        label: str
        seen: list[str] = field(default_factory=list)

        def __post_init__(self):
            self.seen.append(f"init:{self.label}")

        @handles("job.ready")
        async def receive(self, event):
            self.seen.append(self.label)

    worker = Worker("worker")
    assert worker.seen == ["init:worker"]
    assert is_registered(worker.receive) is init
    handle(worker)
    await post_and_wait(event_name="job.ready")
    assert worker.seen == ["init:worker", "worker"]
    assert is_registered(worker.receive)
    unhandle(worker)
    handle(worker)
    await post_and_wait(event_name="job.ready")
    assert worker.seen == ["init:worker", "worker", "worker"]


@pytest.mark.parametrize("replace_core", [False, True])
async def test_handle_reuses_initialized_objects_after_full_removal(replace_core):
    initialized = []

    @subscriber(init=True)
    class Worker:
        def __init__(self):
            initialized.append(self)
            self.seen = []

        @handles("job.ready")
        async def receive(self, event):
            self.seen.append(event.context)

    worker = Worker()
    old_name = get_handler_meta(worker.receive)["name"]
    handle(worker)
    assert get_handler_meta(worker.receive)["name"] == old_name
    await post_and_wait(event_name="job.ready", context="before")
    if replace_core:
        await close_core()
        create_core()
        await start_core()
    else:
        unhandle(worker)
    await post_and_wait(event_name="job.ready", context="detached")
    assert not is_registered(worker.receive)
    handle(worker)
    assert get_handler_meta(worker.receive)["name"] != old_name
    await post_and_wait(event_name="job.ready", context="after")
    assert worker.seen == ["before", "after"]
    assert initialized == [worker]


def test_handle_rejects_undecorated_concrete_classes():
    @subscriber(init=True)
    class Base:
        @handles("job.ready")
        async def receive(self, event):
            pass

    class Child(Base):
        pass

    with pytest.raises(TypeError, match="concrete @subscriber class"):
        handle(Child())
    with pytest.raises(TypeError, match="concrete @subscriber class"):
        handle(Base)
    assert not names()


def test_handle_rolls_back_failed_reregistration_and_can_retry():
    @subscribe("job.ready")
    async def anchor(event):
        pass

    @subscriber(init=True)
    class Worker:
        @handles("job.ready")
        async def first(self, event):
            pass

        @handles("job.ready", between_handlers=("anchor", None))
        async def second(self, event):
            pass

    worker = Worker()
    unhandle(worker)
    unsubscribe("anchor")
    with pytest.raises(EventHandlerNotRegisteredError):
        handle(worker)
    assert not is_registered(worker.first)
    assert not names()
    subscribe("job.ready")(anchor)
    handle(worker)
    assert is_registered(worker.first)
    assert is_registered(worker.second)


async def test_queries_and_ordinary_subscription_boundaries_accept_automatic_methods():
    calls = []

    @subscriber(init=True)
    class Worker:
        __hash__ = None

        @handles("job.ready", "job.unseen")
        async def receive(self, event):
            calls.append("worker")

    worker = Worker()
    name = get_handler_meta(worker.receive)["name"]
    assert get_handler_meta(worker.receive) == get_handler_meta(name)
    snapshot = get_handler_meta(worker.receive)
    snapshot["subscribe"].clear()
    assert get_handler_meta(worker.receive)["subscribe"] == ["job.ready", "job.unseen"]
    assert get_unmatched_subscriptions(worker.receive) == ["job.ready", "job.unseen"]

    @subscribe("job.ready", between_handlers=(None, worker.receive))
    async def before(event):
        calls.append("before")

    @subscribe("job.ready", between_handlers=(worker.receive, None))
    async def after(event):
        calls.append("after")

    @subscribe("job.ready", between_handlers=(worker.receive, "after"))
    async def middle(event):
        calls.append("middle")

    await post_and_wait(event_name="job.ready")
    assert calls == ["before", "worker", "middle", "after"]
    assert get_unmatched_subscriptions(worker.receive) == ["job.unseen"]


def test_inactive_method_references_do_not_fall_back_to_manual_or_replacement_handlers():
    @subscriber(init=True)
    class Worker:
        @handles("job.ready")
        async def receive(self, event):
            pass

    worker = Worker()
    name = get_handler_meta(worker.receive)["name"]
    subscribe("job.ready", name="manual")(worker.receive)

    @subscribe("job.ready", name=name)
    async def replacement(event):
        pass

    assert get_handler_meta(worker.receive) is None
    assert not is_registered(worker.receive)
    assert is_registered(name)
    assert is_registered("manual")
    with pytest.raises(EventHandlerNotRegisteredError):
        get_unmatched_subscriptions(worker.receive)
    with pytest.raises(EventHandlerNotRegisteredError):
        subscribe("job.ready", between_handlers=(worker.receive, None))(replacement)
    assert not is_registered("replacement")


@pytest.mark.parametrize("query", [get_handler_meta, is_registered, get_unmatched_subscriptions])
def test_method_queries_reject_unbound_functions_and_bound_class_methods(query):
    class Worker:
        async def receive(self, event):
            pass

        @classmethod
        async def receive_class(cls, event):
            pass

    with pytest.raises(TypeError, match="bound instance method"):
        query(Worker.receive)
    with pytest.raises(TypeError, match="bound instance method"):
        query(Worker.receive_class)


def test_filter_lists_are_snapshotted_at_declaration():
    patterns = ["job.*"]
    excluded = ["job.hidden"]

    @subscriber(init=True)
    class Worker:
        @handles(*patterns, filter_event=excluded)
        async def receive(self, event):
            pass

    patterns.clear()
    excluded.append("job.visible")
    worker = Worker()
    name, = names("job.visible")
    assert not names("job.hidden")
    assert get_handler_meta(name)["filter_event"] == ["job.hidden"]
    unhandle(worker)


@pytest.mark.parametrize("descriptor", [staticmethod, classmethod, property])
def test_unsupported_descriptors_are_rejected_in_both_decorator_orders(descriptor):
    async def receive(self, event):
        pass

    with pytest.raises(TypeError):
        handles("job.ready")(descriptor(receive))

    class Worker:
        method = descriptor(handles("job.ready")(receive))

    with pytest.raises(TypeError):
        subscriber(Worker, init=True)


def test_repeated_decorators_and_synchronous_methods_are_rejected():
    def sync(self, event):
        pass

    with pytest.raises(TypeError):
        handles("job.ready")(sync)

    async def receive(self, event):
        pass

    handles("job.ready")(receive)
    with pytest.raises(ValueError):
        handles("job.saved")(receive)

    @subscriber(init=True)
    class Worker:
        method = receive

    with pytest.raises(ValueError):
        subscriber(Worker, init=True)
    with pytest.raises(TypeError):
        subscriber(object())


async def test_decorated_bases_wait_for_complete_concrete_initialization():
    calls = []

    @subscriber(init=True)
    class Base:
        def __init__(self):
            assert not names()
            self.ready = "base"

        @handles("job.ready")
        async def receive(self, event):
            calls.append(self.ready)

    @subscriber(init=True)
    class Child(Base):
        def __init__(self):
            super().__init__()
            assert not names()
            self.ready = "child"

    child = Child()
    assert len(names()) == 1
    await post_and_wait(event_name="job.ready")
    assert calls == ["child"]
    unhandle(child)

    @subscriber(init=True)
    class InheritsInit(Base):
        pass

    inherited = InheritsInit()
    assert len(names()) == 1
    unhandle(inherited)

    class Undecorated(Base):
        pass

    Undecorated()
    assert not names()

    class OwnInit(Base):
        def __init__(self):
            super().__init__()

    OwnInit()
    assert not names()
    base = Base()
    assert len(names()) == 1
    unhandle(base)


async def test_mro_overrides_and_function_aliases_follow_actual_lookup():
    calls = []

    class Root:
        @handles("job.ready")
        async def inherited(self, event):
            calls.append("root")

        alias = inherited

        @handles("job.ready")
        async def replaced(self, event):
            pytest.fail("An unmarked override removes the inherited declaration")

    class Left(Root):
        async def replaced(self, event):
            pass

    class Right(Root):
        @handles("job.ready")
        async def inherited(self, event):
            calls.append("right")

    @subscriber(init=True)
    class Worker(Left, Right):
        # A function aliased under two effective names is registered once.
        other_alias = Right.inherited

    worker = Worker()
    assert len(names()) == 2
    await post_and_wait(event_name="job.ready")
    assert calls == ["right", "root"]
    unhandle(worker.inherited)
    assert len(names()) == 1
    unhandle(worker.alias)
    assert not names()


@pytest.mark.parametrize("bad_return", [False, True])
def test_failed_initializer_does_not_register(bad_return):
    @subscriber(init=True)
    class Worker:
        def __init__(self):
            if bad_return:
                return "invalid"
            raise RuntimeError("init failed")

        @handles("job.ready")
        async def receive(self, event):
            pass

    with pytest.raises(TypeError if bad_return else RuntimeError):
        Worker()
    assert not names()


@pytest.mark.parametrize("failure", [ValueError("registration failed"), asyncio.CancelledError()])
def test_registration_failure_rolls_back_only_this_object(monkeypatch, failure):
    @subscribe("job.ready")
    async def existing(event):
        pass

    @subscriber(init=True)
    class Worker:
        @handles("job.ready")
        async def first(self, event):
            pass

        @handles("job.ready")
        async def second(self, event):
            pass

    registry = get_handler_registry()
    register = registry.register_handler

    def fail_second(handler, **kwargs):
        if handler._name.endswith(".second"):
            raise failure
        register(handler, **kwargs)

    monkeypatch.setattr(registry, "register_handler", fail_second)
    with pytest.raises(type(failure)) as caught:
        Worker()
    assert caught.value is failure
    assert names() == ["existing"]


@pytest.mark.parametrize("init", [False, True])
def test_invalid_later_options_roll_back_earlier_registration(init):
    @subscriber(init=init)
    class Worker:
        @handles("job.ready")
        async def first(self, event):
            pass

        @handles("job.ready", between_handlers=("missing", None))
        async def second(self, event):
            pass

    if init:
        with pytest.raises(EventHandlerNotRegisteredError):
            Worker()
    else:
        worker = Worker()
        assert not names()
        with pytest.raises(EventHandlerNotRegisteredError):
            handle(worker)
    assert not names()


def test_registration_logging_errors_roll_back_and_preserve_original_error(monkeypatch):
    failure = RuntimeError("registration log failed")

    def log(message):
        if message.startswith("Registered handler") and ".second`" in message:
            raise failure
        if message.startswith("Unregistered handler"):
            raise RuntimeError("rollback log failed")

    monkeypatch.setattr(Logger, "_debug", log)

    @subscriber(init=True)
    class Worker:
        @handles("job.ready")
        async def first(self, event):
            pass

        @handles("job.ready")
        async def second(self, event):
            pass

    with pytest.raises(RuntimeError) as caught:
        Worker()
    assert caught.value is failure
    assert not names()
    assert not get_handler_registry()._subscribers
    assert not get_handler_registry()._handler_subscribers


def test_registration_logging_can_unhandle_the_already_associated_method(monkeypatch):
    constructed = []

    @subscriber(init=True)
    class Worker:
        def __init__(self):
            constructed.append(self)

        @handles("job.ready")
        async def receive(self, event):
            pass

    def log(message):
        if message.startswith("Registered handler"):
            unhandle(constructed[0].receive, missing_ok=False)

    monkeypatch.setattr(Logger, "_debug", log)
    worker = Worker()
    assert not names()
    with pytest.raises(EventHandlerNotRegisteredError):
        unhandle(worker, missing_ok=False)


async def test_rollback_preserves_a_replacement_installed_by_registration_logging(monkeypatch):
    failure = RuntimeError("registration log failed after replacement")
    replaced = False
    calls = []
    constructed = []

    async def replacement(event):
        calls.append("replacement")

    def log(message):
        nonlocal replaced
        if not replaced and message.startswith("Registered handler") and ".second`" in message:
            replaced = True
            name, = [name for name in names() if name.endswith(".second")]
            subscribe("job.ready", name=name)(replacement)
            raise failure

    @subscriber(init=True)
    class Worker:
        def __init__(self):
            constructed.append(self)

        @handles("job.ready")
        async def first(self, event):
            calls.append("first")

        @handles("job.ready")
        async def second(self, event):
            calls.append("second")

    monkeypatch.setattr(Logger, "_debug", log)
    with pytest.raises(RuntimeError) as caught:
        Worker()
    assert caught.value is failure
    unhandle(constructed[0])
    await post_and_wait(event_name="job.ready")
    assert calls == ["replacement"]
    with pytest.raises(EventHandlerNotRegisteredError):
        unhandle(constructed[0], missing_ok=False)


def test_method_lookup_failure_rolls_back_prior_registration():
    @subscriber(init=True)
    class Worker:
        def __getattribute__(self, name):
            if name == "second":
                raise LookupError("method lookup failed")
            return super().__getattribute__(name)

        @handles("job.ready")
        async def first(self, event):
            pass

        @handles("job.ready")
        async def second(self, event):
            pass

    with pytest.raises(LookupError, match="method lookup failed"):
        Worker()
    assert not names()


def test_singleton_reinitialization_is_idempotent_until_full_removal():
    @subscriber(init=True)
    class Worker:
        _instance = None

        def __new__(cls):
            if cls._instance is None:
                cls._instance = super().__new__(cls)
            return cls._instance

        @handles("job.ready")
        async def first(self, event):
            pass

        @handles("job.ready")
        async def second(self, event):
            pass

    worker = Worker()
    original_names = names().copy()
    assert Worker() is worker
    assert names() == original_names
    unhandle(worker.first)
    handle(worker)
    assert Worker() is worker
    assert names() == original_names[1:]
    unhandle(worker)
    handle(worker)
    assert len(names()) == 2
    assert set(names()).isdisjoint(original_names)


async def test_method_dependencies_support_forward_and_external_references():
    calls = []

    @subscribe("job.ready", priority=10)
    async def head(event):
        calls.append("head")

    @subscriber(init=True)
    class Existing:
        @handles("job.ready", priority=1)
        async def tail(self, event):
            calls.append("tail")

    existing = Existing()

    class Worker:
        async def middle(self, event):
            calls.append("middle")

        @handles("job.ready", between_handlers=("head", existing.tail))
        async def first(self, event):
            calls.append("first")

        @handles("job.ready", between_handlers=(first, existing.tail))
        async def last(self, event):
            calls.append("last")

    # Declare a forward reference after the class body is complete.
    handles("job.ready", between_handlers=(Worker.first, Worker.last))(Worker.middle)
    subscriber(Worker, init=True)
    worker = Worker()
    await post_and_wait(event_name="job.ready")
    assert calls == ["head", "first", "middle", "last", "tail"]
    unhandle(worker)


@pytest.mark.parametrize("cyclic", [False, True])
def test_missing_method_references_and_cycles_fail_without_registrations(cyclic):
    class Worker:
        async def first(self, event):
            pass

        async def second(self, event):
            pass

    handles("job.ready", between_handlers=(Worker.second, None))(Worker.first)
    if cyclic:
        handles("job.ready", between_handlers=(Worker.first, None))(Worker.second)
    subscriber(Worker, init=True)
    with pytest.raises(ValueError if cyclic else EventHandlerNotRegisteredError):
        Worker()
    assert not names()


def test_bound_reference_must_have_an_active_automatic_registration():
    @subscriber(init=True)
    class Existing:
        @handles("job.ready")
        async def receive(self, event):
            pass

    existing = Existing()

    @subscriber(init=True)
    class Worker:
        @handles("job.ready", between_handlers=(existing.receive, None))
        async def receive(self, event):
            pass

    unhandle(existing)
    # A manually registered bound method is not an automatic reference.
    subscribe("job.ready", name="manual")(existing.receive)
    with pytest.raises(EventHandlerNotRegisteredError):
        Worker()
    assert names() == ["manual"]


def test_existing_object_skips_resolution_of_now_removed_method_boundaries():
    @subscriber(init=True)
    class Existing:
        @handles("job.ready")
        async def receive(self, event):
            pass

    existing = Existing()

    @subscriber(init=True)
    class Worker:
        @handles("job.ready", between_handlers=(existing.receive, None))
        async def receive(self, event):
            pass

    worker = Worker()
    unhandle(existing)
    original_names = names().copy()
    handle(worker)
    assert names() == original_names


async def test_notifications_bind_real_class_functions_and_leave_external_callbacks():
    calls = []

    # The argument's spelling does not make this independent function a method.
    async def external(self):
        calls.append(("external", self.event_name))

    class Base:
        async def error(self, event, exc):
            assert isinstance(exc, ValueError)
            calls.append(("error", self.token))

        async def accepted(self, event):
            calls.append(("accepted", self.token))

        async def upstream(self, event):
            calls.append(("upstream", self.token))

    @subscribe("job.ready", priority=10)
    async def prepare(event):
        if event.context == "accepted":
            event.accept()
        elif event.context == "upstream":
            raise ValueError("upstream")

    @subscriber(init=True)
    class Worker(Base):
        def __init__(self):
            self.token = "initialized"

        @handles("job.ready", priority=1, on_error=Base.error,
                 on_has_error=Base.upstream, on_accepted=Base.accepted,
                 on_cancelled=external)
        async def receive(self, event):
            if event.context == "cancelled":
                raise asyncio.CancelledError
            raise ValueError("own")

    worker = Worker()
    for context in ("error", "accepted", "upstream", "cancelled"):
        await post_and_wait(event_name="job.ready", context=context)
    assert calls == [
        ("error", "initialized"), ("accepted", "initialized"),
        ("upstream", "initialized"), ("external", "job.ready"),
    ]
    unhandle(worker)


async def test_bound_cancellation_callback_and_execution_options():
    calls = []

    @subscriber(init=True)
    class Worker:
        async def cancelled(self, event):
            calls.append("cancelled")

        @handles("job.ready", time_out=0.5, stop_when_error=False,
                 on_cancelled=cancelled, group="workers")
        async def foreground(self, event):
            raise asyncio.CancelledError

        @handles("job.background", time_out=0, background=True)
        async def background(self, event):
            calls.append("background")

    worker = Worker()
    name, = names()
    meta = get_handler_meta(name)
    assert meta["time_out"] == 0.5
    assert meta["stop_when_error"] is False
    assert meta["group"] == "workers"
    background_name, = names("job.background")
    background_meta = get_handler_meta(background_name)
    assert background_meta["background"] is True
    assert background_meta["time_out"] is None
    assert await post_and_wait(event_name="job.ready") is None
    assert calls == ["cancelled"]
    unhandle(worker)


@pytest.mark.parametrize("removal", ["method", "object", "name", "group", "replace", "clear", "close"])
async def test_every_removal_path_releases_object_and_preserves_replacements(removal):
    @subscriber(init=True)
    class Worker:
        @handles("job.ready", group="workers")
        async def receive(self, event):
            pass

    worker = Worker()
    reference = weakref.ref(worker)
    name, = names()
    if removal == "method":
        unhandle(worker.receive)
    elif removal == "object":
        unhandle(worker)
    elif removal == "name":
        unsubscribe(name)
    elif removal == "group":
        unsubscribe(group="workers")
    elif removal == "replace":
        async def replacement(event):
            pass

        subscribe("job.ready", name=name)(replacement)
        unhandle(worker)
        assert names() == [name]
    elif removal == "clear":
        get_handler_registry().clear()
    else:
        await close_core()
    with pytest.raises(EventHandlerNotRegisteredError):
        unhandle(worker.receive, missing_ok=False)
    del worker
    gc.collect()
    assert reference() is None


@pytest.mark.parametrize("cached_bound_method", [False, True])
def test_failed_name_collision_preserves_existing_registration(monkeypatch, cached_bound_method):
    from apixis.core.event.handler_registry import registry as registry_module

    class FixedUUID:
        hex = "fixed"

    monkeypatch.setattr(registry_module, "uuid4", FixedUUID)

    @subscribe("job.ready", name="fixed.receive")
    async def existing(event):
        pass

    @subscriber(init=True)
    class Worker:
        def __init__(self):
            if cached_bound_method:
                self.receive = self.receive
                subscribe("job.ready", name="fixed.receive")(self.receive)

        @handles("job.ready")
        async def receive(self, event):
            pass

    with pytest.raises(EventHandlerAlreadyRegisteredError):
        Worker()
    assert names() == ["fixed.receive"]


async def test_unhandle_only_uses_current_core_and_manual_subscriptions_survive():
    @subscriber(init=True)
    class Worker:
        @handles("job.ready")
        async def receive(self, event):
            pass

    old = Worker()
    await close_core()
    create_core()
    await start_core()
    current = Worker()
    current_name, = names()
    subscribe("job.ready", name="manual")(current.receive)
    unhandle(old)
    unhandle(old.receive)
    assert names() == [current_name, "manual"]
    unhandle(current)
    assert names() == ["manual"]


async def test_captured_handlers_still_run_after_object_unregistration():
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = []

    @subscribe("job.ready", priority=10)
    async def gate(event):
        entered.set()
        await release.wait()

    @subscriber(init=True)
    class Worker:
        @handles("job.ready", priority=1)
        async def receive(self, event):
            calls.append("captured")

    worker = Worker()
    task = asyncio.create_task(post_and_wait(event_name="job.ready"))
    await asyncio.wait_for(entered.wait(), 1)
    unhandle(worker)
    release.set()
    await asyncio.wait_for(task, 1)
    assert calls == ["captured"]
    await post_and_wait(event_name="job.ready")
    assert calls == ["captured"]
