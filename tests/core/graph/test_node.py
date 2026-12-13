"""Unit tests for graph node result normalisation."""

import asyncio
import math

import pytest

from apixis.core.utils.exception import InvalidNodeReturnsError
from apixis.core.graph import Command, Node, ParallelNode


@pytest.mark.parametrize(
    ("timeout", "expected"),
    [(None, None), (0, None), (-1, None), (1, 1.0), (1.5, 1.5)],
)
def test_base_node_owns_normalised_timeout(timeout, expected):
    """Every node stores its validated execution timeout itself."""
    node = Node(lambda state: {})

    node.timeout = timeout

    assert node.timeout == expected


@pytest.mark.parametrize("timeout", [True, "1", object()])
def test_base_node_rejects_non_numeric_timeout(timeout):
    node = Node(lambda state: {})

    with pytest.raises(TypeError, match="timeout must be a number"):
        node.timeout = timeout


@pytest.mark.parametrize("timeout", [math.inf, -math.inf, math.nan])
def test_base_node_rejects_non_finite_timeout(timeout):
    node = Node(lambda state: {})

    with pytest.raises(ValueError, match="timeout must be finite"):
        node.timeout = timeout


def test_node_requires_a_function():
    """A node cannot be constructed without an executable function."""
    with pytest.raises(ValueError, match="requires a callable function"):
        Node(None)


def test_node_requires_a_usable_name():
    """An unnamed callable must be given an explicit node name."""
    def unnamed(state):
        return state

    unnamed.__name__ = ""

    with pytest.raises(ValueError, match="requires a name"):
        Node(unnamed)


@pytest.mark.asyncio
async def test_sync_node_mapping_becomes_state_update():
    """A regular mapping is normalised to Command.update."""
    node = Node(lambda state: {"number": state["number"] + 1}, "increment")

    assert await node.execute({"number": 1}) == Command(update={"number": 2})


@pytest.mark.asyncio
async def test_async_node_is_awaited_and_normalised():
    """Async node callables share the same result contract as sync callables."""
    async def increment(state):
        return {"number": state["number"] + 1}

    node = Node(increment)

    assert await node.execute({"number": 1}) == Command(update={"number": 2})


@pytest.mark.parametrize("parallel", [False, True])
async def test_sync_callable_returning_future_is_awaited(parallel):
    """Callable syntax does not decide whether its returned value is awaitable."""
    def increment(state):
        future = asyncio.get_running_loop().create_future()
        future.set_result({"number": state["number"] + 1})
        return future

    node = ParallelNode([increment]) if parallel else Node(increment)
    expected = Command(update={"number": 2})
    assert await node.execute({"number": 1}) == ([expected] if parallel else expected)


@pytest.mark.asyncio
async def test_regular_node_rejects_an_ordered_command_list():
    """Only specialised BaseNode implementations may return command lists."""
    commands = [
        Command(update={"value": 1}),
        Command(update={"value": 2}, goto="next"),
    ]
    node = Node(lambda state: commands, "multi_command")

    with pytest.raises(InvalidNodeReturnsError, match="not list\\[Command\\]"):
        await node.execute({})


def test_command_has_independent_update_defaults():
    """Commands do not share mutable update defaults."""
    first = Command()
    second = Command()

    first.update["value"] = 1

    assert first.update == {"value": 1}
    assert second.update == {}
    assert first.goto is None
    assert Command(goto=None).goto is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("result", "expected"),
    [
        (
            {"update": {"value": 2}},
            Command(update={"update": {"value": 2}}),
        ),
        (
            {"update": {"value": 2}, "goto": "next"},
            Command(
                update={
                    "update": {"value": 2},
                    "goto": "next",
                }
            ),
        ),
        ({"goto": None}, Command(update={"goto": None})),
    ],
)
async def test_command_looking_mappings_are_state_updates(result, expected):
    """Only Command instances receive command routing semantics."""
    node = Node(lambda state: result, "command_node")

    assert await node.execute({}) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("result", [None, 1, ["not", "a", "mapping"]])
async def test_node_rejects_non_mapping_results(result):
    """Every node result must be representable as a mapping command."""
    node = Node(lambda state: result, "invalid_node")

    with pytest.raises(InvalidNodeReturnsError, match="must return a dict or Command"):
        await node.execute({})


@pytest.mark.asyncio
async def test_node_rejects_non_mapping_command_update():
    """Command.update must itself be a mapping."""
    node = Node(
        lambda state: Command(update=[]),
        "invalid_update",
    )

    with pytest.raises(InvalidNodeReturnsError, match="Command.update must be a dict"):
        await node.execute({})


@pytest.mark.asyncio
async def test_node_rejects_non_string_command_goto():
    """Command.goto accepts only node names or None."""
    node = Node(lambda state: Command(goto=1), "invalid_goto")

    with pytest.raises(InvalidNodeReturnsError, match="Command.goto must be a string or None"):
        await node.execute({})


@pytest.mark.asyncio
async def test_node_accepts_ordered_goto_list():
    """Command.goto may select an ordered concurrent node batch."""
    node = Node(lambda state: Command(goto=["a", "b"]), "batch")

    assert await node.execute({}) == Command(goto=["a", "b"])


@pytest.mark.parametrize(
    ("funcs", "error", "message"),
    [
        (None, TypeError, "must be a list or tuple"),
        ([], ValueError, "at least one function"),
        ([lambda state: {}, None], ValueError, "branch must be callable"),
    ],
)
def test_parallel_node_validates_branch_collection(funcs, error, message):
    """A parallel node requires a concrete non-empty callable collection."""
    with pytest.raises(error, match=message):
        ParallelNode(funcs)


@pytest.mark.parametrize("name", ["", None, 1])
def test_parallel_node_requires_a_non_empty_string_name(name):
    """Parallel nodes use the same explicit graph naming contract."""
    with pytest.raises(ValueError, match="requires a name"):
        ParallelNode([lambda state: {}], name=name)


@pytest.mark.asyncio
async def test_parallel_node_executes_concurrently_and_joins_in_input_order():
    """Completion order does not affect the deterministic command order."""
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    received_states = []

    async def first(state):
        received_states.append(state)
        first_started.set()
        await release_first.wait()
        return {"order": ["first"]}

    async def second(state):
        received_states.append(state)
        await first_started.wait()
        release_first.set()
        return Command(
            update={"order": ["second"]},
            goto="joined",
        )

    node = ParallelNode([first, second], name="parallel_work")
    state = {"input": "shared"}

    result = await asyncio.wait_for(node.execute(state), timeout=1)

    assert result == [
        Command(update={"order": ["first"]}),
        Command(update={"order": ["second"]}, goto="joined"),
    ]
    assert received_states == [state, state]
    assert all(branch_state is state for branch_state in received_states)


@pytest.mark.asyncio
async def test_parallel_node_cancels_and_awaits_siblings_after_failure():
    """A failed branch cannot leave sibling tasks running in the background."""
    sibling_started = asyncio.Event()
    sibling_cancelled = asyncio.Event()

    async def fail_after_sibling_starts(state):
        await sibling_started.wait()
        raise RuntimeError("branch failed")

    async def wait_forever(state):
        sibling_started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            sibling_cancelled.set()
            raise

    node = ParallelNode(
        [fail_after_sibling_starts, wait_forever],
        name="failing_parallel_work",
    )

    with pytest.raises(RuntimeError, match="branch failed"):
        await asyncio.wait_for(node.execute({}), timeout=1)

    assert sibling_cancelled.is_set()


async def test_parallel_node_cancellation_waits_for_all_branches():
    """Cancelling execute completes cleanup before returning to the caller."""
    started = [asyncio.Event(), asyncio.Event()]
    stopped = []

    async def first(state):
        started[0].set()
        try:
            await asyncio.Future()
        finally:
            stopped.append("first")

    async def second(state):
        started[1].set()
        try:
            await asyncio.Future()
        finally:
            stopped.append("second")

    execution = asyncio.create_task(ParallelNode([first, second]).execute({}))
    await asyncio.wait_for(asyncio.gather(*(event.wait() for event in started)), 1)
    execution.cancel()
    with pytest.raises(asyncio.CancelledError):
        await execution
    assert set(stopped) == {"first", "second"}


@pytest.mark.parametrize("branch_count", [1, 2])
async def test_parallel_node_preserves_caller_cancellation_when_branches_suppress_it(branch_count):
    """A returned branch result cannot replace cancellation of execute()."""
    started = [asyncio.Event() for _ in range(branch_count)]
    cleaning = [asyncio.Event() for _ in range(branch_count)]
    release_cleanup = asyncio.Event()
    cleaned = []

    def branch(index):
        async def work(state):
            started[index].set()
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                cleaning[index].set()
                await release_cleanup.wait()
                cleaned.append(index)
                return {"discarded": True}
        return work

    execution = asyncio.create_task(
        ParallelNode([branch(index) for index in range(branch_count)]).execute({})
    )
    try:
        async with asyncio.timeout(1):
            await asyncio.gather(*(event.wait() for event in started))
            execution.cancel()
            await asyncio.gather(*(event.wait() for event in cleaning))
            assert not execution.done()
            release_cleanup.set()
            with pytest.raises(asyncio.CancelledError):
                await execution
            assert sorted(cleaned) == list(range(branch_count))
    finally:
        release_cleanup.set()
        execution.cancel()
        await asyncio.gather(execution, return_exceptions=True)


@pytest.mark.parametrize("branch_count", [1, 2])
async def test_parallel_node_allows_caller_to_continue_after_previously_handled_cancellation(branch_count):
    """An earlier caught cancellation must not invalidate a new execution."""
    async def execute_after_cancellation():
        asyncio.current_task().cancel()
        try:
            await asyncio.sleep(0)
        except asyncio.CancelledError:
            pass
        return await ParallelNode([lambda state: {"value": 1}] * branch_count).execute({})

    assert await asyncio.create_task(execute_after_cancellation()) == [
        Command(update={"value": 1}) for _ in range(branch_count)
    ]


@pytest.mark.parametrize("origin", ["failure", "cancellation"])
async def test_repeated_caller_cancellation_preserves_parallel_branch_cleanup(origin):
    started, cleaning, release = (asyncio.Event() for _ in range(3))
    cleanup_cancellations, cleaned = [], []

    async def first(state):
        await started.wait()
        if origin == "failure":
            raise ValueError("branch failed")
        await asyncio.Future()

    async def second(state):
        started.set()
        try:
            await asyncio.Future()
        finally:
            cleanup_cancellations.append(asyncio.current_task().cancelling())
            cleaning.set()
            await release.wait()
            cleanup_cancellations.append(asyncio.current_task().cancelling())
            cleaned.append(True)

    execution = asyncio.create_task(ParallelNode([first, second]).execute({}))
    try:
        async with asyncio.timeout(2):
            await started.wait()
        if origin == "cancellation":
            execution.cancel()
        async with asyncio.timeout(2):
            await cleaning.wait()
        for _ in range(3):
            execution.cancel()
            done, _ = await asyncio.wait({execution}, timeout=0.001)
            assert not done, "Caller returned before its branch cleanup finished."
        assert cleaned == []
        release.set()
        _, pending = await asyncio.wait({execution}, timeout=2)
        assert not pending, "Cleanup finished but cancellation did not complete."
        assert execution.cancelled()
        assert cleaned == [True]
        assert cleanup_cancellations == [1, 1]
    finally:
        release.set()
        if not execution.done():
            execution.cancel()
        await asyncio.gather(execution, return_exceptions=True)


@pytest.mark.asyncio
async def test_parallel_node_rejects_nested_command_lists():
    """Each parallel branch contributes exactly one command to the join."""
    node = ParallelNode(
        [lambda state: [Command(), Command()]],
        name="nested_commands",
    )

    with pytest.raises(
        InvalidNodeReturnsError,
        match=r"Parallel node branch functions.*not list\[Command\]",
    ):
        await node.execute({})
