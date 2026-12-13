from __future__ import annotations

import asyncio
import inspect
from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from types import EllipsisType
from typing import TypeVar

from apixis.core.utils.exception import InvalidNodeReturnsError
from apixis.core.graph.base import Command, NodeFunction
from apixis.core.utils.validation import validate_timeout


_TaskResult = TypeVar("_TaskResult")


class BaseNode(ABC):

    name: str
    _timeout: float | None = None

    def __init__(self, *args, **kwargs):
        pass  # pragma: no cover - abstract compatibility hook

    @property
    def timeout(self) -> float | None:
        """Maximum execution time in seconds, or ``None`` if unlimited."""
        return self._timeout

    @timeout.setter
    def timeout(self, value: float | None) -> None:
        """Validate and store this node's execution timeout."""
        self._timeout = validate_timeout(value, "Node timeout")

    @abstractmethod
    async def execute(
        self,
        state: dict,
    ) -> Command | list[Command]:
        """Process a node-local state dictionary snapshot.

        Return commands describing incremental updates and next targets. The
        graph owns copying and committing updates; mutations to ordinary state
        fields here do not update the invocation's live state.
        """
        pass  # pragma: no cover - implemented by concrete nodes

    @staticmethod
    def _normalise_single_result(result: object) -> Command:
        """Convert one node return value into a :class:`Command`."""
        if isinstance(result, Command):
            update = result.update
            goto = result.goto

            if not isinstance(update, Mapping):
                raise InvalidNodeReturnsError("Command.update must be a dict.")
            if not BaseNode._is_valid_goto(goto):
                raise InvalidNodeReturnsError(
                    "Command.goto must be a string or None, or a list of strings."
                )

            return Command(
                update=dict(update),
                goto=list(goto) if isinstance(goto, list) else goto,
            )

        if not isinstance(result, Mapping):
            raise InvalidNodeReturnsError(
                "Node functions must return a dict or Command, or "
                f"list[Command], got {type(result).__name__}."
            )

        return Command(update=dict(result))

    @staticmethod
    def _is_valid_goto(value: object) -> bool:
        """Return whether a command target satisfies the public contract."""
        return (
            value is None
            or isinstance(value, str)
            or (
                isinstance(value, list)
                and all(isinstance(item, str) for item in value)
            )
        )

    @staticmethod
    async def _gather_tasks_in_order(
        tasks: list[asyncio.Task[_TaskResult]],
    ) -> list[_TaskResult]:
        """Wait for concurrent tasks and preserve their declaration order.

        A single task is awaited directly; multiple tasks use ``asyncio.gather``
        to preserve input order independently of completion order. Cancellation
        of the caller still propagates if a single task suppresses it. If one
        task fails or the caller is cancelled, every unfinished sibling is
        cancelled and awaited before the original exception is propagated.
        Already-cancelling children keep their cleanup; further caller
        cancellation is deferred until every child has exited.
        """
        try:
            if len(tasks) == 1:
                caller = asyncio.current_task()
                cancellations = caller.cancelling()
                result = await tasks[0]
                if caller.cancelling() > cancellations:
                    raise asyncio.CancelledError
                return [result]
            return await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                if not task.done() and not task.cancelling():
                    task.cancel()
            cleanup = asyncio.gather(*tasks, return_exceptions=True)
            cancelled = None
            while not cleanup.done():
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError as exc:
                    cancelled = exc
            if cancelled is not None:
                raise cancelled
            raise


@dataclass(frozen=True, slots=True)
class _NodeBinding:
    """Immutable graph-local name and timeout for a shared execution object."""

    name: str
    node: BaseNode
    timeout: float | None

    @classmethod
    def capture(
        cls,
        node: BaseNode | _NodeBinding,
        name: str,
        timeout: float | None | EllipsisType = ...,
    ) -> _NodeBinding:
        if isinstance(node, cls):
            if timeout is Ellipsis:
                return node if name == node.name else cls(name, node.node, node.timeout)
            return cls(name, node.node, validate_timeout(timeout, "Node timeout"))
        configured_timeout = validate_timeout(
            node.timeout if timeout is Ellipsis else timeout, "Node timeout",
        )
        return cls(name, node, configured_timeout)


class Node(BaseNode):
    """A named graph node that normalises synchronous and asynchronous callables.

    A regular node contains exactly one node function.
    """

    name: str
    func: NodeFunction

    def __init__(
        self,
        func: NodeFunction,
        name: str | None = None,
        timeout: float | None = None,
    ) -> None:
        """Create a node.

        Args:
            func: Callable invoked with a copy of the current graph state.
            name: Unique node name. Defaults to ``func.__name__``.
            timeout: Execution timeout in seconds; None and non-positive values
                wait indefinitely. The graph applies the timeout when dispatching.

        Raises:
            ValueError: If no callable or usable name is supplied.
        """
        if not callable(func):
            raise ValueError("A graph node requires a callable function.")

        self.name = name or func.__name__
        if not self.name:
            raise ValueError("A graph node requires a name.")

        self.func = func
        self.timeout = timeout

    async def execute(
        self,
        state: dict,
    ) -> Command:
        """Execute the callable and return its normalised command result.

        Args:
            state: Dictionary snapshot supplied to the callable.

        Returns:
            Exactly one normalised command.
        """
        result = self.func(state)
        if inspect.isawaitable(result):
            result = await result
        if isinstance(result, list):
            raise InvalidNodeReturnsError(
                "Regular node functions must return a dict or Command, "
                "not list[Command]."
            )
        return self._normalise_single_result(result)


class ParallelNode(BaseNode):
    """Execute multiple node functions concurrently and join their commands.

    Every branch receives the same node-local state snapshot. Branch functions
    should therefore treat state as read-only and communicate changes through
    their returned mapping or :class:`Command`. Results are returned in branch
    declaration order so :class:`NodeGraph` can apply them deterministically,
    regardless of the order in which branches finish.
    """

    name: str
    func: tuple[NodeFunction, ...]

    def __init__(
        self,
        funcs: list[NodeFunction] | tuple[NodeFunction, ...],
        name: str = "parallel",
        timeout: float | None = None,
    ) -> None:
        """Create a concurrent collection of regular node functions.

        Args:
            funcs: Non-empty list or tuple of synchronous or asynchronous node
                functions. Each function must return one mapping or Command.
            name: Unique graph node name.

        Raises:
            TypeError: If ``funcs`` is not a list or tuple.
            ValueError: If the name is empty, no branch is supplied, or a
                branch is not callable.
        """
        if not isinstance(name, str) or not name:
            raise ValueError("A parallel graph node requires a name.")
        if not isinstance(funcs, (list, tuple)):
            raise TypeError("Parallel node functions must be a list or tuple.")
        if not funcs:
            raise ValueError(
                "A parallel graph node requires at least one function."
            )
        if any(not callable(func) for func in funcs):
            raise ValueError("Every parallel graph node branch must be callable.")

        self.name = name
        self.func = tuple(funcs)
        self.timeout = timeout

    async def _execute_branch(self, branch: NodeFunction, state: dict) -> Command:
        """Invoke one original branch and require exactly one command result."""
        result = branch(state)
        if inspect.isawaitable(result):
            result = await result
        if isinstance(result, list):
            raise InvalidNodeReturnsError(
                "Parallel node branch functions must return a dict or Command, "
                "not list[Command]."
            )
        return self._normalise_single_result(result)

    async def execute(
        self,
        state: dict,
    ) -> list[Command]:
        """Execute branches with one shared state dictionary snapshot.

        Results follow branch declaration order. Non-dictionary state raises
        TypeError before any branch starts.
        """
        if not isinstance(state, dict):
            raise TypeError("Graph state must be a dict.")

        tasks = [
            asyncio.create_task(
                self._execute_branch(branch, state),
                name=(
                    f"graph-node-{self.name}-branch-{index}-"
                    f"{getattr(branch, '__name__', 'anonymous')}"
                ),
            )
            for index, branch in enumerate(self.func)
        ]
        return await self._gather_tasks_in_order(tasks)
