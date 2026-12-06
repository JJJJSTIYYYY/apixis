"""Stateless, event-driven graph runtime."""

import asyncio
import copy
from uuid import uuid4
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import suppress
from functools import wraps
from typing import Any

from apixis.core.config.core_config import GRAPH_MAX_SNAPSHOTS
from apixis.core.event import (
    ApixEvent,
    CoreClosedError,
    CoreState,
    EventType,
    get_core,
    post_event,
    subscribe,
    unsubscribe,
)
from apixis.core.event.base import suspend_process
from apixis.core.utils.exception import (
    GraphNodeError,
    InvalidContextError,
)
from apixis.core.utils.validation import validate_int, validate_number
from apixis.core.graph.base import (
    _END,
    Command,
)
from apixis.core.graph.utils.namespace import (
    get_graph_interrupted_name,
    release_namespace,
    acquire_namespace,
    get_graph_dispatch_name,
    get_namespace_owner,
)
from apixis.core.graph.utils.state import (
    copy_state,
    parse_state_schema,
    apply_state_update,
)
from apixis.core.graph.utils.validate import validate_graph_definition
from apixis.core.graph.context.graph_context import GraphContext, GraphContextSnapshot
from apixis.core.graph.context.manager import apix_graph_context
from apixis.core.graph.interrupter.block import Block
from apixis.core.graph.interrupter.graph_interrupter import (
    register_interrupted_hook,
)
from apixis.core.graph.node import BaseNode, _NodeBinding
from apixis.core.graph.context.stream_writer import (
    StreamChannel,
    StreamWriter,
    noop_stream_writer,
)


class NodeGraph:
    """Compiled nodes and policies owning their contexts and registrations.

    Namespace registration, handler registration, and invocation management
    are coordinated here. Contexts and snapshots retain only this graph's ID.
    """

    def __init__(
        self,
        nodes: dict[str, BaseNode | _NodeBinding],
        entry_point: str | list[str] | None,
        *,
        max_steps: int = 1024,
        max_snapshots: int | None = None,
        state_schema: type | None = None,
        using_namespace: str | None = None,
        no_snapshot: bool = False,
        exist_ok: bool = False,
    ):
        """Create a compiled graph and register its node dispatch handler.

        Args:
            nodes: Nodes keyed by their graph names.
            entry_point: First node or concurrent batch; None or [] finishes immediately.
            max_steps: Maximum number of node-dispatch batches in one run.
                Completing without a next target consumes no additional
                step and remains allowed when the last batch uses the budget.
            max_snapshots: Positive checkpoint count limit. None uses
                ``APIXIS.GRAPH.max_snapshots`` (default 16).
            state_schema: Annotated schema compiled once for this graph.
                Fields marked with ``Annotated[..., AutoMerge()]`` are
                combined through their current value's ``__add__`` method.
                It does not convert input state or validate field value types.
            using_namespace: Namespace used by the graph's event listeners.
                ``None`` and an empty string generate a process-local unique
                namespace. Pass ``GLOBALNS`` to explicitly select the global
                namespace.
                Glob characters (``*``, ``?``, ``[``, ``]``) are forbidden.
            no_snapshot: If ``True``, disable snapshotting for the graph.
            exist_ok: If ``True``, force decomposition of the previous owner
                and claim its namespace before registering the new handlers.
                A later registration failure releases the new graph's resources
                without restoring the retired graph.
        """
        # Keep finalization safe if initialization fails before acquisition.
        self._decomposed = True
        validate_graph_definition(nodes)
        self._nodes = {name: _NodeBinding.capture(node, name) for name, node in nodes.items()}
        self._max_steps = validate_int(max_steps, "max_steps", minimum=0)
        self._max_snapshots = validate_int(
            GRAPH_MAX_SNAPSHOTS if max_snapshots is None else max_snapshots,
            "max_snapshots", minimum=1,
        )
        self._entry_point = self._normalise_target(entry_point)
        self._no_snapshot = no_snapshot
        self._auto_merge_keys, self._keep_ref_keys = parse_state_schema(state_schema)
        self._graph_id = uuid4().hex
        self._contexts: set[GraphContext] = set()  # Invocations that have not exited.
        self._namespace = using_namespace or uuid4().hex
        self._core = get_core()

        # Graph lifecycle stays here; the namespace registry only tracks owners.
        # Only an acquired namespace needs cleanup if registration fails.
        previous_graph = get_namespace_owner(self.namespace)
        if previous_graph is not None and exist_ok:
            previous_graph.decompose(force=True)
        acquire_namespace(self)
        try:
            self._register_dispatch_handler()
            self._core.add_close_task_done_callback(self._on_core_closed)
        except BaseException:
            unsubscribe(group=self.handler_group)
            release_namespace(self)
            raise
        self._decomposed = False

    def __del__(self):
        """Release the graph's namespace and unregister its event handlers."""
        with suppress(Exception):
            self.decompose(force=True)

    @property
    def graph_id(self) -> str:
        """Return this compiled graph's immutable context/checkpoint identity."""
        return self._graph_id

    @property
    def namespace(self) -> str:
        """Namespace used by the graph's event listeners."""
        return self._namespace

    @property
    def handler_group(self) -> str:
        """Handler group owned by this compiled graph's lifecycle.

        Include graph identity so namespace reuse cannot transfer registrations
        to another graph instance or collide with the default global group.
        """
        return f"graph:{self.namespace}:{self.graph_id}"

    @property
    def dispatch_name(self) -> str:
        """Shared event and handler name for subscriptions and relative ordering."""
        return get_graph_dispatch_name(self.namespace)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.decompose(force=True)
        return False

    def _register_dispatch_handler(self) -> None:
        """Subscribe the graph's single namespace-scoped dispatch handler."""
        async def dispatch_node(event: ApixEvent) -> None:
            """Dispatch an active context to its currently targeted node."""
            context: GraphContext = event.context
            if not self._is_active_context(context):
                return

            target_node_name = context.target_node_name
            if target_node_name == _END:
                self._finish(context)
            else:
                await self._execute_node(target_node_name, context)

        async def on_dispatch_failure(event: ApixEvent, error: Exception) -> None:
            """Complete an invocation after this handler's own dispatch failure."""
            self._fail(event.context, error)

        async def on_dispatch_error(event: ApixEvent) -> None:
            """Fail the invocation when a preceding event handler failed."""
            context: GraphContext = event.context
            if self._is_active_context(context):
                self._fail(
                    context,
                    GraphNodeError(
                        "Graph dispatch failed in a preceding event handler",
                        errors=list(event.error_stack),
                    ),
                )

        async def on_dispatch_accepted(event: ApixEvent) -> None:
            """Abort an invocation whose dispatch was accepted upstream."""
            context: GraphContext = event.context
            if self._is_active_context(context):
                context.abort()

        async def on_dispatch_cancelled(event: ApixEvent) -> None:
            """Propagate dispatch cancellation to the waiting graph invocation."""
            context: GraphContext = event.context
            if self._is_active_context(context):
                context._cancel()

        dispatch_name = self.dispatch_name
        subscribe(
            dispatch_name,
            name=dispatch_name,
            exist_ok=False,
            group=self.handler_group,
            on_accepted=on_dispatch_accepted,
            on_has_error=on_dispatch_error,
            on_error=on_dispatch_failure,
            on_cancelled=on_dispatch_cancelled,
        )(dispatch_node)

    def _is_active_block(self, block: Block) -> bool:
        """Return whether the block belongs to an active attempt of this graph."""
        return block.graph_id == self.graph_id and any(
            context.run_id == block.run_id and self._is_active_context(context)
            for context in self._contexts
        )

    def _on_core_closed(self, _task: asyncio.Task[None]) -> None:
        """End remaining invocations when their owner's close Task completes."""
        if self._decomposed:
            return
        for context in tuple(self._contexts):
            if self._is_active_context(context):
                context._cancel()

    def set_max_steps(self, steps: int):
        self._ensure_not_decomposed()
        self._max_steps = validate_int(steps, "max_steps", minimum=0)
        return self

    def _ensure_not_decomposed(self) -> None:
        """Reject business operations on an invalidated graph."""
        if self._decomposed:
            raise RuntimeError("NodeGraph has been decomposed.")
        if self._core.state in (CoreState.CLOSING, CoreState.CLOSED):
            raise CoreClosedError("This graph belongs to a closed event core.")

    def decompose(self, *, force: bool = True) -> None:
        """Retire this graph and release its contexts, listeners, and namespace.

        With force=True, running contexts are aborted first. Their
        callers receive the last checkpoint; late node results cannot commit.
        With force=False, running contexts reject decomposition without any
        mutation. Pending contexts remain unchanged and cannot start after
        decomposition. Caller-held contexts remain inspectable.
        """
        if self._decomposed:
            return
        contexts = tuple(self._contexts)
        if not force and any(context.is_active for context in contexts):
            raise RuntimeError(
                "Cannot decompose a NodeGraph while contexts are running."
            )
        self._decomposed = True
        self._core.remove_close_task_done_callback(self._on_core_closed)
        for context in contexts:
            if context.is_active:
                context.abort()
        # Closing the previous core already removed its groups before replacement.
        if get_core() is self._core:
            unsubscribe(group=self.handler_group)
        release_namespace(self)

    def _is_active_context(self, context: object) -> bool:
        """Return whether this graph may dispatch the registered context."""
        return (
            not self._decomposed
            and isinstance(context, GraphContext)
            and context.graph_id == self.graph_id
            and context in self._contexts
            and context.is_active
        )

    def create_context(self, state: dict) -> GraphContext:
        """Copy a state dictionary into an independent pending attempt.

        Ordinary values are deep-copied; fields marked KeepRef in state_schema
        retain their references. Non-dictionary state raises TypeError. Field
        values are not validated or coerced.
        """
        self._ensure_not_decomposed()
        prepared = copy_state(state, self._keep_ref_keys)
        context = GraphContext(self.graph_id, self._max_snapshots)
        context.state = prepared
        context._set_target_node(self._entry_point)
        return context

    def restore_context(
        self,
        snapshot: GraphContextSnapshot,
    ) -> GraphContext:
        """Restore one explicit checkpoint into an independent pending attempt.

        Args:
            snapshot: One checkpoint owned by this compiled graph. Select it
                explicitly with context.get_snapshot(index) when restoring from
                history. Contexts and checkpoint lists are not accepted.

        Returns:
            A pending context with the saved state, target and step count. Its
            history starts with this one checkpoint. State and saved history
            are separate deep copies, including KeepRef fields.

        Raises:
            TypeError: If snapshot is not a checkpoint dictionary or has invalid
                field types, including non-dictionary state.
            ValueError: If required fields are missing, the checkpoint belongs
                to another graph, or its step count is negative.
            RuntimeError: If this graph has been decomposed.
            CoreClosedError: If this graph's core is closing or closed.
        """
        self._ensure_not_decomposed()
        self._validate_snapshot(snapshot)
        checkpoint = copy.deepcopy(snapshot)
        context = GraphContext(self.graph_id, self._max_snapshots)
        context.state = copy.deepcopy(checkpoint["state"])
        context._set_target_node(checkpoint["target_node_name"])
        context.steps = checkpoint["steps"]
        context.context_snapshot = [checkpoint]
        return context

    def _validate_snapshot(self, snapshot: GraphContextSnapshot) -> None:
        """Validate stored data and ownership before creating a context."""
        if not isinstance(snapshot, dict):
            raise TypeError("GraphContext snapshot must be a dict.")
        required = {"timestamp", "state", "target_node_name", "steps", "graph_id"}
        missing = required.difference(snapshot)
        if missing:
            raise ValueError(
                "GraphContext snapshot is missing required fields: "
                + ", ".join(sorted(missing))
                + "."
            )
        if not isinstance(snapshot["graph_id"], str):
            raise TypeError("GraphContext snapshot graph_id must be a string.")
        if snapshot["graph_id"] != self.graph_id:
            raise ValueError("GraphContext snapshot belongs to a different graph.")
        if not isinstance(snapshot["state"], dict):
            raise TypeError("GraphContext snapshot state must be a dict.")
        target = snapshot["target_node_name"]
        if not (
            isinstance(target, str)
            or (isinstance(target, list) and all(isinstance(n, str) for n in target))
        ):
            raise TypeError(
                "GraphContext snapshot target_node_name must be a string or list of strings."
            )
        validate_int(snapshot["steps"], "GraphContext snapshot steps", minimum=0)
        validate_number(snapshot["timestamp"], "GraphContext snapshot timestamp")

    def _begin_invocation(
        self,
        state: dict | None,
        context: GraphContext | None,
        writer: StreamWriter,
    ) -> GraphContext:
        """Resolve one state source and accept it without suspending.

        Rejected contexts remain untouched. The invocation registers the bound
        context within its own cleanup scope.
        """
        self._ensure_not_decomposed()
        if context is None:
            context = self.create_context(state)
        else:
            if state is not None:
                raise TypeError("Pass either state or graph_context, not both.")
            if not isinstance(context, GraphContext):
                raise TypeError("graph_context must be a GraphContext or None.")
            if context.graph_id != self.graph_id:
                raise InvalidContextError("GraphContext belongs to a different graph.")
            if context.status != "pending":
                raise InvalidContextError(
                    "GraphContext must be pending before starting an invocation."
                )
            if not isinstance(context.state, dict):
                raise TypeError("Graph state must be a dict.")
        self._validate_target(context.target_node_name, context.steps)
        context._max_snapshots = self._max_snapshots
        del context.context_snapshot[:-self._max_snapshots]
        context._bind(
            run_id="graph-" + uuid4().hex,
            completion=asyncio.get_running_loop().create_future(),
            stream_writer=writer,
        )
        return context

    async def invoke(
        self, state: dict | None = None, graph_context: GraphContext | None = None
    ) -> dict:
        """Execute a state dictionary or one prepared context.

        Args:
            state: Initial dictionary copied using the graph's KeepRef policy.
            graph_context: Pending context from create_context or restore_context.
                Pass this or state, never both. The context is consumed once.

        Returns:
            An independent state dictionary. On abort, return the
            latest checkpoint, or committed live state if no checkpoint exists.

        Raises:
            TypeError: If state is not a dictionary, or both input sources
                are supplied. Field value types are not checked.
            InvalidContextError: If the context is foreign or already consumed.
        """
        return await self._invoke(state, graph_context, noop_stream_writer())

    async def stream(
        self, state: dict | None = None, graph_context: GraphContext | None = None
    ) -> AsyncIterator[Any]:
        """Yield node-written chunks from a dictionary state attempt.

        Inputs and rejection rules match invoke. State is admitted when iteration
        starts. Chunks are arbitrary node output, not state snapshots. Closing or
        cancelling the stream aborts the attempt; node errors propagate to the
        consumer. Pass a prepared graph_context to inspect committed state.
        """
        channel = StreamChannel()
        execution_task = asyncio.create_task(
            self._invoke(state, graph_context, channel.writer),
            name=f"graph-stream-{self.graph_id}",
        )
        execution_task.add_done_callback(lambda task: channel.close())
        try:
            async for chunk in channel:
                yield chunk
            await execution_task
        finally:
            if not execution_task.done():
                execution_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await execution_task
            channel.close()

    async def abort(self, graph_context: GraphContext) -> None:
        """Send an abort signal to a pending or running context owned by this graph.

        Args:
            graph_context: Context created or restored by this graph. Terminal
                contexts keep their outcome; repeated calls are harmless.

        Completion resolves with the latest checkpoint, or committed state if
        none exists. Queued stream chunks remain readable. An executing node
        may continue running, but its eventual update cannot commit. This method
        does not wait for that node or the invocation to exit. State changes
        synchronously without yielding to the event loop. Running invocations
        release their registration on exit, regardless of their outcome.
        A direct GraphContext.abort() sends the same signal without graph checks.

        Raises:
            TypeError: If graph_context is not a GraphContext.
            ValueError: If the context belongs to a different graph.
            RuntimeError: If this graph has been decomposed.
            CoreClosedError: If the graph's core is closing or closed.
        """
        self._ensure_not_decomposed()
        if not isinstance(graph_context, GraphContext):
            raise TypeError("NodeGraph.abort requires a GraphContext instance.")
        if graph_context.graph_id != self.graph_id:
            raise ValueError("GraphContext belongs to a different graph.")
        if graph_context.status in ("pending", "running"):
            graph_context.abort()

    async def _invoke(
        self,
        state: dict | None,
        context: GraphContext | None,
        writer: StreamWriter,
    ) -> dict:
        """Admit one attempt and own its registration until execution exits."""
        context = self._begin_invocation(state, context, writer)
        completion = context.completion
        if completion is None:
            raise RuntimeError("Completion in GraphContext could not be None.")
        with apix_graph_context(context):
            self._contexts.add(context)
            try:
                # Lend the caller's permit once for publication and completion.
                async with suspend_process():
                    if self._is_active_context(context):
                        await self._post_next(context.target_node_name, context)
                    result = await completion
                # Checkpoint history must stay isolated even when output contains
                # KeepRef fields. Normal completion follows the graph's copy policy.
                if context.status == "aborted" and context.context_snapshot:
                    return copy.deepcopy(result)
                return copy_state(result, self._keep_ref_keys)
            except asyncio.CancelledError:
                if context.status == "running":
                    context._cancel()
                raise
            except Exception as exc:
                self._fail(context, exc)
                if completion.done() and not completion.cancelled():
                    completion.exception()
                raise
            finally:
                self._contexts.discard(context)

    async def _execute_one_node(
        self,
        node_name: str,
        context: GraphContext,
    ) -> Command | list[Command]:
        """Execute one batch member with an isolated state copy."""
        if not self._is_active_context(context):
            return Command()
        registered_node = self._nodes[node_name]
        execution = registered_node.node.execute(copy_state(context.state, self._keep_ref_keys))
        timeout = registered_node.timeout
        if timeout is None:
            return await execution

        timeout_scope = asyncio.timeout(timeout)
        try:
            async with timeout_scope:
                return await execution
        except TimeoutError as exc:
            if not timeout_scope.expired():
                raise
            raise TimeoutError(
                f"Graph node `{node_name}` timed out after {timeout:g} seconds."
            ) from exc

    async def _execute_node(
        self,
        node_name: str | list[str],
        context: GraphContext,
    ) -> None:
        """Execute one node or one concurrently scheduled node batch."""
        if not self._is_active_context(context):
            return
        # Dispatch targets are validated before publication. Freeze a batch's
        # names while its tasks run so live context edits cannot reorder results.
        normalized_node_names = (
            [node_name] if isinstance(node_name, str) else list(node_name)
        )
        if not self._no_snapshot:
            context.take_a_snapshot()
        try:
            tasks = [
                asyncio.create_task(
                    self._execute_one_node(current_name, context),
                    name=f"graph-node-{current_name}-{context.run_id}",
                )
                for current_name in normalized_node_names
            ]
            results = await BaseNode._gather_tasks_in_order(tasks)

            # An aborted attempt may finish its old node after a caller has
            # already received the saved snapshot. Its result must never
            # mutate a recovered context or enqueue another event.
            if not self._is_active_context(context):
                return

            self._ensure_not_decomposed()
            command_groups = self._normalise_command_groups(results, normalized_node_names)
            next_node = self._apply_command_groups(
                command_groups,
                normalized_node_names,
                context,
            )

            context.steps += 1
            await self._post_next(next_node, context)
        except Exception as exc:
            self._fail(context, exc)

    def apply_command(
        self,
        command: Command,
        context: GraphContext,
    ) -> str | list[str] | None:
        """Apply one command to a context and return its goto unchanged.

        Args:
            command: One Command whose update is copied and applied using the
                graph's KeepRef, AutoMerge and Reset policies. Apply multiple
                commands with separate calls in the required order.
            context: Pending or running GraphContext belonging to this graph.
                Its state dictionary is updated immediately.

        Returns:
            command.goto, preserving None, strings, empty lists, duplicate names
            and list order. Target registration, deduplication, scheduling and
            context step/target advancement belong to the caller. This method
            does not take a checkpoint or apply cross-node conflict rules.

        Raises:
            InvalidContextError: If context is not owned by this graph or is
                neither pending nor running.
            TypeError: If command is not a Command, update is not a dict, goto
                has an invalid shape, or an AutoMerge value cannot add its update.
            CoreClosedError: If the graph's core is closing or closed.
            RuntimeError: If the graph has been decomposed.

        Field writes are applied in order and are not rolled back on failure.
        In particular, an invalid goto is rejected after the update is applied.
        Copying and custom addition exceptions propagate to the caller. Recovery
        requires a previously saved checkpoint.

        Example:
            graph.apply_command(Command(update={"count": 1}, goto="next"), context)
        """
        self._ensure_not_decomposed()
        if (
            not isinstance(context, GraphContext)
            or context.graph_id != self.graph_id
            or context.status not in ("pending", "running")
        ):
            raise InvalidContextError(
                "GraphContext must belong to this graph and be pending or running."
            )
        if not isinstance(command, Command):
            raise TypeError("command must be a Command.")
        if not isinstance(command.update, dict):
            raise TypeError("Command.update must be a dict.")
        state = context.state
        apply_state_update(
            state, copy_state(command.update, self._keep_ref_keys),
            auto_merge_keys=self._auto_merge_keys,
        )
        if not BaseNode._is_valid_goto(command.goto):
            raise TypeError("Command.goto must be a string or None, or a list of strings.")
        return command.goto

    def _apply_command_groups(
        self,
        command_groups: list[list[Command]],
        node_names: list[str],
        context: GraphContext,
    ) -> str | list[str]:
        """Commit validated result groups in source order and collect next targets.

        Result shapes have been checked before reaching this method. Command
        updates and goto values are checked as they are applied, preserving
        earlier writes if a later command fails.
        """
        state = context.state

        field_writers: dict[str, int] = {}
        next_targets: dict[str, None] = {}
        concurrent = False
        for node_index, (node_name, commands) in enumerate(zip(node_names, command_groups)):
            for current_command in commands:
                if not isinstance(current_command.update, dict):
                    raise TypeError("Command.update must be a dict.")
                update = copy_state(
                    current_command.update,
                    self._keep_ref_keys,
                )
                apply_state_update(
                    state, update,
                    auto_merge_keys=self._auto_merge_keys,
                    field_writers=field_writers,
                    node_index=node_index,
                    node_name=node_name,
                )

                goto = current_command.goto
                if not BaseNode._is_valid_goto(goto):
                    raise TypeError(
                        "Command.goto must be a string or None, or a list of strings."
                    )
                if isinstance(goto, list):
                    for name in goto:
                        if name != _END:
                            concurrent = True
                            next_targets[name] = None
                elif goto is not None and goto != _END:
                    next_targets[goto] = None

        if not next_targets:
            return _END
        if concurrent or len(next_targets) > 1:
            return list(next_targets)
        return next(iter(next_targets))

    @staticmethod
    def _normalise_command_groups(
        results: object,
        normalized_node_names: list[str],
    ) -> list[list[Command]]:
        """Validate one result per source node and normalise each command group."""
        if not isinstance(results, list) or len(results) != len(normalized_node_names):
            raise TypeError("A concurrent batch must return one result per node.")
        groups: list[list[Command]] = []
        for result in results:
            if isinstance(result, Command):
                groups.append([result])
            elif isinstance(result, list) and all(
                isinstance(item, Command) for item in result
            ):
                groups.append(result)
            else:
                raise TypeError("Node.execute must return a Command or list[Command].")
        return groups

    def _normalise_target(
        self,
        target: str | list[str] | None,
    ) -> str | list[str]:
        """Resolve termination and duplicates, preserving a batch's shape."""
        if not BaseNode._is_valid_goto(target):
            raise TypeError("Graph target must be a string, None, or list of strings.")
        if target is None:
            return _END
        if isinstance(target, list):
            target = list(dict.fromkeys(name for name in target if name != _END))
            if not target:
                return _END
        if target == _END:
            return target
        for name in [target] if isinstance(target, str) else target:
            if name not in self._nodes:
                raise ValueError(f"Unknown graph node `{name}`.")
        return target

    def _validate_target(
        self, target: str | list[str] | None, steps: int
    ) -> str | list[str]:
        """Check a runtime target against its invocation's execution budget."""
        validate_int(steps, "Graph steps", minimum=0)
        target = self._normalise_target(target)
        # Completion does not execute nodes or consume a step.
        if target != _END and steps >= self._max_steps:
            raise RecursionError(
                f"Graph exceeded its maximum of {self._max_steps} steps."
            )
        return target

    async def _post_next(
        self,
        node_name: str | list[str],
        context: GraphContext,
    ) -> None:
        """Target one node or concurrent batch and post one dispatch."""
        if not self._is_active_context(context):
            return
        target = self._validate_target(
            node_name, context.steps
        )
        context._set_target_node(target)
        try:
            if get_core() is not self._core:
                raise CoreClosedError("This graph belongs to a closed event core.")
            await post_event(
                event_type=EventType.WORKFLOW,
                event_name=self.dispatch_name,
                context=context,
            )
        except CoreClosedError:
            if context.is_active:
                context._cancel()
            raise

    def _finish(self, context: GraphContext) -> None:
        """Resolve an invocation with the state carried by its terminal event."""
        if self._is_active_context(context):
            context._finish()

    def _fail(self, context: GraphContext, error: Exception) -> None:
        """Resolve an invocation with the exception raised by a graph node."""
        if self._is_active_context(context):
            context._fail(error)

    def add_interrupted_hook(
        self,
        afunc: Callable[[Block], Awaitable[None]],
        name: str | None = None,
    ) -> Callable[[Block], Awaitable[None]]:
        """Register a graph-owned interruption callback.

        The graph's namespace is selected automatically. The callback is
        unregistered by :meth:`decompose`, preventing a replacement graph from
        accidentally dispatching blocks to a stale callback.

        Args:
            afunc: Asynchronous callback accepting one :class:`Block`.
            name: Optional handler name for registration and diagnostics.
                Defaults to the name generated by :func:`get_graph_interrupted_name`.
        """
        self._ensure_not_decomposed()

        @wraps(afunc)
        async def dispatch_owned_block(block: Block) -> None:
            """Namespace reuse cannot transfer another graph's interruption."""
            if self._is_active_block(block):
                await afunc(block)

        event_name = get_graph_interrupted_name(self)
        register_interrupted_hook(
            dispatch_owned_block,
            event_name,
            name=name or event_name,
            exist_ok=False,
            group=self.handler_group,
        )
        return afunc
