from contextlib import contextmanager
from collections.abc import Generator

from apixis.core.graph.context.graph_context import GraphContext
from apixis.core.graph.context.stream_writer import _NOOP_STREAM_WRITER, StreamWriter
from apixis.core.graph.utils.namespace import get_graph_namespace
from apixis.core.utils.context import ThreadContextVar


_current_graph_context = ThreadContextVar[GraphContext | None](
    "apix_graph_context",
    default=None,
)


@contextmanager
def apix_graph_context(context: GraphContext) -> Generator[None, None, None]:
    """Bind a context for an invocation and its events in the current thread."""
    token = _current_graph_context.set(context)
    try:
        yield
    finally:
        _current_graph_context.reset(token)


def get_current_run_id() -> str:
    """Return the run_id bound to the current thread's graph invocation.

    Raises:
        RuntimeError: If this thread has no graph invocation context or run_id.
    """
    context = _current_graph_context.get()
    if context is None:
        raise RuntimeError(
            "get_current_run_id() is only available while a graph is invoked."
        )

    run_id = context.run_id
    if run_id is None:
        raise RuntimeError(
            "get_current_run_id() is only available while a graph is invoked."
        )
    return run_id


def get_current_namespace() -> str:
    """Return the namespace bound to the current thread's graph invocation.

    Raises:
        RuntimeError: If this thread has no graph invocation context.
    """
    context = _current_graph_context.get()
    if context is None:
        raise RuntimeError(
            "get_current_namespace() is only available while a graph is invoked."
        )

    return get_graph_namespace(context.graph_id)


def get_stream_writer() -> StreamWriter:
    """Return the writer bound to the current thread's graph node execution.

    Cached handles also discard new chunks once the invocation terminates.
    Chunks queued before termination remain available to the stream consumer.
    Use framework writers on their owning thread; a context copied to another
    thread does not expose this invocation's writer through this accessor.

    Raises:
        RuntimeError: If this thread has no graph node execution context.
    """
    context = _current_graph_context.get()
    if context is None:
        raise RuntimeError(
            "get_stream_writer() is only available while a graph is invoked."
        )

    writer = context.stream_writer
    if writer is None:
        raise RuntimeError(
            "get_stream_writer() is only available while a graph node is executed."
        )

    if not context.is_active:
        writer = _NOOP_STREAM_WRITER
    return writer


def get_graph_context() -> GraphContext:
    """Return the context bound to the current thread's graph invocation.

    **Not recommended since a context should be read-only.**

    Raises:
        RuntimeError: If this thread has no graph invocation context.
    """
    context = _current_graph_context.get()
    if context is None:
        raise RuntimeError(
            "get_graph_context() is only available while a graph is invoked."
        )
    return context
