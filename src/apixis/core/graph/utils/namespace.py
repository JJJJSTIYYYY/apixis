"""Namespace ownership and dispatch names for compiled graphs."""

from __future__ import annotations

from typing import TYPE_CHECKING

from apixis.core.graph.base import GRAPH_DISPATCH, GRAPH_INTERRUPTED, _thread_context

if TYPE_CHECKING:
    from apixis.core.graph.node_graph import NodeGraph


def validate_namespace(namespace: str) -> None:
    """Validate a graph registration name without changing ownership."""
    if any(character in namespace for character in "*?[]"):
        raise ValueError(
            f"Graph namespace `{namespace}` must not contain glob characters (*?[])."
        )


def get_graph_namespace(graph_id: str) -> str:
    """Resolve a live graph ID from the current thread's namespace registry."""
    for namespace, graph in _thread_context.namespace_graphs.items():
        if graph.graph_id == graph_id:
            return namespace
    raise RuntimeError("The context's graph is no longer registered.")


def get_namespace_owner(namespace: str) -> NodeGraph | None:
    """Return this thread's graph registered under the namespace, if any."""
    return _thread_context.namespace_graphs.get(namespace)


def acquire_namespace(graph: NodeGraph) -> NodeGraph:
    """Register a graph without changing any graph's lifecycle.

    A different owner must be retired by the caller before acquisition. The
    registry checks ownership again so cleanup cannot overwrite a replacement.
    """
    validate_namespace(graph.namespace)
    namespace_graphs = _thread_context.namespace_graphs
    owner = namespace_graphs.get(graph.namespace)
    if owner is not None and owner is not graph:
        raise ValueError(f"Graph namespace `{graph.namespace}` is already in use.")
    namespace_graphs[graph.namespace] = graph
    return graph


def release_namespace(graph: NodeGraph) -> None:
    """Remove only this graph's registration without decomposing the graph.

    Repeated cleanup and cleanup of a replaced graph leave other owners intact.
    The graph itself owns context termination and handler unregistration.
    """
    namespace = graph.namespace
    namespace_graphs = _thread_context.namespace_graphs
    if namespace_graphs.get(namespace) is graph:
        namespace_graphs.pop(namespace)


def _explicit_namespace(namespace_or_graph: str | NodeGraph) -> str:
    """Resolve an explicit graph or namespace; no implicit global default."""
    if namespace_or_graph is None:
        raise TypeError("Pass a graph or an explicit namespace.")
    namespace = (
        namespace_or_graph if isinstance(namespace_or_graph, str)
        else namespace_or_graph.namespace
    )
    if not namespace:
        raise ValueError("Graph namespace must not be empty.")
    return namespace


def get_graph_dispatch_name(
    namespace_or_graph: str | NodeGraph,
    missing_ok: bool = True,
) -> str:
    """Return the event and handler name for graph dispatch.

    Use the returned name with ``subscribe`` and as the graph handler boundary
    in ``between_handlers``. No node name is needed.

    Args:
        namespace_or_graph: Required graph instance or non-empty namespace.
            Pass "<global>" explicitly to select the global namespace. ``*`` produces a subscription pattern matching
            every graph, including the global graph. A wildcard pattern
            cannot identify a single handler for ``between_handlers``.
        missing_ok: If ``False``, require a concrete namespace to be owned by
            a compiled graph in this thread. The wildcard namespace ``*`` is
            always accepted.
    """
    namespace = _explicit_namespace(namespace_or_graph)

    if not missing_ok and namespace != "*" and namespace not in _thread_context.namespace_graphs:
        raise KeyError(f"Namespace `{namespace}` not found in current namespace set.")

    return f"{GRAPH_DISPATCH}_{namespace}"


def get_graph_interrupted_name(
    namespace_or_graph: str | NodeGraph,
    missing_ok: bool = True,
) -> str:
    """Return the interruption event name and default user hook name.

    Use the returned name with ``subscribe`` and to look up or unregister the
    default handler registered by ``NodeGraph.add_interrupted_hook``. It can
    also be used as that handler's boundary in ``between_handlers``. A custom
    hook name must be used directly for handler lookup and boundaries.

    Args:
        namespace_or_graph: Required graph instance or non-empty namespace.
            Pass "<global>" explicitly to select the global namespace. ``*`` produces a subscription pattern matching
            every graph, including the global graph. A wildcard pattern
            cannot identify a single handler for ``between_handlers``.
        missing_ok: If ``False``, require a concrete namespace to be owned by
            a compiled graph in this thread. The wildcard namespace ``*`` is
            always accepted.
    """
    namespace = _explicit_namespace(namespace_or_graph)

    if not missing_ok and namespace != "*" and namespace not in _thread_context.namespace_graphs:
        raise KeyError(f"Namespace `{namespace}` not found in current namespace set.")

    return f"{GRAPH_INTERRUPTED}_{namespace}"
