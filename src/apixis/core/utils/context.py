"""Task-local bindings whose context keys belong to one thread."""

from contextvars import ContextVar, Token
from threading import local


class ThreadContextVar[T](local):
    """Keep a separate ContextVar in each thread.

    Tasks and copied contexts in the same thread retain normal ContextVar
    propagation and token reset semantics. Another thread uses its own key,
    so copying a Context there cannot expose the original thread's binding.
    No values are copied, and setting a binding does not create runtime work.
    """

    def __init__(self, name: str, *, default: T) -> None:
        self._variable: ContextVar[T] = ContextVar(name, default=default)

    def get(self) -> T:
        """Read the current task's binding for this thread."""
        return self._variable.get()

    def set(self, value: T) -> Token[T]:
        """Bind a value in the current context and return its reset token."""
        return self._variable.set(value)

    def reset(self, token: Token[T]) -> None:
        """Restore a token created in this thread and the current context."""
        self._variable.reset(token)
