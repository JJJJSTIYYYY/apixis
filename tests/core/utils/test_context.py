"""Thread ownership and task-context propagation for runtime bindings."""

from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar, copy_context

from apixis.core.utils.context import ThreadContextVar


def test_copied_context_in_same_thread_preserves_independent_bindings():
    binding = ThreadContextVar[str | None]("runtime", default=None)
    token = binding.set("parent")
    copied = copy_context()
    try:
        assert copied.run(binding.get) == "parent"
        copied.run(binding.set, "copied")
        assert copied.run(binding.get) == "copied"
        assert binding.get() == "parent"
    finally:
        binding.reset(token)
    assert binding.get() is None


def test_foreign_thread_uses_its_own_key_without_losing_business_context():
    binding = ThreadContextVar[str | None]("runtime", default=None)
    business = ContextVar("business", default=None)
    runtime_token = binding.set("parent-runtime")
    business_token = business.set("request")

    def worker():
        assert binding.get() is None
        assert business.get() == "request"
        token = binding.set("worker-runtime")
        try:
            copied = copy_context()
            assert copied.run(binding.get) == "worker-runtime"
            return copied
        finally:
            binding.reset(token)
            assert binding.get() is None

    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            copied = pool.submit(copy_context().run, worker).result(timeout=3)
            # A second copied context on the same worker still starts unbound.
            pool.submit(copy_context().run, worker).result(timeout=3)
        assert binding.get() == "parent-runtime"
        # Returning a copied context to the owner thread reveals its own key.
        assert copied.run(binding.get) == "parent-runtime"
    finally:
        binding.reset(runtime_token)
        business.reset(business_token)
