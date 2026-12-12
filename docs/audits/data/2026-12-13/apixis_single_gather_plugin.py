import asyncio

from apixis.core.graph.node import BaseNode


def pytest_configure(config):
    original = BaseNode._gather_tasks_in_order

    async def gather(tasks):
        if len(tasks) != 1:
            return await original(tasks)
        caller = asyncio.current_task()
        cancellations = caller.cancelling()
        try:
            result = await tasks[0]
            if caller.cancelling() > cancellations:
                raise asyncio.CancelledError
            return [result]
        except BaseException:
            if not tasks[0].done():
                tasks[0].cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

    BaseNode._gather_tasks_in_order = staticmethod(gather)
