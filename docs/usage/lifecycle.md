# 创建、暂停与关闭 core

同一线程内的事件订阅、等待器和图共用一个 core。每个线程显式创建和启动自己的 core，在退出时等待关闭；每个 core 的异步操作在所属线程的同一个 asyncio 事件循环中完成。

## 应用入口

```python
import asyncio
from apixis import close_core, create_core, post_and_wait, start_core, subscribe


async def main():
    create_core()

    @subscribe("job")
    async def handle(event):
        print(event.context)

    try:
        await start_core()
        await post_and_wait(event_name="job", context={"value": 1})
    finally:
        await close_core()


asyncio.run(main())
```

先 create，再导入使用订阅装饰器或构图的业务模块；也可以像上例一样，在应用入口中注册。注册订阅、编译图和查询状态都不会隐式启动消费。

## 生命周期函数

| 接口 | 用途与返回时点 |
| --- | --- |
| `create_core()` | 为当前线程同步创建；该线程已有未关闭实例时返回同一实例 |
| `await start_core()` | 启动或恢复队列消费，启动确认后返回，不等待业务处理 |
| `await stop_core()` | 暂停消费，消费者退出后返回，不取消或等待已经安排的业务任务 |
| `await close_core()` | 永久关闭准入，取消并清理框架拥有的工作，清理完成后返回 |
| `get_core()` | 同步读取已有实例，不创建、启动或恢复 |
| `get_event_runtime_status()` | 同步读取不可变状态快照，未创建时也可调用 |

未创建时，`start_core()` 和 `get_core()` 抛出 `RuntimeError`，`stop_core()` 和 `close_core()` 直接返回。重复 start 不创建多个消费者；并发 start、stop 或 close 共享各自操作。

这些接口和状态查询都只作用于当前线程。其他线程已创建 core，不代表当前线程已经创建；当前线程关闭或重建 core，也不会改变其他线程的 core。

`get_core().state` 和状态快照使用 `CoreState`：`CREATED`、`STARTING`、`STARTED`、`RUNNING`、`STOPPING`、`STOPPED`、`CLOSING`、`CLOSED`。`STARTED` 表示消费者任务已创建，`RUNNING` 表示启动调度已确认。应用通常等待 `start_core()` 完成后再进入业务主循环。

## 多线程入口

每个工作线程可以运行自己的事件循环和 core。同名事件和 handler 分别注册在各线程的 core 中，发布只到达当前线程的订阅者。

```python
import asyncio
from apixis import close_core, create_core, post_and_wait, start_core, subscribe


def worker(label):
    async def run():
        create_core()
        try:
            @subscribe("job", name="handle", exist_ok=False)
            async def handle(event):
                print(label, event.context)

            await start_core()
            await post_and_wait(event_name="job", context=label)
        finally:
            await close_core()

    asyncio.run(run())


async def main():
    await asyncio.gather(
        asyncio.to_thread(worker, "first"),
        asyncio.to_thread(worker, "second"),
    )


asyncio.run(main())
```

同线程中的所有 Task 共享当前 core，包括在创建或重建 core 之前创建的 Task。复制 `contextvars` 上下文或调用 `asyncio.to_thread()` 不会把调用线程的 core 传给目标线程。线程池复用线程时，该线程的 core 引用仍然保留；每次工作结束应等待关闭，下次工作显式创建即可替换已关闭实例。

订阅装饰器在执行时注册到当前线程；业务模块导入会被 Python 缓存，多个线程需要分别执行注册入口。core、等待器和已编译的图应在所属线程使用。图的 namespace 按线程登记，不同线程可以使用相同 namespace；`exist_ok=True` 只替换当前线程的旧图。

派发许可和当前图调用仍按 Task 隔离，但各线程使用独立的上下文绑定键。进入 `asyncio.to_thread()` 等复制上下文的工作线程后，本地发布不会借用原线程的派发许可，图上下文查询也不会返回原线程的图或流写入器。普通业务 `ContextVar` 仍按 Python 的规则传播。

## 暂停与恢复

```python
from apixis import post_event, start_core, stop_core

await stop_core()
await post_event(event_name="job", context={"value": 2})
await start_core()
```

暂停保留队列、订阅、等待器及其固定期限，允许继续注册和入队。队列满时发布等待空位，只有显式 start 恢复消费后才能继续推进。

已经安排的前台链和后台 handler 继续运行。业务链若等待后续队列事件，需要恢复消费才能完成；stop 不会替应用暂停这些链。事件出队时已确定监听与处理器，暂停期间变更订阅不会改变它已有的处理链。

## 关闭

`close_core()` 开始执行后即拒绝新发布和注册，等待满队列的发布者会收到 `CoreClosedError`。未派发的事件直接丢弃，不执行业务函数或补发 `on_cancelled`；运行中的任务沿取消路径执行清理。

剩余等待器会返回 `None`，无需事件出现，也不调用 predicate。这个完成过程可以与在途业务的 `on_cancelled` 交错：等待器返回不代表全部业务清理结束。应用入口的 `await close_core()` 返回后，才确认框架拥有的任务与通知已清理完成。等待期限和关闭结果的关系见[事件等待结果](./event/README.md#关闭时的等待结果)。

每个 `on_cancelled` 使用独立的 5 秒协作式超时，不使用订阅的 `time_out`。业务协程需要响应取消并返回；无限吞掉取消或持续阻塞的回调会延迟关闭。取消通知异常只写日志，不触发 `on_error`，也不追加业务错误。详见[处理器取消清理](./event/handlers.md#取消清理)。

通常由应用入口负责关闭 core。在框架直接执行的取消回调中再次 `await close_core()` 会立即返回，避免等待自身；这次返回不代表整个关闭结束。不要在该回调中用新 Task 包装关闭调用再等待子任务，它会与正在汇合父回调的关闭流程互相等待，直至取消或清理超时解除等待。

关闭完成后，旧 core 永久关闭，`start_core()` 抛出 `CoreClosedError`。需要重新运行时，先等待关闭，再显式 `create_core()`，重新注册订阅和图。关闭进行中 create 会抛出 `RuntimeError`。

## 取消与操作失败

取消某个等待 start、stop 或 close 的调用者，只取消它的等待，共享生命周期操作会继续。应用需要确认最终状态时，可以再次调用并等待相同接口。

生命周期操作自身失败时，异常向调用者传播，已经完成的步骤不回滚。修复导致失败的问题后，再次调用同一接口重试。应用配置的日志回调也应正常返回；日志器抛异常可能中断操作。

## 关闭完成回调

```python
from apixis import get_core

core = get_core()

def on_closed(task):
    print("close task completed", task.cancelled())

core.add_close_task_done_callback(on_closed)
# 如无需接收通知：
core.remove_close_task_done_callback(on_closed)
```

回调是同步函数，接收原生关闭 Task；成功、失败或取消都会通知，应用应检查 Task 的状态。可在关闭前或关闭期间注册，注册本身不触发关闭；同一回调重复注册会重复调用。移除接口删除全部同一回调注册并返回数量。回调异常交给 asyncio 异常处理器。

成功关闭后不能新增回调，已有注册释放。失败或取消后的重试会继续使用仍保留的回调。图由框架管理自己的关闭通知，应用无需为每次图调用额外注册。

[接口概览](./README.md) · [事件 API](./event/README.md) · [生命周期设计](../development/runtime-lifecycle.md)
