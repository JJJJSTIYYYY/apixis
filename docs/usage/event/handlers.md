# 事件处理器

处理器通过 `subscribe()` 注册，在事件名称匹配时执行。先创建 core，再定义订阅；普通业务函数和通知回调均须在调用后返回 awaitable，通常直接使用 `async def`。

实例方法也可通过 `@handles(...)` 声明，由 `@subscriber` 保存对象订阅声明，默认用 `handle(obj)` 手动注册；设置 `init=True` 可在初始化后自动注册，见[对象订阅](#对象订阅)。

## `@subscribe(...)`

```text
subscribe(
    *event_names: str,
    name: str | None = None,
    exist_ok: bool = True,
    priority: float | None = None,
    between_handlers: tuple[str | None, str | None] | None = None,
    filter_event: list[str] | None = None,
    stop_when_error: bool | None = None,
    idempotent: Literal["depends_on", "self", "all"] | None = None,
    depends_on: str | None = None,
    time_out: float | None = None,
    background: bool | None = None,
    group: str | None = None,
    on_accepted: EventHandlerFunc | None = None,
    on_has_error: EventHandlerFunc | None = None,
    on_error: EventHandlerErrorFunc | None = None,
    on_cancelled: EventHandlerFunc | None = None,
)
```

最常见用法：

```python
from apixis import subscribe


@subscribe("order.*")
async def audit(event):
    ...
```

### 事件名匹配

`event_names` 支持 glob 模式，例如：

```python
@subscribe("order.*", "payment.?")
async def observe(event):
    ...
```

`filter_event` 用于排除匹配项。匹配区分大小写，至少提供一个非空订阅模式。

### 替换语义

默认 `exist_ok=True`。如果同名 handler 已注册，新注册会替换旧注册。

设置 `exist_ok=False` 时，同名注册会抛出 `EventHandlerAlreadyRegisteredError`。

事件从队列取出时确定它使用的 handler 及执行顺序。之后的新增、注销、同名替换或排序调整，只影响后续取出的事件；已取出的事件仍使用原来的 handler，即使它尚未开始执行。

名称、分组、匹配模式、排序、回调和执行选项均由内部记录持有。`name` 默认使用被装饰函数的名称，并在注册时捕获；后续修改函数的 `__name__` 不会重命名已有注册。变更配置时用相同 name 再次 subscribe，旧事件仍使用已捕获的旧记录。

## 排序

### `priority`

数值越大，排序越靠前；相同优先级按注册顺序执行。`subscribe()` 接受有限数值，未指定排序参数时默认优先级为 `1`。

```python
@subscribe("order.*", priority=100)
async def validate(event):
    ...
```

### `between_handlers`

用于将 handler 放到两个已注册 handler 之间，不能与显式 `priority` 同时使用。

```python
@subscribe(
    "order.*",
    between_handlers=("validate", "persist"),
)
async def enrich(event):
    ...
```

边界的一侧可以为 `None`，但不能两侧同时为 `None`。`between_handlers` 具体插入规则如下：

- (left, right)：插入 left 与 right 之间，若其间已有 handler，则插入已有 handler 之后（即 right 前）
- (left, None)：插入 left 之后
- (None, right)：插入 right 之前
- (None, None)：抛出 ValueError

## 幂等与前置依赖

`idempotent` 使用三种 Literal 模式，适用于 `subscribe()`、`handles()`、`register()` 和 `ApixEventHandler`：

| 模式 | 检查 `depends_on` | 检查自身记录 |
| --- | --- | --- |
| `"depends_on"` | 是；配置的前置名称不在 `seen` 时跳过 | 否，允许重复执行 |
| `"self"` | 否 | 是；自身名称已在 `seen` 时跳过 |
| `"all"`（默认） | 是 | 是 |

未配置 `depends_on` 时，前置检查没有限制。参数不再接受布尔值；无效模式抛出 `ValueError`，注册失败保留已有配置。

跳过时不调用 core、`on_has_error` 或 `on_accepted`，也不追加 `seen`。`on_cancelled` 仍由事件循环独立通知。`between_handlers` 的左右边界及数值优先级只控制排序，不构成前置执行条件。`depends_on` 默认 None，指定单个前置 handler 的名称或已自动注册的绑定方法；它只检查 `seen`，不调整顺序，也不要求字符串名称已注册。可用 `priority` 或 `between_handlers` 单独安排顺序。前置 handler 即使已注册，也可能因订阅名称不匹配或过滤规则而未进入本次事件的 `seen`，在 `"depends_on"` 和 `"all"` 模式下，依赖它的 handler 会跳过。后台前置 handler 是否已进入 core，以检查时的 `seen` 为准，排序不保证其已经开始或完成。

`seen` 在进入 core 前记录名称，所以 `"self"` 和 `"all"` 模式保证同一事件、同一注册名称的 core 最多进入一次，不代表执行成功。失败后重试、每轮 IMPORTANT 重发时重新执行等场景，应显式设置 `idempotent="depends_on"`；此时只检查前置依赖，允许自身重复执行。

例如，在已创建 core 的上下文中注册以下两个处理器：

```python
from apixis import subscribe


@subscribe("job.process")
async def prepare(event):
    event.context["attempts"] = 0


@subscribe("job.process", between_handlers=("prepare", None),
           depends_on="prepare", idempotent="depends_on")
async def retry(event):
    event.context["attempts"] += 1
    if event.context["attempts"] == 2:
        event.accept()
```

用 IMPORTANT 发布 `job.process` 并传入字典载荷后，`prepare` 只执行一次，`retry` 在两轮中各执行一次，第二轮接受事件。完整发布与清理步骤见[等待 IMPORTANT 事件完成](./README.md#等待-important-事件完成)。普通事件的新实例有独立的 `seen`，同一个 handler 仍会处理不同事件。

订阅装饰器的 `idempotent=None` 会为新处理器采用默认值 `"all"`；传入已有 `ApixEventHandler` 时保留实例设置。可通过 `handler.register(..., idempotent="depends_on")` 或 `subscribe(..., idempotent="depends_on")(handler)` 更改设置，并通过 `get_handler_meta(...)["idempotent"]` 查看。对象方法通过 `@handles(..., idempotent="depends_on", depends_on=prepare)` 声明相同选项，`depends_on` 可引用本对象声明的方法函数。`get_handler_meta(...)["depends_on"]` 返回解析后的完整名称；重新注册时 `depends_on=None` 清除原依赖。构造器和实例 `register()` 同样接受字符串 `depends_on`。

## 通知回调

直接在订阅时配置回调：

```python
from apixis import subscribe


async def on_error(event, error):
    print(event.event_name, error)


async def on_cancelled(event):
    print("cancelled", event.event_name)


@subscribe("work.*", name="worker", group="workers",
           on_error=on_error, on_cancelled=on_cancelled)
async def process(event):
    ...
```

回调必须可调用，并在调用后返回 awaitable。注册时会检查 callable 及排序、名称等配置；已执行的参数校验失败会保留原有同名订阅。参数签名和返回值不在注册时完整验证，错误可能延后到实际派发时出现。例如同步函数返回 `None` 可以注册成功，但执行时会产生 `TypeError`。

### 回调语义

| 回调 | 触发条件 |
| --- | --- |
| `core_func(event)` | handler 正常执行 |
| `on_has_error(event)` | 前置 handler 已产生错误 |
| `on_accepted(event)` | 事件已被 accept |
| `on_error(event, exc)` | 当前 handler 的业务函数、`on_has_error` 或 `on_accepted` 抛出普通异常 |
| `on_cancelled(event)` | 框架通知任务取消，使用独立清理规则 |

`on_has_error` 是**前序 handler 错误通知**，不是 `core_func` 自身异常处理的替代品。

### `stop_when_error`

默认 `True`。当事件已有错误时：

- `True`：在 `on_has_error` 之后跳过当前 core callback；
- `False`：仍继续执行当前 core callback。

### `time_out`

正数表示业务函数、`on_has_error`、`on_accepted` 和 `on_error` 各次调用的独立超时时间，单位秒。默认 `None`，非正值也表示不限制。超时按普通异常记录，并按适用规则触发 `on_error`；`on_error` 自身失败只记录，不递归调用自己。框架取消使用下述独立清理规则。

### 取消清理

前台链收到取消时，按已捕获的处理顺序通知其前台 handler；后台任务取消只通知该后台 handler。尚未进入派发执行的事件在关闭时直接丢弃，不补发通知。

每个 `on_cancelled` 使用独立的 **5 秒** `asyncio.timeout()`，不采用订阅的 `time_out`。这是协作式超时，回调必须响应取消才能结束。清理异常（包括自行抛出的 `CancelledError`）只写日志，不触发 `on_error`，不追加 `event.error_stack`。

关闭取消后，正常回调即使吞掉取消或改抛其他异常，也不会继续进入后续业务阶段；清理由 `on_cancelled` 完成。`on_cancelled` 可能与等待器返回 `None` 交错执行，不能通过等待结果判断清理结束。关闭的返回时点及重入边界见[生命周期](../lifecycle.md#关闭)。

### `background`

默认 `False`。`background=True` 时，后续 handler 不等待此 handler 完成。后台 handler 的错误仍会记录日志并触发自身 `on_error`，但不会写入事件 `error_stack`，也不会阻断其他 handler。

后台 handler 在实际开始时检查事件的错误与接受状态；它的业务执行和后续前台 handler 可能交错。不要依赖后台业务一定早于或晚于后续 `event.accept()`，尤其是应用自行设置 asyncio Task 工厂时。

## Accept

任意 handler 可调用：

```python
event.accept()
```

已接受事件的 handler 按以下规则执行：

1. 如适用，执行 `on_has_error`；
2. 执行 `on_accepted`；
3. 不再执行 core callback。

## 错误记录

前台 handler 的未捕获异常会转成 `ApixEventError`，追加到：

```python
event.error_stack
```

其中记录：handler 名、阶段、异常类型、message 和 traceback 文本。

`asyncio.CancelledError` 也会被前台 handler 的正常执行阶段记录到 `error_stack`，随后继续向上传播，不调用业务 `on_error`。取消清理中的异常沿独立的日志路径处理。

## 替换、查询与注销

```python
from apixis import (
    get_handler_meta, get_unmatched_subscriptions, is_registered,
    subscribe, unsubscribe,
)

# 将新的处理函数与配置安装为同名订阅；不改变已出队事件的处理记录。
subscribe("work.*", name="worker", group="workers", on_error=on_error)(new_process)
meta = get_handler_meta("worker")
print(is_registered("worker"))
print(get_unmatched_subscriptions("worker"))
unsubscribe("worker")
# 或按组注销：
unsubscribe(group="workers")
```

| 查询 | 结果 |
| --- | --- |
| `get_handler_meta(name)` | 独立元数据字典，包含名称、分组、订阅、过滤、排序与执行选项；未知名称返回 `None` |
| `is_registered(name)` | 该名称当前是否已注册 |
| `get_unmatched_subscriptions(name)` | 该 handler 尚未匹配任何已观察事件名的订阅模式；未知名称抛出 `EventHandlerNotRegisteredError` |

以上三项查询也接受自动登记的绑定方法，例如 `get_handler_meta(worker.process)`，无需知道生成的内部名称。方法引用只定位当前 core 中的自动登记，不匹配同方法的手工 `subscribe()` 登记。方法未登记或已注销时，元数据查询返回 `None`、注册检查返回 `False`、未匹配查询抛出 `EventHandlerNotRegisteredError`；未绑定函数及绑定类方法抛出 `TypeError`。

修改元数据快照不会修改路由。未匹配查询根据 core 已观察的非 `TRANSIENT` 事件名称计算，并考虑该 handler 的排除过滤；未消费的事件和临时事件不提供历史匹配依据。该查询用于检查订阅覆盖情况，不代表 handler 业务函数是否已经执行。

handler 的 group 默认为 `"global"`，必须是非空字符串。名称在整个 registry 中唯一，组名不参与名称去重。变更分组时，使用同名 subscribe 并指定新的 group。

`unsubscribe(name)` 与 `unsubscribe(group=...)` 二选一；分组名精确匹配、区分大小写，不解释通配符。默认忽略不存在的名称或组，`missing_ok=False` 时抛出 `EventHandlerNotRegisteredError`。注销清理关联索引和链缓存，已出队事件保留捕获的 handler 引用。

按组注销同步移除调用时的全部组成员，随后才通知应用日志回调；日志回调中新注册的处理器不会被本次操作移除。

等待器的临时监听也在默认 `"global"` 组。`unsubscribe(group="global")` 会一并移除这些监听，但不会主动结束等待结果；仍未完成的等待可能继续挂起，直到固定超时、主动取消或 core 关闭。应用宜为业务 handler 指定独立组，只按该组清理。已经出队捕获的临时监听仍适用于其原事件。

## 异步注销与资源释放

同步注销后，已经出队的事件仍会使用旧处理器。释放处理器所需资源前，可调用以下异步接口；返回值均为 `None`：

| 调用 | 移除并等待的范围 |
| --- | --- |
| `await aunsubscribe(name, missing_ok=True)` | 指定名称的当前登记及仍在途的旧登记 |
| `await aunsubscribe(group="workers", missing_ok=True)` | 指定精确分组的当前登记及仍在途的旧登记 |
| `await aunhandle(obj, missing_ok=True)` | 对象通过 `handles()` 声明的当前及仍在途的旧登记 |
| `await aunhandle(obj.method, missing_ok=True)` | 该对象对应方法的声明登记，包括仍在途的旧登记 |

异步接口在首次挂起之前移除当前登记，已经捕获的链继续执行。正常返回保证目标处理器的前台链、取消通知和后台任务全部结束；即使后台任务在注销后才由旧链创建，也包含在等待范围内。尚未出队的事件不会再捕获这些登记。不等待其他处理器的后台任务、后续发布的事件或处理器自行创建的任务。

此前通过同步注销、同名替换或被取消的异步注销移除的普通登记，只要仍在途，就能被相同名称、分组或原声明归属找到。因而可取消本次等待后重试；等待取消不会取消事件执行或其他调用者。仅正常返回表示可以释放资源。`missing_ok=False` 时，当前和仍在途的旧登记均不存在才抛出 `EventHandlerNotRegisteredError`。

资源释放应在所属事件循环的外部生命周期任务中安排，先等待注销完成，再停止消费。`stop_core()` 会保留已捕获但还未启动的事件；停止后等待这类事件，可能一直持续到重新启动或关闭。handler 不能直接等待自身注销，也不能等待一个正在注销自身的子任务，否则双方会相互等待。接口不额外检测这些执行上下文，任务依赖由应用安排；handler 可以等待与自己没有完成依赖的其他处理器注销。

本次移除之后新安装的登记不属于等待范围；应用应协调重新注册与资源释放。`aunhandle()` 不影响同一绑定方法通过 `subscribe()` 手工安装的登记，也不调用业务资源清理。

图的调用终态与节点退出也是不同的条件。`graph.abort()`、`graph.decompose()` 和 stream 关闭可以先结束调用，正在运行的节点仍可能继续。释放节点专属资源前，应发出图终止信号并让节点按业务协议退出，再等待 `aunsubscribe(group=graph.handler_group)`；也可以由外部生命周期任务等待所属 core 关闭。单独注销图分发 handler 不会自动完成 `invoke()` 或 `stream()`。节点在清理中等待正在汇合它的 core 关闭，也会形成等待环；这些依赖及验证结果见[生命周期集成验证](../../testing/2026-12-13-unsubscription-lifecycle.md)。

下面是完整的对象资源释放示例：

```python
import asyncio

from apixis import (
    aunhandle, close_core, create_core, handle, handles,
    post_and_wait, start_core, subscriber,
)


@subscriber(init=False)
class Worker:
    def __init__(self):
        self.closed = False

    @handles("work.ready", background=True)
    async def process(self, event):
        await asyncio.sleep(0)
        assert not self.closed

    async def close(self):
        await aunhandle(self)
        self.closed = True  # 此处可关闭连接、文件等专属资源。


async def main():
    create_core()
    try:
        worker = Worker()
        handle(worker)
        await start_core()
        await post_and_wait(event_name="work.ready")
        await worker.close()  # 等待后台处理，而 post_and_wait 只等待前台链。
    finally:
        await close_core()


if __name__ == "__main__":
    asyncio.run(main())
```

## 对象订阅

`handles` 只声明订阅，不包装原方法，也不访问 core。`subscriber` 的 `init: bool` 参数默认为 `False`；`@subscriber`、`@subscriber()` 和 `@subscriber(init=False)` 均只保存声明，不包装 `__init__`，对象可在创建 core 前构造。需要订阅时，先调用 `create_core()`，再用 `handle(obj)` 或 `handle(obj.method)` 注册。显式设置 `@subscriber(init=True)` 才会包装初始化，在完整初始化正常返回后同步注册；这种模式必须先创建 core 再构造对象。

订阅期间 registry 通过绑定方法持有对象。`unhandle(obj)` 同步移除其全部自动订阅及对象登记，无需再调用 `unsubscribe()`；逐个注销方法时，最后一个方法移除后释放对象登记。已经捕获的执行仍会持有对象直到结束，可用 `await aunhandle(obj)` 等待。对象能否被 GC 回收还取决于应用是否保留其他引用，或是否通过 `subscribe()` 另行注册了它的绑定方法。

以下完整示例可保存为 Python 文件运行：

```python
import asyncio

from apixis import (
    close_core, create_core, handle, handles, post_and_wait,
    start_core, subscriber, unhandle,
)


@subscriber
class Worker:
    def __init__(self):
        self.processed = 0

    @handles("job.ready", "job.retry", group="workers")
    async def handle(self, event):
        self.processed += 1

    @handles("job.saved", group="workers")
    async def persist(self, event):
        self.processed += 1


async def main():
    first, second = Worker(), Worker()  # 构造时无需 core。
    create_core()
    try:
        handle(first)
        handle(second)
        await start_core()
        await post_and_wait(event_name="job.ready")
        assert (first.processed, second.processed) == (1, 1)

        unhandle(first.handle)  # 同时取消该方法的 ready 和 retry 订阅。
        unhandle(first)         # 取消 first 剩余的方法，不影响 second。
        await post_and_wait(event_name="job.saved")
        assert (first.processed, second.processed) == (1, 2)

        handle(first)  # 复用同一对象，不重新运行 __init__。
        await post_and_wait(event_name="job.ready")
        assert (first.processed, second.processed) == (2, 3)

        unhandle(first.handle)
        handle(first.handle)  # 只恢复该方法，persist 的登记保持原样。
        await post_and_wait(event_name="job.retry")
        assert (first.processed, second.processed) == (3, 4)
    finally:
        await close_core()


if __name__ == "__main__":
    asyncio.run(main())
```

### 声明参数与初始化

`handles(*event_names, ...)` 支持 `subscribe()` 的排序、过滤、执行、分组及四种通知回调选项；不提供 `name` 和 `exist_ok`。每个对象本次登记生成一个 `uuid4().hex` 前缀，方法的内部名称为 `<前缀>.<方法名>`，注册固定采用 `exist_ok=False`。对象无需提供 `name`、`__name__` 或可写私有属性，不可哈希对象和 `__slots__` 对象也可使用。

事件和过滤模式在声明时保存为独立元组，之后修改原列表不会改变订阅。每个普通 `async def` 实例方法只允许一份声明，一份声明可包含多个事件模式。重复 `handles` 声明或同一类重复应用 `subscriber` 抛出 `ValueError`；同步方法，以及与 `staticmethod`、`classmethod`、`property` 的叠加，抛出 `TypeError`。

`init=True` 时，`__init__` 失败时不开始登记。任一登记失败时，撤销本次已安装的全部自动登记，再抛出原异常；只有初始化和全部登记均成功，构造调用才返回对象。排序、事件模式、分组等参数仍遵循 `subscribe()` 的校验规则。构造前未创建 core 抛出 `RuntimeError`，关闭已开始时抛出 `CoreClosedError`。后续 `await obj.start()` 等异步资源启动由应用安排，不包含在此完成条件中。

### 手动注册

`@subscriber`、`@subscriber()` 和 `@subscriber(init=False)` 保留方法声明，不包装该类的 `__init__`，也不在构造时访问 core。对象可在创建 core 前初始化；需要接收事件时，先创建 core，再调用现有的 `handle(obj)`。注册参数和边界在 `handle()` 时校验，失败时撤销本次登记并抛出原异常。`unhandle()` 的注销规则相同。

以下完整示例可直接运行：

```python
import asyncio

from apixis import (
    close_core, create_core, handle, handles, post_and_wait,
    start_core, subscriber, unhandle,
)


@subscriber(init=False)
class Worker:
    def __init__(self):
        self.processed = 0

    @handles("job.ready")
    async def process(self, event):
        self.processed += 1


async def main():
    worker = Worker()  # 构造时不需要 core，也不会注册。
    create_core()
    try:
        await start_core()
        await post_and_wait(event_name="job.ready")
        assert worker.processed == 0

        handle(worker)  # 显式注册声明的方法。
        await post_and_wait(event_name="job.ready")
        assert worker.processed == 1

        unhandle(worker)
        await post_and_wait(event_name="job.ready")
        assert worker.processed == 1
    finally:
        await close_core()


if __name__ == "__main__":
    asyncio.run(main())
```

### 与 dataclass 组合

`@subscriber` 必须放在 `@dataclass(...)` 上方，使 dataclass 先生成初始化方法，再应用订阅声明。支持 `slots=True` 和 `frozen=True`；`init=True` 时，自动登记发生在生成的初始化方法及 `__post_init__()` 正常结束后；`init=False` 时仍需显式调用 `handle(obj)`。装饰顺序由调用者保证。

以下类定义片段不需要提前创建 core，构造对象前仍需 `create_core()`：

```python
from dataclasses import dataclass

from apixis import handles, subscriber


@subscriber(init=True)
@dataclass(slots=True)
class Worker:
    label: str

    @handles("job.ready")
    async def process(self, event):
        print(self.label, event.context)
```

### 类继承

每个需要自动订阅的具体类都必须标记 `@subscriber(init=True)`。父子类均标记时，父类初始化结束不会提前注册，子类完整初始化结束后才注册一次。未标记的子类不自动注册，即使它继承了父类的 `__init__`。只提供方法声明、不需要直接实例化订阅的父类可以省略 `@subscriber`。

是否自动注册由具体类自身的 `init` 设置决定，与父类的设置无关。子类标记 `@subscriber(init=False)` 时，即使父类自动注册，子类对象也要显式调用 `handle(obj)`；子类标记 `@subscriber(init=True)` 时，即使父类为 `init=False`，也会在子类完整初始化后自动注册。

有效声明遵循 Python 的方法查找顺序。子类同名覆盖未标记 `handles` 时，不沿用父类声明；同一函数通过多个有效属性名作为方法别名时只登记一次。

下面的完整示例依次展示继承处理方法、取消继承订阅、重新声明事件模式，以及未装饰子类的行为：

```python
import asyncio

from apixis import (
    close_core, create_core, handles, post_and_wait,
    start_core, subscriber, unhandle,
)


@subscriber(init=True)
class BaseWorker:
    def __init__(self):
        self.label = "base"
        self.seen = []

    @handles("job.ready")
    async def handle(self, event):
        self.seen.append(f"{self.label}:ready")

    @handles("job.saved")
    async def persist(self, event):
        self.seen.append(f"{self.label}:saved")


@subscriber(init=True)
class Worker(BaseWorker):
    def __init__(self):
        super().__init__()
        self.label = "worker"  # 完成这里的初始化后，才登记有效方法。

    # handle 未覆盖，继承 job.ready 订阅。
    # persist 覆盖后不加 handles，取消继承的 job.saved 订阅。
    async def persist(self, event):
        self.seen.append("manual save")


@subscriber(init=True)
class RetryWorker(Worker):
    # 继承 __init__ 的具体类也要标记 subscriber。
    # 新声明替代父类 handle 的 job.ready 订阅。
    @handles("job.retry")
    async def handle(self, event):
        self.seen.append(f"{self.label}:retry")


class UndecoratedWorker(BaseWorker):
    pass  # 继承方法及初始化，但不自动订阅。


async def main():
    create_core()
    try:
        await start_core()

        worker = Worker()
        await post_and_wait(event_name="job.ready")
        await post_and_wait(event_name="job.saved")
        assert worker.seen == ["worker:ready"]
        unhandle(worker)  # 按子类对象注销，也会移除继承的处理器。

        retry = RetryWorker()
        await post_and_wait(event_name="job.ready")
        await post_and_wait(event_name="job.retry")
        assert retry.seen == ["worker:retry"]
        unhandle(retry)

        undecorated = UndecoratedWorker()
        await post_and_wait(event_name="job.ready")
        assert undecorated.seen == []
    finally:
        await close_core()


if __name__ == "__main__":
    asyncio.run(main())
```

### 方法排序与通知

`handles` 的 `between_handlers` 两端除字符串和 `None` 外，还支持当前对象的方法函数及其他对象已自动登记的绑定方法。字符串仍表示普通订阅的完整名称。当前对象的方法依赖会先登记，不要求按类中定义顺序注册；缺失引用抛出 `EventHandlerNotRegisteredError`，循环依赖抛出 `ValueError`。

以下类定义片段在 core 创建前也可执行：

```python
from apixis import handles, subscriber


@subscriber(init=True)
class Worker:
    async def on_error(self, event, error):
        print(event.event_name, error)

    @handles("job.ready", on_error=on_error)
    async def validate(self, event):
        ...

    @handles("job.ready", between_handlers=(validate, None))
    async def persist(self, event):
        ...
```

通知配置引用类中的有效普通方法函数时，在注册时取得对应绑定方法；外部独立函数和已绑定回调保持原样，不根据参数是否叫 `self` 判断。

普通 `subscribe()` 的排序边界也接受已经自动登记的绑定方法，可让函数处理器插入对象方法的处理链。下面的片段假定 core 已创建，且 `worker` 是上例中含有 `validate` 方法的已登记对象：

```python
from apixis import get_handler_meta, is_registered, subscribe

assert is_registered(worker.validate)
meta = get_handler_meta(worker.validate)
print(meta["name"])  # 需要按名称操作时，从公开元数据取得完整名称。


@subscribe("job.ready", between_handlers=(worker.validate, None))
async def audit(event):
    print("validation finished", event.event_name)
```

边界在应用 `subscribe()` 装饰器时解析，必须仍有当前 core 中的自动登记；缺失时抛出 `EventHandlerNotRegisteredError`。字符串边界继续定位完整注册名称，绑定类方法抛出 `TypeError`。相对插入只决定之后捕获的处理链顺序，不会在边界方法注销或重新登记后自动移动已有处理器。

### 按对象或方法注销

`unhandle(target, *, missing_ok=True)` 只移除当前 core 中的自动登记：

| `target` | 移除范围 |
| --- | --- |
| `obj.method` | 该对象对应方法声明的全部事件模式 |
| `obj` | 该对象剩余的全部自动处理器 |

每次重新读取 `obj.method` 都能定位相同登记。未绑定的 `Worker.handle` 或绑定类方法不能指定实例，抛出 `TypeError`。默认忽略不存在的登记；`missing_ok=False` 且没有有效自动登记时抛出 `EventHandlerNotRegisteredError`。手工 `subscribe()` 注册的同一个绑定方法不在移除范围内。

按名 `unsubscribe(name)`、按组 `unsubscribe(group=...)` 和同名替换也会清理自动登记的归属；旧对象之后的 `unhandle()` 不会移除替换进来的处理器。移除对象最后一项自动登记或关闭 core 时，框架释放额外持有的对象记录。已出队事件仍保留原处理器引用，可能继续执行并继续持有对象，直到相关任务结束。

`unhandle()` 不调用业务资源清理，也不重新运行初始化。全部移除后，用 `handle(obj)` 将同一对象的全部声明重新登记到当前 core，无需重建对象或重跑 `__init__`；新登记使用新前缀。关闭旧 core 并调用 `create_core()` 创建新 core 后，也可以通过 `handle(obj)` 复用对象。

`handle(obj)` 要求对象的具体类带有 `@subscriber`（包括 `init=False`），否则抛出 `TypeError`；它既可首次注册，也可重新注册。只要对象仍有自动登记，重复 `handle(obj)` 或重复初始化均不新增处理器，也不补回单独注销的方法；要重建整组登记，先 `unhandle(obj)` 再 `handle(obj)`。重新登记仍校验边界，失败会撤销本次已装入的全部处理器并保留原异常。异步资源启动和停止由应用安排，`handle()` 不调用业务生命周期方法。

单独恢复方法使用 `handle(obj.method)`，与 `unhandle(obj.method)` 对应；也可在 `init=False` 的对象上只注册选定方法。目标必须是具体 subscriber 类中具有有效 `handles()` 声明的绑定实例方法，否则抛出 `TypeError`。已注册的方法重复调用为 no-op，不受该绑定方法的手工 `subscribe()` 登记影响。

对象仍有其他自动登记时，恢复的方法复用对象的名称前缀，其他方法的名称、配置和顺序保持不变；全部注销后单独注册方法则生成新前缀。若声明使用 `between_handlers`，边界必须已注册，缺失时抛出 `EventHandlerNotRegisteredError`，不会连带恢复边界方法。注册失败只回滚本次新增的方法，保留其他登记；同名手工替换项也不会被覆盖。旧方法执行尚未结束时可以恢复登记，异步注销仍会等待其选中的新旧在途登记。

[事件 API](./README.md) · [生命周期](../lifecycle.md) · [接口概览](../README.md)
