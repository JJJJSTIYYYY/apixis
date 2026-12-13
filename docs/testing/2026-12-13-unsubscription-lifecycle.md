# 异步注销与生命周期集成验证

日期：2026-12-13（Asia/Shanghai）。本轮在现有引用计数实现上增加生命周期测试，重点验证目标执行尚未结束时不提前返回，以及满足退出条件后不遗留等待、计数或任务。

## 结论

新增 1044 个集成场景及 2 个重复取消组件用例。最终完整测试 2827 项通过；eager/asyncio debug 专项 1716 项通过，最后补充的 18 个节点/core 等待环场景另以 debug 模式通过，共覆盖 1734 个互不重复的专项用例。

发现并修复一处 graph 子任务清理缺陷：并发任务已经收到取消、正在执行清理时，异常汇合再次取消子任务，或者拥有者在清理汇合期间被关闭，会打断正在执行的清理。修复后，满足业务退出条件的覆盖场景没有再出现计数提前归零、未释放引用导致注销卡住或遗留受管理任务。

测试同时确认了调用边界：引用计数等待实际执行结束，不会自动解除自等待、暂停、未解析业务输入等依赖，也不会把“注销图 handler”转换为“完成 graph 调用”。这些情况在下文单独说明，不能将通过数量解释为任意业务依赖下都不会等待。

## 基线与证据

- 未修复源码指纹：`3da984b7a13e8ec8eea2454acaa7cd7b41083a8aa9f39cc240a3476d6660d538`。该版本由[简化版性能记录](performance/2026-12-13-handler-drain-simplified.md)的归档补丁重建，负对照运行前核实了实际导入目录。
- 修复后源码指纹：`a9c5691e10a7be4b5ab3b28eef98160a2857c1f22dd9f7dba675d066662e0d7f`。算法按排序后的 Python 源码相对路径与内容计算，排除 `_version.py`。
- 源码与测试均基于提交 `67f48eae0981871e1be855a8f125175e6d7929dd` 的未提交改动冻结；[实现与测试补丁](data/2026-12-13-unsubscription-lifecycle/implementation.patch.gz)可重建本轮版本，已实际应用并校验指纹一致。
- Python：3.12.12 (main, Oct 28 2025, 11:52:25) [Clang 20.1.4 ]；平台：macOS-27.2.1-arm64-arm-64bit。
- 测试代码与公共导入优先从 `apixis` 使用。测试基础设施检查任务、许可、计数及退休登记，验证最终全部归还。
- JUnit 归档移除了本机 hostname，并将仓库和用户目录绝对路径替换为 `$REPO` / `$HOME`，结果、断言和时间保留。
- 原始结果及文件哈希：[manifest](data/2026-12-13-unsubscription-lifecycle/manifest.json)。本轮没有用以前的性能快照代表修复后的性能。

## 检出的缺陷及修复

缺陷位于 `BaseNode._gather_tasks_in_order()`。它用于图并发节点和 ParallelNode 分支的汇合。拥有者取消时，原始 gather 已将取消传给子任务；子任务开始 finally 清理后，异常收尾又对尚未结束的子任务调用 cancel。另一个触发顺序是节点先失败或超时、同伴开始清理，然后 core 关闭再次取消拥有者并把取消传入收尾 gather。

负对照使用未修复源码执行容量 1、队列 1、默认调度下的十项并发回归，得到 **7 failed / 3 passed**。失败时，清理完成闸门尚未打开，graph 调用及异步注销已结束，清理写入没有发生。证据见[未修复回归 JUnit](data/2026-12-13-unsubscription-lifecycle/unfixed-negative-control.xml.gz)。

修复集中在现有节点汇合函数：

1. 只向尚未结束、也尚未在取消中的子任务发送取消。
2. 通过 shield 等待同一份子任务收尾结果；拥有者再次被取消时继续汇合，直到所有拥有的子任务退出，再传播取消。
3. 正常完成路径保持原有单任务直接等待、多任务 gather；没有为引用计数引入新的上下文或任务归属层。

新增组件用例分别从业务异常和主动取消进入收尾，再连续取消拥有者三次，验证清理没有被再次取消，且拥有者在清理完成之前不返回。

## 矩阵与通过判定

派发容量和队列容量分别取 1、2、3，共九种组合；每种组合执行默认和 eager 两种 Task 工厂。58 个业务/生命周期变体交叉后共 1044 项，分布如下：

| 场景族 | 用例数 |
| --- | ---: |
| 资源对象停启、取消重试与重新登记 | 144 |
| core 关闭、业务 finally、取消通知及 waiter | 36 |
| 满队列、已捕获 pending 与阻塞发布者 | 72 |
| waiter 关闭或被 core 结束时的旧监听 | 54 |
| invoke/stream 与 abort/decompose/替换/取消/core 关闭 | 180 |
| stream.aclose 后节点仍运行 | 18 |
| 并发批次与 ParallelNode 的失败、超时、关闭交错 | 180 |
| interrupt 的 Block 解析、中止与关闭 | 54 |
| 仅排空图 handler 不等于完成图调用 | 18 |
| 直接或通过子任务等待自身注销 | 72 |
| 4 张图各 6 次 RPC、共享服务、旧组排空与 namespace 复用 | 18 |
| 嵌套图独立归属与容量借还依赖 | 36 |
| 图事件排队、等待许可、首次运行前取消时关闭 core | 108 |
| 无关后台工作不阻塞目标前台资源退出 | 18 |
| 旧 core 关闭后新 core 复用图 namespace | 18 |
| 节点清理反向等待正在汇合它的 core | 18 |

每个场景在受控闸门关闭时检查异步注销仍未完成，打开退出条件后再检查它自行完成；以真实 StringIO 资源的读写、节点/回调退出信号、旧 namespace 与新对象归属等验证业务结果。运行时检查计数从不为负，关闭后计数为零、完成 Future 与退休回调释放、退休登记为空、前台/后台任务与 pending/队列清空、许可全部归还，并捕获事件循环完成回调异常。

操作任务使用 `asyncio.wait()` 观察，不对它们施加会取消目标任务的 wait_for/timeout。准备信号有独立 deadline；整个 pytest 进程另由 subprocess timeout 约束，防止断言失败后的关闭清理无限阻塞。需要取消时由用例显式发出，且分别断言被取消任务与正常完成任务的终态。

| 验证 | 结果 |
| --- | --- |
| 最终默认全量 | 2827 passed，约 25 秒 |
| 新增生命周期集成场景 | 1044 项，全部包含在最终全量中 |
| eager + asyncio debug 专项 | 1716 passed，约 99 秒 |
| 最后补充的 owner-close 等待环 debug 场景 | 18 passed，与上述 1716 项不重复 |
| Ruff、差异空白、文档链接 | 通过 |

专项采用两次运行完成；最终工作区一次重跑同一文件集合会收集 1734 项。归档：[最终全量](data/2026-12-13-unsubscription-lifecycle/full-final.xml.gz)、[1716 项专项](data/2026-12-13-unsubscription-lifecycle/eager-debug.xml.gz)、[最后 18 项的命令与终端结果](data/2026-12-13-unsubscription-lifecycle/supplementary-debug.json)。

## 已验证的调用边界

| 条件 | 实际行为与退出条件 |
| --- | --- |
| handler 直接或通过所等待的子任务注销自身 | 会形成引用等待环；用例通过外部 core 关闭取消执行来打破环。资源退出应由外部生命周期任务安排 |
| graph 节点在取消清理中再次 await 正在汇合它的 core 关闭 | 会形成 core → 派发 → 节点 → core 的环。当前 core 重入判断只覆盖直接前台/后台 Task，不自动识别这类节点子任务；用例显式取消节点解除环 |
| stop 保留已捕获 pending | 已捕获引用仍有效；需要恢复消费或关闭丢弃，注销才可能完成 |
| graph 节点等待未解析 Block | 移除 handler 不会自动解析 Block；需要业务解析、graph 中止或 core 关闭 |
| 只注销图分发 handler | 当前执行可以排空，但 graph 的下一次/终止事件可能无人处理，invoke/stream 仍挂起；需要单独终止图调用 |
| graph.abort/decompose、stream.aclose 已返回 | 不表示正在运行的节点已退出；资源释放仍需等待对应 handler 计数归零 |
| 嵌套图只有一个派发许可且内层仍占有它 | 外层恢复许可也依赖内层退出；退出顺序应解除内层等待，或在业务等待期间显式借出许可 |
| 节点或回调自行创建未汇合的工作 | 不由目标 handler 的完成信号自动覆盖，仍由应用负责停止和汇合 |

这些边界未通过新增 ContextVar、忽略计数或提前返回规避。接口保证本次选择的目标登记不再由框架执行；完整业务对象的退出仍由该对象的生命周期协议协调。

## 复现命令

在仓库根目录，使用已安装开发依赖的 `.venv`：

```bash
.venv/bin/python -u - <<'PY'
import subprocess
import sys
result = subprocess.run([
    sys.executable, "-m", "pytest", "-q",
    "tests/integration/event/test_unsubscription_lifecycle.py",
], timeout=180)
raise SystemExit(result.returncode)
PY
```

完整测试命令为 `.venv/bin/python -m pytest -q -o junit_family=xunit1`，本轮使用相同 subprocess 包装并设 300 秒进程期限。eager/debug 专项设 360 秒期限，文件集合如下；最终工作区包含补充场景：

```bash
PYTHONPATH=docs/testing/performance/data/2026-11-20-lifecycle \
  .venv/bin/python -m pytest -p eager_plugin --asyncio-debug -q \
  -o junit_family=xunit1 \
  tests/core/event/test_async_unsubscription.py \
  tests/core/event/test_close_core.py tests/core/event/test_cancellation.py \
  tests/core/event/test_instance_subscription.py tests/core/graph/test_node.py \
  tests/integration/event/test_unsubscription_lifecycle.py \
  tests/integration/event/test_backpressure_boundaries.py tests/integration/graph
```

重建本轮源码及测试：

```bash
apixis_repo_root="$PWD"
apixis_validation_root=$(mktemp -d /tmp/apixis-lifecycle-validation.XXXXXX)
git archive 67f48ea | tar -x -C "$apixis_validation_root"
gzip -dc "$apixis_repo_root/docs/testing/data/2026-12-13-unsubscription-lifecycle/implementation.patch.gz" | git -C "$apixis_validation_root" apply
cd "$apixis_validation_root"
PYTHONPATH=src "$apixis_repo_root/.venv/bin/python" -m pytest -q -o junit_family=xunit1
```

负对照将 before 重建为简化版性能记录中的 `3da984b...` 源码，以 `PYTHONPATH=<before>/src` 运行本轮测试文件，并筛选 `-k "parallel and normal and slots-1-queue-1"`；预期退出码为 1，7 项回归失败。

[测试指南](README.md) · [生命周期复现](reproduction.md) · [图执行设计](../development/graph-runtime.md)
