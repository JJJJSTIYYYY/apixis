# 引用计数与异步注销验证及性能复测

测量日期：2026-12-13（Asia/Shanghai）。本记录描述本轮冻结实现，不将数值推广为其他机器或后续工作区的性能。

后续将计数释放集中到 `ApixEventLoop` 的实现及其 8 场景对照见[简化后的验证与复测](2026-12-13-handler-drain-simplified.md)。本页原始数据、源码补丁及 manifest 保持其冻结版本。

新增 `aunsubscribe()` 和 `aunhandle()`，移除登记后等待目标处理器的在途引用归零。计数包含已捕获但尚未启动的事件、完整前台链及取消通知、后台任务；成功返回后可释放仅由目标登记使用的资源。公开用法见[异步注销与资源释放](../../usage/event/handlers.md#异步注销与资源释放)，所有权与计数细节见[开发说明](../../development/event-dispatch.md#引用计数与等待注销)。

## 基线与环境

- before：已提交并推送的 `67f48eae0981871e1be855a8f125175e6d7929dd`，版本 3.1.1，包含可选 subscriber 初始化注册。
- after：本轮引用计数实现，以源码指纹及相对该提交的补丁确定。补丁包含运行时代码、性能驱动和新增契约测试。
- Python：3.12.12 (main, Oct 28 2025, 11:52:25) [Clang 20.1.4 ]；平台：macOS-27.2.1-arm64-arm-64bit；asyncio debug 关闭；GC 启用，阈值 `[700, 10, 10]`。
- 普通日志和事件派发打印关闭，保留 ERROR；普通性能场景前台容量 128，等待容量场景分别为 128/512/1024。未固定 CPU 核心或频率。
- before 源码 SHA-256：`de70083edc572e0f8eb90822f6d6426c49cf627ac0d0c4f1822a4453b7399a42`。
- 最终 after 源码 SHA-256：`85bffd3a29126daef2768909c91124747b6d724ea2a998f58d66a8e5f33a81dd`。
- runtime 驱动 SHA-256：`551a94469cb7e2920da8aa5f46d2be078b55196b6352f31cbff926d8d74aa1cf`。

源码指纹按排序后的 `src/apixis/**/*.py` 相对路径及内容计算，不包含 `_version.py`；算法与 `scripts/benchmark_runtime.py` 相同。已从基线归档应用最终补丁重建源码，确认源码及驱动指纹均与测量一致。各文件大小、哈希和 Graph 驱动指纹见 [manifest](data/2026-12-13-handler-drain/manifest.json)。

## 正确性验证

| 检查 | 结果 |
| --- | --- |
| 默认完整测试 | 1781 passed |
| eager 插件与 asyncio debug 专项 | 646 passed |
| 新增异步注销用例 | 48 项，包含默认/eager 两种调度 |
| Ruff 与差异空白检查 | 通过 |
| 完整使用文档示例 | 4 段实际执行通过 |
| 标准 Graph 性能负载 | 13 passed，默认规模，每组预热 1 轮、测量 3 轮 |

契约用例覆盖捕获后注销、后台任务在注销前后创建、已执行前台处理器的取消通知、停止保留 pending 与恢复/关闭、同步注销后补等、同名替换、取消后重试、并发等待、事件执行上下文重入拒绝、任务创建失败、首次运行前取消，以及配置更新保留运行计数。现有图和 waiter 的释放测试也通过。

## ABBA 方法与最终结果

四个独立进程依次执行 before → after → after → before，每场景先预热一次，每个进程测量 5 轮。每版每场景共 10 个样本；下表取这些样本的中位数。两版的规模、容量和驱动一致，28 个场景全部配对，驱动中的结果与清理校验均通过。耗时变化为 `after / before - 1`，正数表示耗时增加。未做统计显著性检验，微秒级操作和较小变化需结合原始轮次判断。

普通发布每轮 16384 件事件；前台 fanout 每件事件执行 16/64 个立即返回的处理器，后台 fanout 每件事件创建 16 个立即返回的后台任务并等待全部完成。Graph 调度对照使用 512 次调用、每次 16 个节点；大状态和等待场景保留驱动默认规模。标准 13 组负载在后文单独列出。

| 场景 | before 中位数（ms） | after 中位数（ms） | 耗时变化 |
| --- | ---: | ---: | ---: |
| `registry/cold` | 0.825 | 0.804 | -2.55% |
| `registry/hot` | 3.357 | 3.340 | -0.50% |
| `registry/mutation` | 0.003 | 0.003 | +6.29% |
| `graph/shared-chain` | 434.763 | 443.329 | +1.97% |
| `graph/independent-chain` | 463.636 | 473.068 | +2.03% |
| `graph/shared-parallel` | 147.353 | 148.318 | +0.66% |
| `graph/independent-parallel` | 177.908 | 176.690 | -0.68% |
| `state/fixed-small` | 337.365 | 344.199 | +2.03% |
| `state/large-snapshots` | 198.980 | 198.361 | -0.31% |
| `state/large-no-snapshots` | 106.137 | 106.421 | +0.27% |
| `sleep/capacity-128` | 815.234 | 840.512 | +3.10% |
| `sleep/capacity-512` | 393.267 | 391.262 | -0.51% |
| `sleep/capacity-1024` | 343.496 | 349.767 | +1.83% |
| `event/cached-pipe` | 109.881 | 110.536 | +0.60% |
| `event/global-post` | 110.365 | 113.638 | +2.97% |
| `event/request-reply` | 177.105 | 182.487 | +3.04% |
| `event/fanout-16` | 201.178 | 212.780 | +5.77% |
| `event/fanout-64` | 483.600 | 522.061 | +7.95% |
| `event/background-16` | 833.463 | 899.919 | +7.97% |
| `event/getter` | 6.920 | 6.905 | -0.21% |
| `event/mixed-wait-0` | 37.822 | 39.819 | +5.28% |
| `event/mixed-wait-25` | 117.896 | 121.596 | +3.14% |
| `event/mixed-wait-50` | 178.666 | 181.970 | +1.85% |
| `event/mixed-wait-75` | 234.641 | 238.408 | +1.61% |
| `event/mixed-wait-100` | 315.512 | 319.404 | +1.23% |
| `lifecycle/start-stop` | 86.490 | 87.074 | +0.68% |
| `lifecycle/create-close` | 27.459 | 27.682 | +0.81% |
| `lifecycle/close-waiters` | 0.384 | 0.399 | +4.12% |

常规发布耗时增加约 0.6%～3.0%，四种立即返回图调度变化为 -0.68%～+2.03%。短回调多处理器场景更能显现计数成本：16/64 个前台处理器分别增加 5.77%/7.95%，16 个后台处理器增加 7.97%。引用计数把资源退出的追踪成本持续放在派发路径上。

首版同样运行了一组完整 ABBA：后台场景相对其配对基线增加 18.18%。随后让后台任务表直接保存 handler，完成回调从表中取得 handler，省去逐任务新增的 partial/关键字字典；同时避免归零时重复写空字段，并复用后台当前 Task。最终重新运行全部 ABBA，后台增幅降至 7.97%。首版和最终数据分别保留，二者属于两次独立测量。

tracemalloc 的大状态峰值约为：开启快照 27.4583 MiB、关闭快照 3.1872 MiB，两版在显示精度下相同；唯一名称查询缓存均保留 8192 项。峰值由状态复制主导；handler 仍新增三个运行字段，链 token 新增一个引用字段，等待时才创建完成 Future。

完整配对数据及原始轮次：[最终 ABBA](data/2026-12-13-handler-drain/runtime-final-abba.json)、[首版 ABBA](data/2026-12-13-handler-drain/runtime-abba.json)。

## 标准 13 组 Graph 性能测试

以下是最终 after 的独立运行结果，包含新建图到全部调用完成的耗时，每组预热一次、测量三轮；不与上表不同规模的 Graph 对照直接比较，也不作为这 13 组负载相对 before 的变化率。整场 pytest 用时约 213.59 秒。

| 场景 | 调用数 × 节点数 | 背压 | 单轮中位数（s） | 调用吞吐（次/s） |
| --- | ---: | ---: | ---: | ---: |
| independent/chain | 1000 × 16 | 128 | 0.947 | 1056.3 |
| shared/chain | 1000 × 16 | 128 | 0.888 | 1126.7 |
| independent/parallel | 1000 × 16 | 128 | 0.399 | 2508.3 |
| shared/parallel | 1000 × 16 | 128 | 0.316 | 3160.5 |
| independent/chain | 3000 × 32 | 128 | 6.895 | 435.1 |
| shared/chain | 3000 × 32 | 128 | 6.353 | 472.2 |
| independent/parallel | 3000 × 32 | 128 | 3.264 | 919.2 |
| shared/parallel | 3000 × 32 | 128 | 2.906 | 1032.5 |
| shared/chain/sleep-1ms | 1000 × 16 | 128 | 0.892 | 1121.1 |
| shared/chain/sleep-1ms | 3000 × 32 | 128 | 6.301 | 476.1 |
| shared/chain/sleep-50ms | 8192 × 4 | 128 | 15.413 | 531.5 |
| shared/chain/sleep-50ms | 8192 × 4 | 512 | 5.081 | 1612.4 |
| shared/chain/sleep-50ms | 8192 × 4 | 1024 | 3.295 | 2486.2 |

原始指标、延迟和逐轮数据见 [Graph JSON](data/2026-12-13-handler-drain/graph-performance.json)。运行时同时更新本地 `test-results/README.md`；该目录不纳入 Git，归档以本页和 JSON 为准。

## 复现

在仓库根目录、已安装开发依赖的环境执行。以下示例从提交和归档补丁重建两版，不使用之后可能变化的工作区源码：

```bash
apixis_repo_root="$PWD"
apixis_before_root=$(mktemp -d /tmp/apixis-drain-before.XXXXXX)
apixis_after_root=$(mktemp -d /tmp/apixis-drain-after.XXXXXX)
git archive 67f48ea src | tar -x -C "$apixis_before_root"
git archive 67f48ea | tar -x -C "$apixis_after_root"
gzip -dc "$apixis_repo_root/docs/testing/performance/data/2026-12-13-handler-drain/final-implementation.patch.gz" | git -C "$apixis_after_root" apply
"$apixis_repo_root/.venv/bin/python" "$apixis_after_root/scripts/benchmark_runtime.py" \
  --baseline-source "$apixis_before_root/src" \
  --output /tmp/apixis-drain-runtime.json --repeats 5
```

运行默认测试及专项（在重建后的目录执行，使用已安装开发依赖的 Python，并设置源码优先）：

```bash
cd "$apixis_after_root"
PYTHONPATH=src "$apixis_repo_root/.venv/bin/python" -m pytest -q
PYTHONPATH=src:docs/testing/performance/data/2026-11-20-lifecycle \
  "$apixis_repo_root/.venv/bin/python" -m pytest -p eager_plugin --asyncio-debug -q \
  tests/core/event/test_async_unsubscription.py tests/core/event/test_close_core.py \
  tests/core/event/test_cancellation.py tests/core/event/test_instance_subscription.py \
  tests/integration/event/test_backpressure_boundaries.py tests/integration/graph
PYTHONPATH=src "$apixis_repo_root/.venv/bin/python" -m pytest tests/performance \
  --run-performance --graph-repeats 3 --graph-timeout 180 \
  --graph-report /tmp/apixis-drain-graph.json -q
```

归档补丁：[首版运行时与驱动](data/2026-12-13-handler-drain/initial-implementation.patch.gz)、[最终实现、驱动与测试](data/2026-12-13-handler-drain/final-implementation.patch.gz)。原始 JSON 的 UTC 时间保留原样；本页按 Asia/Shanghai 标记日期。

[性能入口](README.md) · [测试指南](../README.md)
