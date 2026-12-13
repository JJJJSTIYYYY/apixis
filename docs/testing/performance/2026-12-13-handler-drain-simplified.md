# 引用计数集中到事件循环后的验证与复测

日期：2026-12-13（Asia/Shanghai）。本页记录对上一版冻结引用计数实现的进一步简化。上一版的 28 场景与标准 13 组 Graph 结果仍保留在[原报告](2026-12-13-handler-drain.md)，不能替代本页版本的测量。

## 实现范围

消费者在捕获完整处理链后、等待许可前同步逐项加引用。`_dispatch_event()` 的 `finally` 在前台执行及取消通知结束后统一减引用，再清空自己持有的链快照。Task 完成回调接收同一份快照：协程尚未启动就被取消，或未进入该 finally 时，回调归还剩余引用；正常释放后快照为空，不重复减计数。创建失败和关闭丢弃 pending 的出口也归还引用。后台额外计数仍在创建前增加、完成回调中减少。

`HandlerChainToken` 移除了 handlers 字段和 release_handlers 方法，文件已恢复到基线的许可管理实现；后台新增的 ContextVar 与调用上下文检查已移除。异步注销的等待范围保持为目标处理器的框架托管执行。调用者应避免直接或通过所等待的子任务注销自身；无完成依赖的其他处理器可以被注销。公开边界见[使用说明](../../usage/event/handlers.md#异步注销与资源释放)。

## 验证与基线

- 默认完整测试：1781 passed；eager 插件与 asyncio debug 专项：646 passed。
- 新增异步注销用例仍覆盖默认/eager 两种调度；原上下文拒绝用例改为验证 handler 及其子任务可以注销无完成依赖的其他处理器。
- 未启动取消、创建失败、停止后 pending 恢复/丢弃、取消通知、后台晚创建、重试、并发等待、图对象与 waiter 释放检查均通过。Ruff、差异空白、文档链接及完整示例检查通过。
- before 为上一版冻结源码，通过父目录的 final-implementation.patch.gz 从 67f48ea 重建。after 为本轮简化源码，通过本目录 implementation.patch.gz 从相同提交重建。
- 已实际应用 after 补丁重建源码并核对指纹。
- before 源码 SHA-256：`85bffd3a29126daef2768909c91124747b6d724ea2a998f58d66a8e5f33a81dd`。
- after 源码 SHA-256：`3da984b7a13e8ec8eea2454acaa7cd7b41083a8aa9f39cc240a3476d6660d538`。
- 驱动 SHA-256：`551a94469cb7e2920da8aa5f46d2be078b55196b6352f31cbff926d8d74aa1cf`。
- Python：3.12.12 (main, Oct 28 2025, 11:52:25) [Clang 20.1.4 ]；平台：macOS-27.2.1-arm64-arm-64bit；asyncio debug 关闭、GC 启用，普通日志与事件派发打印关闭。

源码指纹算法与原报告相同，排除版本文件。完整文件哈希见 [manifest](data/2026-12-13-handler-drain/simplified/manifest.json)。

## 8 场景 ABBA 对照

四个独立进程按 before → after → after → before 执行，每场景预热一次，每个进程测量 5 轮；每版每场景共 10 个样本。下表为耗时中位数，变化按 after / before - 1 计算，负数表示耗时降低。规模与驱动一致，8 场景全部配对，结果及清理断言通过。未固定 CPU 核心或频率，较小变化不据此认定为稳定加速或回退。

事件每轮 16384 件；fanout 每件事件执行 16/64 个立即返回的前台处理器；后台场景每件事件创建并等待 16 个短任务；图场景为 512 次调用、每次 16 个节点。前台容量为 128，固定名称请求响应每轮 2048 次。

| 场景 | before（ms） | after（ms） | 耗时变化 |
| --- | ---: | ---: | ---: |
| `graph/shared-chain` | 439.859 | 444.273 | +1.00% |
| `graph/shared-parallel` | 146.461 | 145.761 | -0.48% |
| `event/cached-pipe` | 109.865 | 108.656 | -1.10% |
| `event/global-post` | 110.977 | 110.220 | -0.68% |
| `event/request-reply` | 180.791 | 185.249 | +2.47% |
| `event/fanout-16` | 212.179 | 210.013 | -1.02% |
| `event/fanout-64` | 522.589 | 521.154 | -0.27% |
| `event/background-16` | 864.959 | 807.955 | -6.59% |

本轮相对上一版，后台短回调场景耗时降低 6.59%；其余场景在 -1.10%～+2.47% 之间，其中请求响应增加 2.47%。本次没有重新测量最初不含引用计数的提交，因此不将两次独立测量的百分比串乘为相对最初版本的结果。

原始轮次与各 worker 数据：[ABBA JSON](data/2026-12-13-handler-drain/simplified/runtime-abba.json)。归档补丁：[本轮源码、驱动与测试](data/2026-12-13-handler-drain/simplified/implementation.patch.gz)。

## 复现

在仓库根目录、已安装开发依赖的环境执行：

```bash
apixis_repo_root="$PWD"
apixis_before_root=$(mktemp -d /tmp/apixis-drain-before.XXXXXX)
apixis_after_root=$(mktemp -d /tmp/apixis-drain-after.XXXXXX)
git archive 67f48ea | tar -x -C "$apixis_before_root"
git archive 67f48ea | tar -x -C "$apixis_after_root"
gzip -dc "$apixis_repo_root/docs/testing/performance/data/2026-12-13-handler-drain/final-implementation.patch.gz" | git -C "$apixis_before_root" apply
gzip -dc "$apixis_repo_root/docs/testing/performance/data/2026-12-13-handler-drain/simplified/implementation.patch.gz" | git -C "$apixis_after_root" apply
"$apixis_repo_root/.venv/bin/python" "$apixis_after_root/scripts/benchmark_runtime.py" \
  --baseline-source "$apixis_before_root/src" --output /tmp/apixis-drain-simplified.json \
  --repeats 5 --scenario event/cached-pipe --scenario event/global-post \
  --scenario event/request-reply --scenario event/fanout-16 \
  --scenario event/fanout-64 --scenario event/background-16 \
  --scenario graph/shared-chain --scenario graph/shared-parallel
```

默认测试及 eager 专项使用[原报告](2026-12-13-handler-drain.md#复现)中的命令，在本页重建的 after 目录执行，并使用 `PYTHONPATH=src` 优先导入重建源码。

[性能入口](README.md) · [测试指南](../README.md)
