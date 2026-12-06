# Dataclass 状态验证与性能测量（历史）

记录日期：2026-12-06。本报告记录当时的实验实现，dataclass 运行时状态支持已移除；当前契约和完整示例见[状态类型](../usage/graph/state.md#状态类型)。测试数量和性能数据只适用于下述历史源码，不代表当前工作区。

## 验证范围

当时新增的 `tests/core/graph/test_dataclass_state.py`（现已移除）初版包含 45 项测试覆盖普通和 slots dataclass、继承存储、嵌套对象、初始化次数、字段更新限制、并发合并和冲突、KeepRef 别名、快照恢复、abort、取消、超时及 stream。frozen dataclass 在 schema 编译、输入和恢复边界拒绝。字典与 dataclass 可在同一张图中分别调用。

该历史阶段的执行结果：默认完整测试 1,674 项通过；Ruff 与 diff 空白检查通过；使用缓存中的 setuptools/wheel 构建 sdist 和 wheel 成功。功能测试不设置硬件相关性能阈值。

以下测试命令仅适用于恢复该历史源码和测试后的仓库，不能在当前工作区复现：

```bash
uv run --no-sync pytest tests/core/graph/test_dataclass_state.py -q
uv run --no-sync pytest -q
uv run --no-sync ruff check .
```

## 执行耗时

基线为 `fc252fcb49a5a8de83b83049b6206a0d90ffd119`；after 为当时未提交的 Graph 实现。两份 Graph 源码和同一驱动的 SHA256、Python、平台、参数及原始轮次见[测量 JSON](performance/data/2026-12-06-dataclass-state.json)。after 的 Graph 源码指纹为 `587e8d91061016ac5c7af546a2fdd2a500b61cb20af8afc1cff5d12c04b9caf0`。

Python 3.12.12，macOS arm64。同一机器按 before → after → after → before 启动独立进程。每个场景复用一张图，串行执行 160 次调用，每次执行 8 个立即返回的节点；预热一轮、测量五轮，分别启用和关闭自动快照。状态包含一个计数器、AutoMerge 列表和 KeepRef 列表，dataclass 使用 slots。

计时包含输入实例创建、图执行、结果复制及每次结果检查，不包含建图、状态类型定义和图分解。表中耗时先取进程内五轮中位数，再取两个进程的中位数，单位为微秒/调用。

| 自动快照 | 修改前 dict | 修改后 dict | dict 变化 | 修改后 dataclass | dataclass 相对修改后 dict |
| --- | ---: | ---: | ---: | ---: | ---: |
| 关闭 | 751.69 | 749.72 | -0.26% | 770.40 | +2.76% |
| 开启 | 773.21 | 765.99 | -0.93% | 828.14 | +8.11% |

本次小状态负载未观察到 dict 路径明显回退；小于 1% 的差异不能作为性能提升结论。dataclass 的额外耗时包含实例、属性复制以及快照开销。该结果不代表大状态、复杂对象或并发业务负载。

历史驱动已原样保存在性能数据目录，SHA256 与测量 JSON 一致。以下命令要求先准备基线与指纹匹配的历史 after 源码；当前源码只接受字典，不能用于 dataclass 历史对照：

```bash
PYTHONPATH=/tmp/apixis-before/src uv run --no-sync python docs/testing/performance/data/2026-12-06-graph-refactor/benchmark_graph_state.py --state dict
PYTHONPATH=/tmp/apixis-historical-after/src uv run --no-sync python docs/testing/performance/data/2026-12-06-graph-refactor/benchmark_graph_state.py --state both
```

`/tmp/apixis-before/src` 和 `/tmp/apixis-historical-after/src` 分别表示事先准备的基线与历史 after 源码目录。脚本输出 JSON，保存后可对照源码与驱动指纹；应按上述交替顺序重复独立进程，不同时运行其他测试。可通过 `--fields 1024` 增加不参与更新的整数状态字段，或调整 `--invocations`、`--steps`、`--repeats`；这些变更属于新负载，不能直接与上表比较。

当前字典状态可在仓库根目录运行 `uv run --no-sync python scripts/benchmark_graph_state.py`。它不再提供 dataclass 对照，输出属于新的源码与驱动指纹。
