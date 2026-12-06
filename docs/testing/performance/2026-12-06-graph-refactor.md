# Graph 设计简化与性能验证（历史）

记录日期：2026-12-06。本报告记录下述指纹对应的历史实现，当时节点直接接收 dict 或可变 dataclass，并重构了内部命令应用、节点执行及 namespace 清理。当前实现已移除 dataclass 状态支持，公开 apply_command 已收敛为单条 Command；测试数量、构建和性能结果均不代表当前工作区。

## 修改与行为边界

- 内部统一使用每个来源节点一组 Command；公开 `apply_command()` 负责单节点参数适配。运行路径直接提交已分组结果，不重复进入公开接纳流程。
- `Node.execute()` 直接调用、等待和规范化原始函数；移除每个函数的异步闭包和配置记录的 execute 转发。
- 图内名称和超时使用不可变配置记录，编译复用已有记录，节点资源继续共享。
- namespace 工具只维护注册表；替换旧图和清理资源由 NodeGraph 编排，移除相互调用和控制递归清理的布尔参数。
- 状态更新函数集中处理字段访问、AutoMerge、Reset 和冲突；一份字段到来源节点位置的映射替代原来的两级字段集合。

保留 dataclass 类型、KeepRef、快照隔离、来源分组、单元素列表目标形态、插件观察的终止事件、GraphContext 现有可修改边界及 Task/gather 的取消与背压语义。无效结果外形仍拒绝整批提交；后续 command 的字段或路由错误保留此前写入。core 关闭检查保留在提交边界。

设计说明见[图执行与状态设计](../../development/graph-runtime.md)。

## 正确性验证

| 验证 | 结果 |
| --- | --- |
| 全量 asyncio debug | 1,690 项通过 |
| Graph 组件及集成测试，eager task factory + asyncio debug | 674 项通过 |
| 自定义节点失败顺序及关闭竞态新增回归 | 13 项，包含于上述测试 |
| Ruff、diff 空白检查、受影响文档的本地链接和锚点 | 通过 |
| sdist/wheel 构建及从 wheel 执行 dataclass、合并与引用契约 | 通过 |

命令均在仓库根目录执行，先安装开发依赖：

```bash
uv sync --extra dev --locked
uv run --no-sync pytest --asyncio-debug -q
PYTHONPATH=docs/testing/performance/data/2026-11-20-lifecycle \
  uv run --no-sync pytest -p eager_plugin --asyncio-debug \
  tests/core/graph tests/integration/graph -q
uv run --no-sync ruff check .
git diff --check
```

## 测量基线与方法

before 是首次 dataclass 支持完成后的工作区，after 是本轮重构后的工作区；均以 Graph 源码 SHA256 为准。before 源码以归档保存，可在原 Git 基线上恢复；after 为本报告对应的源码。原始轮次、驱动、源码归档及文件校验值见[数据目录](data/2026-12-06-graph-refactor/manifest.json)。

| 源码 | Graph 源码 SHA256 |
| --- | --- |
| before | `587e8d91061016ac5c7af546a2fdd2a500b61cb20af8afc1cff5d12c04b9caf0` |
| after | `b4023416a2e9cc1b1c1b0c26956a1222c8845fc62554b817981af8bba189d41a` |

Python 3.12.12，macOS arm64。按 before → after → after → before 启动独立进程，使用同一驱动和参数；最终测量期间不同时运行其他测试或基准。各场景预热一轮、测量七轮；先取进程内中位数，再取同源码两个进程的中位数。脚本和 Graph 源码指纹记录在每个进程的结果中。

## 注册编译及节点调用

每轮构建 256 张图，每张图注册 8 个同步节点；计时包含注册和编译，分解和断言不计时。节点调用场景每轮执行预先创建的 Node 100,000 次，结果检查不计时。每轮开始前主动 GC，自动 GC 保持开启。

| 场景 | before | after | 耗时变化 |
| --- | ---: | ---: | ---: |
| 注册编译 8 节点图，微秒/图 | 31.503 | 20.617 | -34.55% |
| 同步 Node.execute，纳秒/次 | 585.491 | 497.725 | -14.99% |
| 异步 Node.execute，纳秒/次 | 511.178 | 418.802 | -18.07% |

这是局部开销的微基准，不能当作完整图调用的提速比例。原始数据见[node-dispatch.json](data/2026-12-06-graph-refactor/node-dispatch.json)。

## 完整图执行

每轮串行调用同一张图 320 次，每次执行 8 个立即返回的节点。状态包含计数器、AutoMerge 列表和 KeepRef 列表；dataclass 使用 slots。分别启用和关闭自动快照。计时包含输入创建、图执行、输出复制和逐次结果检查，不包含建图与分解。

| 状态 | 自动快照 | before，微秒/调用 | after，微秒/调用 | 耗时变化 |
| --- | --- | ---: | ---: | ---: |
| dict | 关闭 | 751.43 | 739.56 | -1.58% |
| dict | 开启 | 771.51 | 765.33 | -0.80% |
| dataclass | 关闭 | 778.16 | 764.24 | -1.79% |
| dataclass | 开启 | 828.60 | 824.22 | -0.53% |

完整调用耗时小幅下降，尚不足以推断所有业务负载都会稳定提速。框架事件调度、状态深拷贝及快照仍占用主要时间；本轮可明确观察到的收益集中在注册编译与节点调用开销。原始数据见[execution.json](data/2026-12-06-graph-refactor/execution.json)。

## 复现性能测量

恢复本报告的 before Graph 到独立基线目录：

```bash
apixis_before_root=$(mktemp -d /tmp/apixis-graph-before.XXXXXX)
git archive fc252fcb49a5a8de83b83049b6206a0d90ffd119 src | tar -x -C "$apixis_before_root"
tar -xzf docs/testing/performance/data/2026-12-06-graph-refactor/before-graph.tar.gz \
  -C "$apixis_before_root"
```

以下命令只用于历史复现：先将 `apixis_after_root` 设置为匹配 after 指纹的历史源码目录。使用原样归档的同一驱动测量两份历史源码，并按上述交替顺序重复独立进程、保存 JSON：

```bash
PYTHONPATH="$apixis_before_root/src" uv run --no-sync python docs/testing/performance/data/2026-12-06-graph-refactor/benchmark_graph_state.py \
  --state both --invocations 320 --repeats 7
PYTHONPATH="$apixis_after_root/src" uv run --no-sync python docs/testing/performance/data/2026-12-06-graph-refactor/benchmark_graph_state.py \
  --state both --invocations 320 --repeats 7

PYTHONPATH="$apixis_before_root/src" uv run --no-sync python \
  docs/testing/performance/data/2026-12-06-graph-refactor/benchmark_node_dispatch.py
PYTHONPATH="$apixis_after_root/src" uv run --no-sync python \
  docs/testing/performance/data/2026-12-06-graph-refactor/benchmark_node_dispatch.py
```

当前字典测量入口为 `scripts/benchmark_graph_state.py`，不再提供 `--state` 参数。新工作区的测量应作为新的源码与负载记录解释。历史 manifest 中的驱动路径为测量时位置，归档副本与其 SHA256 一致。此前的[dataclass 初次支持测量](../dataclass-state.md)属于另一组源码和负载，不能与本报告直接混算。
