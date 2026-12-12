# 全量优化检查报告

检查日期：2026-12-13。源码基线：`b0241e3172caeedf828b8b686338b93055474412`。

初始检查覆盖全部 46 个 Python 模块，以及测试、配置、构建和 CI。初始检查与临时原型未修改运行时代码；后续按文中保留的“评审建议”完成 O2、O4、普通链缓存类型和 CI 超时的修改，其余项目保留当前行为。初始测量按上述基线解释，后续验证另列。已有回归和补充场景未观察到新的死锁路径，测试通过不代表所有任务交错都已验证。

## 结论与处理顺序

本轮评审决定实施 O2、O4，收窄普通链缓存类型，并增加 CI 超时。F1 的部分结果跟随 waiter 生命周期，O1 的空结果缓存、O3 的图 ID 与查询方式，以及 binding 捕获均保留当前实现。F1 不再列为需要修复的资源释放缺陷；O1 的维护成本测量保留为设计取舍记录。

| 编号 | 内容 | 主要触发条件 | 当前状态 |
| --- | --- | --- | --- |
| F1 | 等待器终止后保留部分事件载荷 | 多事件等待只收到部分结果，应用继续持有 waiter | 已评审，按 waiter 生命周期保留 |
| O1 | 通配等待监听变更的缓存维护成本 | 等待缓存中有大量事件名，并频繁增删通配等待监听 | 已评审，保留当前实现 |
| O2 | 单节点执行承担完整 gather 开销 | 大量轻量串行节点 | 已实现单任务直接等待 |
| O3 | graph ID 查询 namespace 线性遍历 | 大量图并存，频繁查询 namespace 或中断 | 已评审，成本大于收益，保留当前实现 |
| O4 | 分组注销反复搜索和移动优先级列表 | 同一优先级桶中批量移除大量 handler | 已实现分组批量注销 |

## 环境与证据

- Python：3.12.12；平台：macOS 27.2.1，arm64。
- 测量使用的事件配置：队列容量 65536，前台派发上限 128，路由缓存容量 8192，最多保留 16 个快照，逐事件输出关闭。未配置应用日志回调。
- 优化探针的源码指纹：`d1e492f4d7865dcbf73ddebd4166d0e1a76430ff8aed847fe83ec4174a756421`。
- 优化探针的驱动指纹：`14d46bd1fb4cb4c9928f694c6290f779af5905bc2ece29e4b3b46e33990bbfd3`。

源码指纹由排序后的 `apixis` 包内 Python 文件相对路径和内容计算 SHA-256，排除 `_version.py`。缓存审计工具使用自己的指纹算法，其结果不能直接与上述指纹作相等比较。

原始材料保存在 [data/2026-12-13](data/2026-12-13/)：

| 文件 | 用途 |
| --- | --- |
| [apixis_optimization_probe.py](data/2026-12-13/apixis_optimization_probe.py) | 载荷留存复现、规模测量和单任务汇合原型 |
| [optimization-probe.json](data/2026-12-13/apixis-2026-12-13-optimization-probe.json) | 原始计时样本、中位数及资源留存结果 |
| [apixis_single_gather_plugin.py](data/2026-12-13/apixis_single_gather_plugin.py) | 在独立 pytest 进程内安装单任务汇合原型 |
| [cache-audit.json](data/2026-12-13/apixis-2026-12-13-cache-audit.json) | 现有缓存审计工具的输出 |
| [graph_id_numeric_probe.py](data/2026-12-13/graph_id_numeric_probe.py) | O3 同场景下字符串 ID 与两种整数 ID 的交错对照测量 |
| [graph-id-numeric.json](data/2026-12-13/graph-id-numeric.json) | O3 数值 ID 对照的逐进程原始样本、汇总和指纹 |
| [review_fixes_probe.py](data/2026-12-13/review_fixes_probe.py) | 评审落实后与基线源码的 ABBA 对照驱动 |
| [review-fixes.json](data/2026-12-13/review-fixes.json) | 评审落实后的前后对照样本、汇总和源码指纹 |
| [review-fixes-cache-audit.json](data/2026-12-13/review-fixes-cache-audit.json) | 评审落实后的缓存审计输出 |

探针依赖内部接口，是此基线的审查材料，不作为公开 API 使用示例。所有耗时均为本机测量，不设跨硬件性能阈值。

## F1：等待器部分结果的生命周期（设计取舍，已评审）

位置：[waiter.py 的结果收集](../../src/apixis/core/event/subscription/waiter.py#L154)、[终态清理](../../src/apixis/core/event/subscription/waiter.py#L232)。

复现过程：

1. 创建等待 `partial.ready` 和 `never.ready` 两个事件的 waiter。
2. 通过公开发布接口发送第一个事件，携带一个含 4 MiB `bytearray` 的对象。
3. 分别通过主动关闭、超时、core 关闭结束等待；移除发布方引用并执行垃圾回收。
4. 使用弱引用检查载荷是否仍存活，再删除 waiter 并重新检查。

三条终止路径的结果相同：waiter 已终止，载荷仍存活；删除 waiter 后载荷才释放。

原因是 `_events` 保存了已收集的 `ApixEvent`，清理路径只移除监听、registry 引用和定时器。未成功完成的收集没有返回部分结果，但其内部字典仍间接持有事件载荷。

影响取决于应用持有 waiter 的时间及载荷大小。应用保存 waiter 用于后续状态或结果读取时，会额外保留这些载荷；释放 waiter 后对象可以正常回收，本次没有观察到脱离 waiter 生命周期的永久泄漏。

初始检查曾建议终态时清理部分收集数据。评审确认，这些部分结果跟随 waiter 对象的生命周期，框架无法假设这些结果是否仍对业务有效；因此保留当前数据，不按 Future 的终态主动清空 `_events`。监听、registry 引用和定时器仍按已有终态流程释放。

**评审建议：waiter 保存的部分结果跟随 waiter 生命周期，框架无法假设收到的部分结果是否仍对业务有效**

## O1：通配等待监听变更的缓存维护成本（设计取舍，已评审）

位置：[等待监听查询入口](../../src/apixis/core/event/handler_registry/registry.py#L403)、[等待路由缓存的构建](../../src/apixis/core/event/handler_registry/waiter_cache.py#L104)、[等待路由缓存的失效处理](../../src/apixis/core/event/handler_registry/waiter_cache.py#L54)。

这里的“等待缓存”指 `WaiterHandlerCache._chains`。这张路由缓存以具体事件名作为键，以该事件名当前匹配到的两组等待监听作为值，分别对应 received 和 processed 两个观察点。值 `([], [])` 表示该事件名当前没有匹配到任何等待监听；缓存保存的是监听查询结果，不保存事件载荷。

缓存空结果有明确用途：当同名事件再次到来，且该缓存条目仍然有效时，框架可以直接返回两组空监听列表。缓存命中的字典查询为平均 O(1)，能够避免再次匹配已注册的通配等待监听。缓存未命中时，框架通过索引定位精确等待监听，并遍历已注册的通配等待监听。这张缓存只负责等待监听，普通订阅 handler 使用独立的路由缓存。

通配等待监听的注册和注销会改变部分事件名的匹配结果，框架需要失效受影响的缓存条目。当前实现为定位这些条目，会检查缓存中的全部事件名，并保留仍然有效的缓存结果。这是查询收益与缓存维护成本之间的设计取舍，不能仅因缓存保存了空结果或存在全表检查就认定需要修改。

以下按完整的业务操作顺序说明空匹配结果如何产生，以及同一批缓存条目如何被反复检查。示例中的等待器均不设置排除模式：

1. 应用创建等待器 A，等待精确事件名 `anchor`。应用一直没有发布 `anchor` 事件，也没有关闭等待器 A，因此等待器 A 的监听保持注册状态。
2. 应用依次发布 `unrelated.0`、`unrelated.1` 等不同名称的事件。事件消费者为每个已出队事件查询等待监听；由于等待器 A 的监听仍然存在，注册表会调用等待路由缓存的查询方法。这些事件名都不匹配 `anchor`，查询方法得到两组空监听列表，并把每个查询结果写入 `_chains`。
3. 应用发布 8192 个不同名称的上述事件后，等待路由缓存包含 `unrelated.0 → ([], [])`、`unrelated.1 → ([], [])` 等 8192 个条目。这些条目就是“空匹配结果”。
4. 应用创建等待器 B，等待通配模式 `response.0.*`。新监听可能改变某些事件名的查询结果，因此缓存需要删除被新监听影响的条目。当前失效方法会逐个检查 `_chains` 中的 8192 个事件名，判断这些事件名是否匹配 `response.0.*`。示例中的 8192 个事件名都不匹配，所以本次注册操作检查了全部条目，但没有删除任何一个条目。
5. 应用关闭等待器 B。注册表正常移除等待器 B 的监听；由于等待器 A 的监听仍然存在，等待缓存不会走“最后一个监听已移除，清空整张缓存”的分支。缓存失效方法再次检查这 8192 个事件名；这些事件名仍不匹配 `response.0.*`，所以本次注销操作也没有删除这些条目。
6. 应用继续创建并关闭等待 `response.1.*`、`response.2.*` 等模式的其他等待器。每个新等待器的注册和注销，都会再次检查先前保留下来的这 8192 个缓存条目。原文中的“后续变更”具体指这些通配等待监听的注册和注销操作。

“无关事件名不会被删除”只表示：某次通配监听变更不会删除不受该监听影响的缓存条目。例如，`response.0.*` 的注册和注销不会删除 `unrelated.0` 的缓存条目。这些条目仍可能因容量淘汰、其他匹配监听的变更、最后一个监听移除或 core 清理而被删除；等待路由缓存有容量上限。

测量按上述顺序保留一个精确等待器，并实际发布不同名称的无关瞬态事件来构建等待路由缓存。随后分别对不同精确名称或不匹配的通配模式连续注册并关闭等待器；每种规模测量 5 轮，每轮 50 对操作。构建缓存所需的事件发布与派发不计入注册/注销的计时。

| 缓存事件名数 | 精确等待器，50 对操作 | 通配等待器，50 对操作 |
| ---: | ---: | ---: |
| 0 | 0.196 ms | 0.194 ms |
| 1024 | 0.219 ms | 24.390 ms |
| 8192 | 0.228 ms | 200.164 ms |

精确监听的注册和注销可以直接定位对应的缓存键；通配监听的注册和注销则各自遍历已有等待路由缓存。在 8192 个缓存条目全部不匹配新增通配模式的测量中，50 对注册/注销操作约进行 `8192 × 50 × 2 = 819200` 次缓存事件名匹配。这些遍历同步执行，连续操作会占用事件循环时间。

上述探针只计时监听注册和注销，连续操作期间没有再次发布原先的事件，因此没有计入空结果缓存对后续重复事件的加速收益。现有数据只能证明这种操作顺序下的缓存维护成本，不能证明减少空结果缓存或更改失效策略能改善完整业务负载。

此前将 O1 列为优先优化项，并建议“先减少没有实际收益的空匹配缓存”，结论过强，现予撤回。O1 保留为缓存维护成本记录；当前没有证据要求修改空结果缓存策略。

本探针也确认：完全没有等待器时，查询不会调用等待缓存，且不会积累空等待链。

如后续实际负载显示通配等待监听变更影响响应时间，再对照测量完整业务周期：覆盖稳定监听下大量重复事件、频繁变更监听、不同事件名重复率和不同通配监听数量，同时记录缓存命中率、完整运行耗时及事件循环延迟。只有替代策略在目标负载下取得整体收益，并保留监听匹配及已捕获处理链的契约，才足以支持优化决定。

**评审建议：保留当前实现**

## O2：单节点执行承担完整 gather 开销

位置：[BaseNode._gather_tasks_in_order](../../src/apixis/core/graph/node.py#L90)、[图节点任务创建与汇合](../../src/apixis/core/graph/node_graph.py#L556)。

基线版本即使批次只有一个节点，也通过 `asyncio.gather` 等待其 Task，产生额外的 Future 和回调调度。初始临时原型保留节点 Task，对单任务直接等待；记录并核对调用任务的取消次数，异常路径仍等待清理，多任务继续使用原实现。

测量使用同一个图，1000 次顺序调用，每次执行 8 个立即返回的串行节点。状态仅含计数字段。开启和关闭快照分别按 `original/direct/direct/original/original/direct/direct/original` 顺序执行，每轮预热 20 次调用，得到每种实现 4 个计时样本。

| 快照策略 | 当前实现中位数 | 原型中位数 | 耗时减少 |
| --- | ---: | ---: | ---: |
| 关闭快照 | 704.481 ms | 583.464 ms | 17.2% |
| 开启快照 | 710.527 ms | 593.055 ms | 16.5% |

初始临时原型通过 832 项 eager 图执行及背压相关测试。该结果只对应初始原型，不证明所有取消交错都等价。单任务等待不能只删除 gather 而忽略取消传播，尤其要核对节点吞掉取消、调用方重复取消、超时和派发许可恢复。

后续验收应补充默认调度、并发调用、较大状态及实际等待节点的对照，分别报告收益和回退。当前数字不能外推为所有图执行场景均加速约 17%。

**评审建议：批次只有一个节点时直接等待**

落实：生产实现已在共用汇合方法中增加单 Task 直接等待分支，节点仍在独立 Task 中执行。调用方在本次等待中收到的取消，即使被节点吞掉，仍会传播；调用方以前已经处理过的取消不会重新触发。多 Task 继续通过 gather 汇合，异常时仍取消并等待未结束任务。

## O3：graph ID 查询 namespace 线性遍历

位置：[get_graph_namespace](../../src/apixis/core/graph/utils/namespace.py#L21)。调用方包括 `get_current_namespace()` 和 `interrupt()`。

当前从 namespace 所有权表逐个比较 graph ID。探针创建不同数量的图，查询最后注册的图；每种规模测量 5 轮，每轮至少查询 1000 次，取单次耗时中位数。建图和分解不计入查询耗时。

| 注册图数量 | 单次查询耗时 |
| ---: | ---: |
| 1 | 0.116 μs |
| 100 | 2.428 μs |
| 1000 | 30.227 μs |
| 5000 | 131.496 μs |

这是接近遍历末端的查询成本，不能作为随机查询的平均值。少量图且不频繁查询时收益有限。

初始检查曾建议维护 graph ID 反向索引。评审结合数值 ID 的补充测量后，决定保留当前字符串 ID 和线性查询，不增加反向索引或修改 ID 分配方式。

### 补充测量：将 graph ID 改为整数

本次补充测量保留 O3 原探针的图数量、查询最后注册图的目标，以及 `get_graph_namespace()` 的线性遍历实现，仅在独立测量进程中临时替换图对象的 `_graph_id` 值。三种表示分别为：

- 字符串：图对象原有的 `uuid4().hex`，长度为 32 个十六进制字符。
- UUID 整数：使用 `int(原字符串 ID, 16)` 表示同一个 UUID 数值，保留原有 UUID 的取值范围。
- 递增整数：从 1000000 开始连续分配，避免使用 Python 的小整数缓存。该方案也改变了 ID 的分配方式，应与 UUID 整数分开解读。

每个进程在同一组真实图对象上轮换三种表示，恢复原 ID 后才分解图。每个规模按三种表示的全部六种排列交错测量，每次计时前预热 50 次查询；共运行 3 个独立进程，每个规模、每种表示各取得 18 个样本。查询次数仍为 `max(1000, 100000 // 图数量)`。

下表使用这次对照中的字符串结果作为基准，所有时间均为单次查询耗时中位数。正降幅表示更快，负降幅表示更慢。

| 图数量 | 字符串 ID | UUID 整数 ID | 耗时降幅 | 递增整数 ID | 耗时降幅 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.116 μs | 0.117 μs | -0.9% | 0.117 μs | -1.2% |
| 100 | 2.449 μs | 2.463 μs | -0.6% | 2.350 μs | 4.0% |
| 1000 | 27.274 μs | 25.597 μs | 6.1% | 23.929 μs | 12.3% |
| 5000 | 133.888 μs | 126.495 μs | 5.5% | 119.268 μs | 10.9% |

在 1000 和 5000 个图的测量中，三个独立进程各自的耗时中位数都显示两种整数表示更快。少量图时，两种表示的差异很小，约 1% 的变化不足以支持稳定收益判断。

此测量表明：在这组查询末尾图的负载下，同值 UUID 整数带来约 5%–6% 的耗时减少，递增整数带来约 11%–12% 的耗时减少。查询仍逐个访问全部图，复杂度保持 O(图数量)。

计时包含原 O3 的查询和结果断言循环，排除 ID 的生成、转换、赋值、图构造、分解及预热。查询参数直接引用目标图的 ID 对象，与原探针一致。本次未测量完整图调用，也未迁移 GraphContext、快照等公开字符串 ID 契约，不能据此认定更换生产 ID 类型后的整体收益。

补充测量的源码指纹与报告基线一致。驱动指纹及逐进程样本见 [graph-id-numeric.json](data/2026-12-13/graph-id-numeric.json)；原 O3 的历史数据保留不变。

**评审建议：成本>收益，保留当前实现**

## O4：分组注销反复搜索和移动优先级列表

位置：[unregister_group](../../src/apixis/core/event/handler_registry/registry.py#L646)、[批量移除](../../src/apixis/core/event/handler_registry/registry.py#L593)。

基线版本的 group 索引已经避免查找不相关 handler，但批量移除仍逐个调用注销。对同一个优先级列表反复执行 `remove()`，需要重复搜索并移动剩余元素，整体可能呈平方级增长。

探针将全部 handler 注册到同一组和同一优先级，每个 handler 订阅独立精确事件名。每种规模测量 3 轮，仅计时分组注销，不包含注册和缓存预热。

| handler 数量 | 分组注销耗时中位数 |
| ---: | ---: |
| 1000 | 2.063 ms |
| 5000 | 36.016 ms |
| 20000 | 500.230 ms |

建议按受影响的优先级桶批量移除成员，减少重复搜索和列表移动，并复用既有索引与归属清理逻辑。该规模下的同步清理会影响事件循环响应；小规模分组不一定值得增加额外处理流程。

验收需覆盖混合优先级、只删除桶内部分成员、自动订阅对象归属、等待器归属及已捕获处理链，保持剩余 handler 的顺序。

**评审建议：加入批量注销**

落实：`unregister_group()` 固定调用时的组成员，共用 `_remove_handler_records()` 按受影响的优先级桶批量移除。整个桶被移除时直接删除桶，部分成员被移除时保留剩余成员的顺序。单项注销保留局部移除路径；自动订阅登记失败回滚复用批量清理方法。匹配索引、分组、自动订阅对象归属和等待监听归属仍由 registry 清理；按组移除等待监听仍不结束其 Future。

整组记录全部移除后才通知应用日志，日志回调可以查询到完成的移除状态，并重新注册同名处理器。已经捕获的派发链保持原来的成员和顺序。

## 低优先级清理与工程改进

- [节点 binding 捕获](../../src/apixis/core/graph/node.py#L130) 支持对已有 `_NodeBinding` 再覆盖 timeout，但当前调用方没有使用该组合。评审后保留该能力。 **评审建议：保留当前实现**
- [普通链缓存类型](../../src/apixis/core/event/handler_registry/registry.py#L54)与[注释](../../src/apixis/core/event/handler_registry/registry.py#L39)已对齐为只保存列表，空列表是有效结果；查询时保留 `get()` 返回 `None` 的缺失判断。 **评审建议：收窄类型声明**
- [CI 测试步骤](../../.github/workflows/test.yml#L30) 已增加测试 job 和步骤的超时，并通过 pytest 的 `faulthandler_timeout=60` 在长时间测试中输出线程堆栈。具体期限见[测试指南](../testing/README.md#正确性测试)。**评审建议：增加超时**

无界 stream 缓冲、后台 handler 没有独立并发上限，以及快照完整深拷贝，均属于已有资源或隔离契约。后续如需调整，应根据业务负载单独确定背压、发送和恢复语义。相关背景见[架构取舍](../development/README.md#当前取舍)和[历史审查](2026-11-22-full-code-review.md#鲁棒性边界与验证机制)。

## 初始检查的验证

下列结果来自初始检查会话中对上述基线的实际执行；评审落实后的结果另列，不能将初始结果视作修改后实现的验证。

| 验证 | 实现与运行方式 | 结果 |
| --- | --- | --- |
| 默认全量测试 | 原实现 | 1710 passed |
| 生命周期、取消、自动订阅与背压专项 | 原实现，eager + asyncio debug | 397 passed |
| 图性能冒烟 | 原实现，32 次调用、8 个节点、1 轮测量 | 13 passed |
| 图执行与背压专项 | 单任务汇合原型，eager | 832 passed |
| Ruff | 仓库检查 | 通过 |
| 缓存审计 | 13 个场景及 2 项既有缺陷检查 | 通过，既有缺陷未复现 |

测试范围存在重叠，不应将计数相加理解为互不重复的用例数。原型验证与原实现验证分别记录。

## 评审落实后的验证与测量

评审落实后的运行时源码指纹为 `8fd17e8f965f21ff0edae68dd330fdadd4008e687ba9a73059a50606532ea55b`，算法与初始优化探针一致。验证使用 Python 3.12.12，初始归档脚本与原始输出未改写。

| 验证 | 结果 |
| --- | --- |
| 默认全量测试 | 1717 passed，16.68 秒 |
| 图、分组、对象订阅、等待缓存、关闭、生命周期重试及背压专项，eager + asyncio debug | 1019 passed，78.01 秒 |
| 32 次调用、8 个节点、1 轮测量的性能冒烟 | 13 passed，2.86 秒 |
| 缓存审计 | 13 个场景通过，2 项既有缺陷未复现 |
| Ruff、差异空白、CI YAML 与超时参数检查 | 通过 |

新增 7 个用例通过节点执行和订阅接口验证：单任务及多任务分支吞掉取消后，调用方仍收到取消且先完成清理；以前已经处理过的取消不影响新执行；分组批量移除保持剩余成员和相对插入顺序；混合移除普通、对象和等待监听后，归属与等待器生命周期正确；应用日志回调观察到完整移除，并可以重新注册同名处理器。

前后对照使用同一驱动，在独立进程中按 before/after/after/before 顺序执行。before 使用 `git archive` 提取的初始源码，after 使用评审落实后的源码；每进程每场景测量 3 轮，每种实现共 6 个样本。源码和驱动指纹保存在 [review-fixes.json](data/2026-12-13/review-fixes.json)。

图场景沿用 1000 次顺序调用、每次 8 个轻量串行节点。分组场景沿用独立精确事件名、同一优先级桶，另测隔项删除一半组成员的场景；只计时注销过程。单项场景复用一个 handler，整批计时 50000 对注册/注销操作。下表为每批操作的耗时中位数，正降幅表示更快，负降幅表示更慢。

| 场景 | before | after | 耗时降幅 |
| --- | ---: | ---: | ---: |
| 1000 次图调用，关闭快照 | 719.425 ms | 586.189 ms | 18.5% |
| 1000 次图调用，开启快照 | 724.889 ms | 594.194 ms | 18.0% |
| 注册 1000 个 handler，注销全部 | 2.130 ms | 0.800 ms | 62.4% |
| 注册 5000 个 handler，注销全部 | 37.433 ms | 4.467 ms | 88.1% |
| 注册 20000 个 handler，注销全部 | 499.742 ms | 22.188 ms | 95.6% |
| 注册 1000 个 handler，注销一半 | 1.367 ms | 0.417 ms | 69.5% |
| 注册 5000 个 handler，注销一半 | 26.936 ms | 2.275 ms | 91.6% |
| 注册 20000 个 handler，注销一半 | 369.639 ms | 12.273 ms | 96.7% |
| 单项注册/注销，50000 对 | 110.948 ms | 115.291 ms | -3.9% |

单项注册/注销对照出现约 3.9% 的小幅耗时增加，折合每对操作约增加 0.087 μs。虽然单项移除没有引入优先级桶全表过滤，新的共用批量清理入口仍有额外调用和分支成本；本次没有逐项剖析增量来源，因此不声称单项操作无回退。图加速数字限于上述轻量节点，批量注销数字限于上述分组形态，不外推到所有业务负载。

CI 超时已通过本地配置解析检查，实际由 GitHub Actions 的步骤和 job 期限执行终止；本轮没有在远端故意挂起 job 来触发超时。

## 复现命令

在仓库根目录执行，使用安装了开发依赖的 `.venv`，Python 需支持 `asyncio.eager_task_factory`。应先检出上述源码基线，并核对配置与环境；较新源码上的结果应另存为新测量，不覆盖本目录的归档数据。

运行完整探针：

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src \
  .venv/bin/python docs/audits/data/2026-12-13/apixis_optimization_probe.py
```

归档驱动保留原样，输出固定写入 `/private/tmp/apixis-2026-12-13-optimization-probe.json`，同时打印各场景结果。驱动会在自己的独立进程内临时替换汇合方法，运行各场景并关闭 core。Linux 等没有 `/private/tmp` 的环境需要先提供该输出目录，或复制驱动后修改输出路径并记录新的驱动指纹。

单独复现 O3 的数值 ID 对照，结果写入新的临时文件：

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src \
  .venv/bin/python docs/audits/data/2026-12-13/graph_id_numeric_probe.py \
  --processes 3 --output /tmp/apixis-graph-id-numeric-recheck.json
```

原实现的默认测试、性能冒烟和缓存审计：

```bash
.venv/bin/python -m pytest -q
.venv/bin/python -m pytest tests/performance --run-performance \
  --graph-count 32 --graph-nodes 8 --graph-repeats 1 -q
.venv/bin/python scripts/audit_handler_chain_cache.py \
  --output /tmp/apixis-cache-audit-recheck.json
.venv/bin/python -m ruff check .
```

原实现的 eager/debug 专项：

```bash
PYTHONPATH=docs/testing/performance/data/2026-11-20-lifecycle \
  .venv/bin/python -m pytest -p eager_plugin --asyncio-debug -q \
  tests/core/event/test_instance_subscription.py \
  tests/core/event/test_close_core.py \
  tests/core/event/test_cancellation.py \
  tests/core/event/test_lifecycle_reentry.py \
  tests/integration/graph/test_graph_cancellation.py \
  tests/integration/graph/test_core_close.py \
  tests/integration/event/test_backpressure_boundaries.py
```

在独立 pytest 进程验证单任务汇合原型：

```bash
PYTHONPATH=docs/audits/data/2026-12-13:docs/testing/performance/data/2026-11-20-lifecycle \
  .venv/bin/python -m pytest -p apixis_single_gather_plugin -p eager_plugin -q \
  tests/core/graph tests/integration/graph \
  tests/integration/event/test_backpressure_boundaries.py
```

复现评审落实后的性能对照，在当前修改后的工作区运行：

```bash
apixis_review_baseline=$(mktemp -d /tmp/apixis-review-baseline.XXXXXX)
git archive b0241e3172caeedf828b8b686338b93055474412 src | tar -x -C "$apixis_review_baseline"
PYTHONDONTWRITEBYTECODE=1 \
  .venv/bin/python docs/audits/data/2026-12-13/review_fixes_probe.py \
  --baseline-source "$apixis_review_baseline/src" \
  --output /tmp/apixis-review-fixes-recheck.json
```

复现评审落实后的 eager/debug 专项，不加载初始原型插件：

```bash
PYTHONPATH=docs/testing/performance/data/2026-11-20-lifecycle \
  .venv/bin/python -m pytest -p eager_plugin --asyncio-debug -q \
  -o faulthandler_timeout=60 \
  tests/core/graph tests/integration/graph \
  tests/core/event/test_handler_groups.py \
  tests/core/event/test_instance_subscription.py \
  tests/core/event/test_waiter_handler_cache.py \
  tests/core/event/test_close_core.py \
  tests/core/event/test_lifecycle_reentry.py \
  tests/integration/event/test_backpressure_boundaries.py
```

[审查目录](README.md) · [测试指南](../testing/README.md)
