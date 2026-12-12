# 图执行与状态设计

图运行时把下一步执行表示为事件，把一次调用的完成状态保存在 GraphContext 中。节点、context 和事件系统各自拥有不同的生命周期，图层负责协调这些边界。

## 所属 core 与图资源

编译时 NodeGraph 捕获节点绑定、解析状态 schema、申请 namespace、注册分发 handler，并保存所属 core。每张图使用包含 graph ID 的分组，避免同一 namespace 被复用时混淆旧图和新图的订阅。

图通过公共订阅、发布、注销接口操作事件系统，通过保存的 core 查询状态和注册关闭完成回调。发布下一步前核对 core 身份；分解旧图时只在当前 core 仍是所属 core 的情况下注销，避免触及新 core 的同名注册。

namespace 管理拥有图的强引用，handler 和关闭回调也持有图引用，因此释放资源依赖显式 `decompose()`。`exist_ok=True` 替换 namespace 时先同步退役旧图；若新图后续注册失败，释放新资源，不恢复已退役的图。

退役由 NodeGraph 统一编排：中止运行中的 context、移除 core 关闭回调、注销 handler 分组，最后释放 namespace。namespace 工具只查询、登记和移除匹配所有者，不调用图的生命周期方法。这样替换和清理没有图与注册表互相调用的路径。

## 节点配置与执行

注册时将图内名称、超时和执行对象保存为不可变配置记录；编译时复用已有记录，直接构图的原始节点则在编译时捕获配置。多张图共享节点执行对象及其资源，各自的名称和超时保持独立。注册接口用省略值表示继承超时，显式 None 表示不限时；省略值不参与业务校验。

配置记录不继承 BaseNode，也不转发 execute。图直接调用记录中的执行对象；Node 保存原始函数，在 execute 中完成调用、等待 awaitable 和结果规范化。ParallelNode 同样保存原始分支函数，按声明顺序收集并发结果。节点执行仍使用独立 Task：只有一个 Task 时直接等待，多个 Task 时通过 gather 按输入顺序汇合。同伴失败后的取消与清理语义保持一致；单任务吞掉本次等待收到的取消时，汇合仍向调用方传播取消，调用方以前已经处理过的取消不会被重新触发。

## 执行完成独立于事件消费

`create_context()` 产生 pending context，`_invoke()` 开始调用时绑定新的 run ID、completion Future 和流写入器，进入 running，并在自己的执行范围内登记 context。完成、失败、中止和取消均在 `_invoke()` 退出的 finally 中统一移除登记。stream 的执行 Task 尚未开始就被取消时，不产生运行登记。context 的状态转换不携带图侧函数，不保存图引用，也不反向通知图。

`context.abort()` 只标记 aborted 并完成 completion；公开 `graph.abort()` 校验后发出同样的终止信号，不等待 invocation 退出。图在事件派发、节点启动、结果提交和下一步发布前只检查实际运行状态，终态调用停止后续执行。core 关闭和图分解同样只更新 context 状态，登记统一由 `_invoke()` 退出时释放。`_contexts` 表示尚未退出的调用，可暂时包含终态 context；图分解检查实际 running 状态，因此这些终态登记不会阻止 `force=False` 分解。完成 completion 不会打断尚未结束的发布等待，只保证 `_invoke()` 返回或抛异常后已释放登记。pending context 不进入运行登记。

一次事件负责一个节点或并发批次。批次结束后按结果应用 Command，推进步数并发布下一次事件；到达结束目标时完成 context。并发节点的执行可以交错，结果应用按声明的节点顺序进行。

批次内先收集所有节点结果，再统一为每个来源节点一组 Command。内部提交只接受这一种形态。来源分组用于区分同一节点多次覆盖与不同节点写入冲突，不能将所有命令直接展平。图执行的目标仍保留字符串与单元素列表的区别。

公开 apply_command(command, context) 独立应用一条命令并原样返回 goto，不接收来源节点，也不参与批次分组、冲突检测或路由合并。它与内部提交共享字段更新规则；内部提交显式提供批次来源记录，单条公开调用省略来源记录。

结果外形检查在整批提交前完成；update 和 goto 的检查随命令按顺序进行。无效结果外形拒绝整批提交，而后续字段或路由错误保留此前写入。进入提交前仍检查 core 是否关闭，避免异步关闭期间出现迟到更新。

close 可能丢弃已经排队、尚未派发的图事件，这些事件不会再执行图的业务回调。因此图同时监听所属 core 的关闭 Task 完成，取消仍活跃的 context。event core 只提供通用完成通知，不导入图类型或直接修改图 completion。

所属 core 进入 CLOSING/CLOSED 后，新调用由状态检查抛 `CoreClosedError`；已接纳调用的 completion 被取消时，invoke/stream 调用方收到 `CancelledError`。内部发布下一步失败时也先取消本次 context，再将 `CoreClosedError` 沿事件处理路径传播。

## 状态隔离与快照

状态 schema 只声明字段的复制与合并策略，在编译时解析一次。输入状态、节点视图、Command 更新和正常完成的调用结果在各自的执行边界使用相同复制策略：普通字段深拷贝，`KeepRef` 字段保留对象引用。标记显式表达业务希望共享的资源，不需要为全部状态增加全局缓存。

状态和 Command 更新均使用字典，直接按键访问，不维护对象布局、字段白名单或属性访问分支。运行时在接纳状态和恢复快照时校验字典类型。

复制时先排除 KeepRef 字段，再统一深拷贝普通字段，最后按原键顺序重建字典。这样不会尝试复制资源对象；同一对象出现在普通字段时仍会独立复制，普通字段之间的别名则由同一次深拷贝保留。

`AutoMerge` 字段按已有值的 `__add__` 合并，`Reset` 跳过合并直接替换。一个并发批次内，不同节点写同一非 AutoMerge 字段会失败；同一节点返回的多条 Command 可按顺序覆盖它自己的字段。

字典字段写入和合并规则集中在状态更新函数中。每个批次使用一份字段到来源节点位置的映射检测冲突，无需同时维护批次字段集合和每节点字段集合。图的命令提交过程负责更新顺序和下一跳收集。

Command 直接应用到活跃状态，后续更新失败不回滚已经写入的值。恢复边界是执行前的 checkpoint，避免每次应用更新都再复制整个状态。自动快照可关闭；关闭后就没有相应的自动恢复记录。

恢复接口只接收一个已经选定的快照，恢复历史只包含该快照。历史版本的选择由调用方通过 get_snapshot(index) 完成。

手动和自动快照都要求 context 活跃，对完整状态深拷贝并保留有限条历史。读取和恢复快照也返回独立副本，不采用 KeepRef 的运行时共享策略。中止已有 checkpoint 的调用时，返回的 checkpoint 状态同样完整深拷贝；没有 checkpoint 的中止结果沿用运行时复制策略。不可深拷贝的资源要使用 KeepRef 并关闭自动快照，同时避免手动快照。

GraphContext 继续保留现有准备、修复和插件观察接口。执行一批节点前固定该批次的目标列表，外部对 live target 的修改不会改变已执行结果与来源节点的对应关系。内部简化不收紧这些公开可修改边界。

## 中断与外部输入

图通过 `post_and_wait()` 发布 interruption 事件并等待前台处理，借出当前派发许可。Block 单独表示业务输入是否已经提交；前台事件处理完成和 Block 得到结果并非同一个条件。

业务可以通过 interruption hook 或普通订阅接管 Block。事件未报错、未被 accept 且 Block 尚未完成时，interrupter 依据 `event.seen` 区分“没有执行过处理器”和“有处理器但没有完成 Block”。普通后台订阅一旦执行也会记录 seen，不过前台等待不负责汇合它；不能用该异常分类推断是否注册了专用 hook。

流写入器绑定同一次活跃 context。context 终态后，旧写入器和后来读取的写入器都不会继续输出，避免节点的迟到结果污染已结束的调用。

实现入口：[图执行与归属](../../src/apixis/core/graph/node_graph.py)、[context 和快照](../../src/apixis/core/graph/context/graph_context.py)、[namespace](../../src/apixis/core/graph/utils/namespace.py)、[中断](../../src/apixis/core/graph/interrupter/graph_interrupter.py)。

[开发文档](README.md) · [图使用指南](../usage/graph/README.md)
