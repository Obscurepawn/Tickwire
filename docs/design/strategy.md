# 策略 Framework 与 FlexModel

**简体中文** · [English](strategy.en.md) ｜ [设计总览](../../README.md) · [行情](market-data.md) · [执行](execution.md)

只有策略 Framework 构建和维护 Feature，包括 OrderBook。行情进程发布协议事件，执行进程维护订单和风险状态。策略可以根据回报维护自己的订单视图，交易状态的写权限仍归 Execution 线程。

<a name="fx-01"></a>

## 同一份行情可以驱动不同的图

![两个策略独立使用同一份成交数据。只计算 VWAP 的策略没有 Book，依赖盘口的多个特征共用当前实例的 Book。](figures/features.zh.svg)

图中的策略 A 仅根据成交计算滚动成交量加权均价（VWAP），无需建簿。策略 B 用同一个 Book 计算中间价和盘口不平衡度，再结合成交计算自定义特征。

框架内置的 Internal Feature 和用户定义的 Feature 使用相同的节点语义。策略直接消费选定的行情队列，只有完整有效的逻辑事件才能进入图。节点按依赖顺序更新，查询不推进事件历史。两笔价格、数量相同但身份不同的成交仍是两次观察。即使两次成交之间没有查询，也必须分别推进窗口。

在同一个 FlexModel 实例中，相同身份的节点只构建一次。以 Book 为例，交易所、市场、标的、数据源及维护深度都可能改变状态语义。两个 Feature 依赖同一份 Book 时复用其状态。不同市场或维护深度的 Book 可以共存。不同策略进程维护独立实例，以重复计算换取本地访问，避免并发修改同一份 Book。

<a name="fx-02"></a>

## 编译期只保留所需依赖

[FlexModelPlanner 的规格 §3.2–3.4](https://github.com/Obscurepawn/FlexModelPlanner/blob/d9494a9555e91e44c863245ab5a9785d7d05402f/SPECS.md#L142-L174)规定，`roots` 会裁剪调度计划，但未激活节点仍保留状态和值槽。[对应的 engine 实现](https://github.com/Obscurepawn/FlexModelPlanner/blob/d9494a9555e91e44c863245ab5a9785d7d05402f/include/flexmodel/engine.hpp#L118-L133)直接持有两组元组。

Tickwire 因此要求先在编译期从策略所选节点递归收集依赖，合并相同节点，生成精简的 Graph，再交给 FlexModelPlanner。未启用且没有其他节点依赖的 Feature 不占用状态或值槽，无构造、析构、事件分发、条件分支和额外数据依赖，也不强制订阅专属行情。

<a name="fx-03"></a>

## 缺失历史后，哪些结果仍可使用

Framework 按 Feature 管理有效性。需要历史的节点可经历 `Invalid → WarmingUp → Ready`。上游失效沿依赖关系传播，独立的节点可以继续更新。无需跟踪预热的节点不应为此承担额外的运行时检查。

例如，策略恢复 A 市场的 Book 后，可重新计算只依赖当前盘口的中间价。若一个滚动指标所需的事件也发生丢失，它必须补齐历史或重新预热。B 市场的独立节点可以保持有效。跨市场 Feature 只有在所需输入都满足其有效性条件后才可使用。

Feature 重新就绪不会自动解除 Kill Switch。策略的交易权限按[执行侧的恢复条件](execution.md)单独判断。

## 验收场景

- 只依赖逐笔成交的策略不构造 Book，也不依赖深度订阅。
- 一个完整的多档 DepthDiff 到达后，同一个 Book 只应用一次。所有依赖节点看到该批次全部更新后的盘口。
- 两次不同成交具有相同价量时，成交窗口前进两次。重复查询不推进窗口。
- 某个 Stream 确认丢失历史时，依赖它的节点失效。另一条连续 Stream 的独立节点不因该故障重置。
