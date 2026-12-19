# Tickwire 设计 RFC

**简体中文** · [English](rfc.en.md) ｜ [设计总览](../../README.md) · [约束索引（英文）](../../AGENTS.md) · [待决问题](open-questions.md)

| 项目 | 当前状态 |
| --- | --- |
| 编号与状态 | `RFC-0001` · 已确认的需求基线，持续维护 · 更新于 2026-12-20 |
| 决策依据 | [截至 Q47 的设计](https://github.com/Obscurepawn/Tickwire/commit/05dbc745d9c9b3fc3ea8c14c0f85f811013e542a)和[截至 Q83 的修订](https://github.com/Obscurepawn/Tickwire/commit/076f7b25b680b025d049f3ade4daa956557cc299) |
| 实现进度 | P0 需求分析。尚无交易实现、实测延迟或已通过的验收测试 |
| 阅读入口 | [设计取舍](#tradeoffs) · [验收场景](#acceptance) · [决定索引](#decisions) · [待决问题](open-questions.md) · [新提案模板](rfc-template.md) |

## 要解决的问题

策略可能在执行线程更新持仓之前就收到成交。怎样让策略立即处理这笔成交，同时保证下一笔订单使用更新后的风控状态？同样的时序问题也出现在多路行情、批量决策和离线回放中。

**正确性与低延迟同等重要。** 本文明确实时路径上哪些线程可以写入状态、更新何时可见、连续性失效时谁停止交易。具体约束以[约束索引](../../AGENTS.md)链接的章节为准。题号用于追溯讨论，约束编号用于定位当前规则。

**首版不做**同一主账户下的多子账户协同、跨进程 IP 限流协调和中途检查点回放。[网络资源划分](open-questions.md#network)、[消息布局](open-questions.md#interfaces)和[性能目标](open-questions.md#validation)仍待决定。下文的序号和批次大小只用于说明行为。

## 从一笔成交追踪到下一笔请求

![Report RX 先提交回报 41，再以序号 67 发布。Execution 直接消费到 41，更新状态后检查新订单。](figures/report-order.zh.svg)

1. [Report RX](execution.md#ex-02) 先向 Exchange Report SPSC 提交成交 41，再向所属策略发布。该策略的 `publication_seq = 67`，其中还计入了本地回报。
2. 策略更新持仓，随后收到一条行情。在下一个[决策边界](strategy.md#loop-01)，框架给依赖这笔成交的新请求附上 `required_report_seq = 41`。用 67 作依赖可能导致目标永远无法到达。
3. 若 [Execution](execution.md#ex-03) 只应用到 40，它就在处理当前请求时读出 41，更新交易状态后再检查请求。核实提交位置后仍无法到达目标，立即按 [Fail-Closed 规则](execution.md#ex-04)处置。
4. 离线回放按实盘记录的输入、时间和边界复现决策。[Mock Exchange](logging-replay.md#test-01) 另行按历史时序测试完整协议链路。

<a name="tradeoffs"></a>

## 设计取舍

| 已选行为 | 另一种做法会怎样 | 当前方案的代价 |
| --- | --- | --- |
| [行情广播允许覆盖](shared-memory.md#shm-01) | 等所有 Reader 消费完才能复用槽位，最慢的策略会拖住发布 | 每个 Reader 都要检测覆盖，在调用 Feature 前拒绝受损批次 |
| [策略各自建簿](strategy.md#fx-01) | 跨进程共用可变 Book 需要协调读取时点和更新可见性 | 相同盘口会占用多份内存，多策略分别计算 |
| [先提交回报，再直接发布](execution.md#ex-03) | 等 Execution 确认状态更新后再发布，策略会多等一次线程间交接 | 三条队列必须保持因果顺序。检查新订单前，Execution 可能需要先消费回报 |
| [回放记录实际决策边界](logging-replay.md#replay-01) | 只记录每条队列的顺序，离线时可能在不同的事件后作出决策 | 策略录制需要额外带宽。必要输入有缺口时不能声明回放完整 |

<a name="acceptance"></a>

## 跨模块验收场景

以下是测试设计。每行都给出可观察的结果，便于从结果定位到负责的模块。

| 输入或故障 | 预期结果 | 约束 |
| --- | --- | --- |
| 重建队列后，流 A 能证明连续，流 B 无法证明连续 | Reader 废弃旧游标并重新定位。A 保留状态，B 及依赖它的特征失效。B 需要建簿时先缓存增量再取快照 | [SHM-03](shared-memory.md#shm-03) · [MD-03](market-data.md#md-03) · [MD-04](market-data.md#md-04) · [FX-03](strategy.md#fx-03) |
| 同一轮有五笔独立成交，批次上限为三，无强制边界，下一轮为空 | 状态更新五次。在第三、第五笔后各决策一次。默认空轮不决策。回放必须重现这两个边界 | [MD-02](market-data.md#md-02) · [LOOP-02](strategy.md#loop-02) · [REPLAY-01](logging-replay.md#replay-01) |
| 请求依赖 41，Execution 已连续应用到 42 | 直接检查订单，不重复应用 41，也不为这项依赖多消费一条回报 | [EX-03](execution.md#ex-03) |
| 请求依赖 41，Execution 已应用到 40，核实提交位置后仍取不到 41 | 禁止发单并停止受影响的交易。不能无限等待或转入延后队列。紧急停单仍可用 | [EX-03](execution.md#ex-03) · [EX-04](execution.md#ex-04) |
| 研究录制写盘失败，丢失一次影响决策的时钟读数 | 默认停止录制、告警并标明缺口。交易可继续，缺失区间不能通过确定性回放验收 | [TIME-02](time.md#time-02) · [LOG-02](logging-replay.md#log-02) · [REPLAY-01](logging-replay.md#replay-01) |

延迟评估见[验证计划](open-questions.md#validation)。评估新方案时先核对同一组输入、状态和决策结果，再比较相同测量边界下的延迟。

<a name="decisions"></a>

## 决定索引

[总览](../../README.md)给出进程边界。[交易所规则](exchange-constraints.md)解释账户和协议对设计的影响。以下保留 Q48–Q83 的讨论记录。链接指向相应约束，表中注明的候选实现仍待选择。

### 行情连续性与连接管理

| 题号 | 决定 |
| --- | --- |
| [Q48](market-data.md#md-05) | 错开计划重连。新连接通过验证后再接替旧连接。若行情连续，策略保留 Book。 |
| [Q49](market-data.md#md-03) | 按频道选择去重与序列规则。编译期特化是候选实现。 |
| [Q50 / Q50.1 / Q50.2](market-data.md#md-03) | 协议允许重叠且能推进时立即整批发布。真缺口有界等待。Book 保证逐价位幂等，Feature 按实际发布的事件推进。 |
| [Q51](market-data.md#md-03) | 等待期间默认不通知。可配置即时通知。确认缺口后两者都须恢复。 |
| [Q52](market-data.md#md-05) | 记录连接质量，允许按配置淘汰和补充连接。 |

### 录制、回放与事件粒度

| 题号 | 决定 |
| --- | --- |
| [Q53](logging-replay.md#log-02) | 行情、策略、执行进程都支持本地盘二进制录制。 |
| [Q54](logging-replay.md#log-01) | 公共组件提供二进制与可读日志。事件录制复用 Binary Logger。 |
| [Q55](logging-replay.md#log-02) | 按日志用途配置可靠性等级。 |
| [Q56](logging-replay.md#replay-01) | 第一版要求 L2 策略决策回放。 |
| [Q57](market-data.md#md-02) | 物理批次中的独立成交逐笔处理，单个逻辑 DepthDiff 保持原子性。 |
| [Q58](strategy.md#loop-01) | 框架调度状态更新和决策回调。策略决定是否交易。 |
| [Q59](logging-replay.md#log-02) | 录制默认关闭。启用后，策略记录完整输入及实际顺序。 |
| [Q60](time.md#time-02) | 影响决策的时间由框架提供。 |
| [Q61](logging-replay.md#replay-01) | 相同构建和环境下复现 Feature、定时器和指令，浮点结果逐位比对。 |
| [Q62](logging-replay.md#log-01) | 编译期裁剪，后台在保留范围内过滤诊断日志。 |
| [Q63](logging-replay.md#log-01) | 可读日志异步格式化。正确性与低延迟并列为首要目标。 |
| [Q64](logging-replay.md#log-02) | 研究录制故障默认告警、标记缺口并停止录制，交易继续。 |
| [Q65](logging-replay.md#replay-01) | 实盘和回放共用策略实现，回放禁止实盘发单。 |
| [Q66](logging-replay.md#replay-01) | 从初始状态开始回放，第一版无中途检查点。 |

### 时钟和调度

| 题号 | 决定 |
| --- | --- |
| [Q67](time.md#time-01) | 热路径优先读取 CPU 计数器，冷路径校准。 |
| [Q68](time.md#time-02) | 保留行情源时间和接收时间语义，其他时间按需传递。纯性能打点可完全裁剪。 |
| [Q69](time.md#time-02) | 策略可显式选择时间语义。 |
| [Q70](time.md#time-02) | 区分事件内固定时间与每次调用时的读数。 |
| [Q71](time.md#time-03) | Timer 在策略线程本地调度并进入 FlexModel，无 IPC 或系统调用。无 Timer 时连检查一并裁剪。 |
| [Q72](time.md#time-02) | `event_time()` 固定在逻辑事件开始分发时。 |
| [Q73](time.md#time-01) | 接收时间取收齐完整消息所需数据的时刻。 |
| [Q74](market-data.md#md-05) | 选择最先完成必要解码和校验且具备发布条件的副本。 |
| [Q75](time.md#time-02) | 优先使用固定事件时间，完整录制并按顺序重放所有影响结果的时钟读数。 |
| [Q76](strategy.md#loop-01) | 两阶段事件循环。轮询顺序、预算和决策边界可在编译期配置，录制实际边界。 |
| [Q77](time.md#time-03) | 每个 Timer 独立选择错过周期时的策略。 |

### 决策边界与回报依赖

| 题号 | 决定 |
| --- | --- |
| [Q78](strategy.md#loop-02) | 按逻辑事件扣减预算。物理批次可以分轮处理。 |
| [Q79](strategy.md#loop-01) | 按事件类别或来源配置决策边界，支持强制触发。 |
| [Q80](time.md#time-02) | `decision_time()` 在一次决策内固定。 |
| [Q81](strategy.md#loop-02) | 空轮询默认不决策。 |
| [Q82](strategy.md#loop-02) | 轮末立即处理尚未决策的非空尾批。 |
| [Q83](execution.md#ex-03) | 框架自动携带回报依赖。Execution 处理当前请求时直接消费到目标序号，无法到达时停止受影响的交易。 |
