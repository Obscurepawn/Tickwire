# Tickwire 设计 RFC

**简体中文** · [English](rfc.en.md) ｜ [设计总览](../../README.md) · [约束索引（英文）](../../AGENTS.md) · [待决问题](open-questions.md)

**需求基线 · 2026-12-20 · 截至 Q83**

项目处于需求分析阶段。以下决定描述系统应具备的行为。各模块文档给出适用条件、例外和验收场景。网络资源划分、字段布局、阈值及性能目标仍在[待决清单](open-questions.md)中。

## 从一笔成交追踪到下一笔请求

![Report RX 先提交回报 41，再以序号 67 发布。Execution 直接消费到 41，更新状态后检查新订单。](figures/report-order.zh.svg)

1. Report RX 先向进程内队列提交成交 41。策略收到该成交时，策略回报队列的发布序号为 67。
2. 策略更新持仓，随后收到一条行情。在下一个决策边界，框架自动给新请求附上依赖序号 41。
3. 若 Execution 只应用到 40，它就从 Exchange Report SPSC 直接取出 41，更新交易状态后再检查请求。若无法消费到目标，立即按 [Fail-Closed 规则](execution.md#ex-04)处置。
4. 离线回放按实盘记录的输入、时间和边界复现决策。[Mock Exchange](logging-replay.md#test-01) 另行按历史时序测试完整协议链路。

此前确认的进程边界见[总览](../../README.md)，各模块约束见[共享内存](shared-memory.md)、[FlexModel](strategy.md)、[订单归属](execution.md)和[交易所规则](exchange-constraints.md)。下表索引 Q47 之后的决定，点击题号可查看相应章节。

## 行情连续性与连接管理

| 题号 | 决定 |
| --- | --- |
| [Q48](market-data.md#md-05) | 错开计划重连。新连接通过验证后再接替旧连接。若行情连续，策略保留 Book。 |
| [Q49](market-data.md#md-03) | 按频道选择去重与序列规则。编译期特化是候选实现。 |
| [Q50 / Q50.1 / Q50.2](market-data.md#md-03) | 协议允许重叠且能推进时立即整批发布。真缺口有界等待。Book 保证逐价位幂等，Feature 按实际发布的事件推进。 |
| [Q51](market-data.md#md-03) | 等待期间默认不通知。可配置即时通知。确认缺口后两者都须恢复。 |
| [Q52](market-data.md#md-05) | 记录连接质量，允许按配置淘汰和补充连接。 |

## 录制、回放与事件粒度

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

## 时钟和调度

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

## 决策边界与回报依赖

| 题号 | 决定 |
| --- | --- |
| [Q78](strategy.md#loop-02) | 按逻辑事件扣减预算。物理批次可以分轮处理。 |
| [Q79](strategy.md#loop-01) | 按事件类别或来源配置决策边界，支持强制触发。 |
| [Q80](time.md#time-02) | `decision_time()` 在一次决策内固定。 |
| [Q81](strategy.md#loop-02) | 空轮询默认不决策。 |
| [Q82](strategy.md#loop-02) | 轮末立即处理尚未决策的非空尾批。 |
| [Q83](execution.md#ex-03) | 框架自动携带回报依赖。Execution 处理当前请求时直接消费到目标序号，无法到达时停止受影响的交易。 |
