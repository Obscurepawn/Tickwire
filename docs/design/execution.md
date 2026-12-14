# 执行进程与交易回报

**简体中文** · [English](execution.en.md) ｜ [设计总览](../../README.md) · [共享内存](shared-memory.md) · [交易所约束](exchange-constraints.md)

第一版的每个执行进程有两个热路径线程，各独占一个物理核。**只有 Execution 能修改核心交易状态，只有 Report RX 能向策略回报队列写入消息。** 策略可能在 Execution 更新订单状态之前就收到成交回报。依赖这笔成交的新请求必须等到 Execution 应用该回报后才能执行。

<a name="ex-01"></a>

## Venue 与账户分片

Venue 是可配置的执行管理单元，负责一组交易业务的订单、限流、风险管理（RMS）和自成交保护（STP）。每个 Venue 由一个执行进程管理，可以覆盖多个市场和多个交易网关。Tickwire 优先接入统一账户（UTA）或组合保证金模式。系统必须支持 FIX 和 SBE，具体组合取决于交易所提供的会话和编码方式。

以主账户为分片单位。一个主账户只使用一个交易账户，第一版不处理同一主账户下的多子账户协同。一个执行进程可管理多个主账户，独立的主账户也可以分配给不同进程。

需要实时共享风险或限流状态的业务必须同进程管理。若主账户 A、B 可能在同一盘口相互成交且需要共同做本地 STP 检查，就把它们放入同一进程。Execution 检查自己的活动订单和在途订单，并在交易所支持时启用原生 STP。各进程之间不实时同步这些状态。第一版暂不协调跨进程的 IP 限流。

<a name="ex-02"></a>

## 请求与回报路径

每个策略与执行进程之间有两条独立的共享内存（SHM）单写单读队列（SPSC），一条传请求，一条传回报。服务 N 个策略时，执行进程连接 2N 条交易 SHM 队列。进程内另有两条 SPSC，负责两个线程之间的回报传递。

![Execution 处理策略请求和下单响应。Report RX 接收私有流，两个线程通过两条反向 SPSC 传递事件，所有策略回报均由 Report RX 发布。](figures/execution.zh.svg)

Execution 处理策略请求、下单通道（Order Entry）响应和私有流事件。只有它能更新订单管理系统（OMS）、RMS、STP 和限流器。OMS 记录订单归属和在途请求，跟踪完整订单生命周期。策略可根据回报维护本地视图。

- **私有流回报**从 Report RX 流向 Execution。Report RX 接收、解码、标准化私有 WebSocket 事件并按需去重。它必须先将事件成功写入 Exchange Report SPSC，随后即可直接发布给目标策略，无须等待 Execution 更新 OMS 或回送确认。
- **本地回报和下单通道响应**从 Execution 流向 Report RX。Execution 将风控、STP 或限流产生的本地拒单，以及 Order Entry 的 ACK 和 Reject 写入 Local Report SPSC。Report RX 统一路由并发布。
- **订单归属**在协议允许时通过 Client Order ID 携带 Strategy ID。若回报只包含 Exchange Order ID，Report RX 需要额外的映射来确定所属策略。它不能并发读取 Execution 正在修改的 OMS。

两条进程内队列均预分配，禁止覆盖未读事件，也禁止两个线程相互无限自旋等待。第一版不另设 Publisher 或单线程切换模式。

图中以私有 WebSocket 推送成交为例。部分交易所的原始下单会话也会返回成交，例如 [Deribit Starbase](https://docs.deribit.com/starbase/gateway-connectivity)。此类成交如何关联订单、跨通道去重和确定依赖序号，仍需按协议分别设计。

<a name="ex-03"></a>

## 策略如何声明回报依赖

| 序号 | 作用域与用途 |
|---|---|
| `exchange_event_seq` | 执行实例、私有回报流及其重启 Epoch 内的事件序号 |
| `publication_seq` | 每条策略回报 SHM 的发布序号，包含本地回报，用于检查发布连续性 |
| `last_applied_report_seq` | Execution 对相应私有回报流已连续应用的进度 |
| `required_report_seq` | 策略请求所依赖的私有流事件序号，沿用该事件的实例、流与 Epoch |

不同执行实例、流或 Epoch 的进度不能直接比较。即使在同一个执行实例中，也不能用 `publication_seq` 作为请求依赖。它包含本地回报，私有流可能永远达不到相应序号。

![成交 41 以发布序号 67 到达策略。Execution 已应用到 40，需先应用成交 41，再检查依赖它的请求。](figures/report-order.zh.svg)

1. 策略收到一笔成交，`exchange_event_seq = 41`，`publication_seq = 67`。
2. 策略提交依赖这笔成交的请求，携带 `required_report_seq = 41`。
3. Execution 只应用到 40，暂缓该请求，继续消费回报。
4. Execution 连续应用到 41 后，才基于更新后的状态检查该请求。

<a name="ex-04"></a>

## 故障处置与验收

Kill Switch 支持不同的停止范围，通知通道独立于普通交易队列，不依赖 SHM Manager 的存活。回报链路故障默认按 Fail-Closed 处置。停止受影响范围内的新单，阻止尚未发送的普通请求，保留撤单和回报处理能力。发起必要撤单后，继续跟踪在途订单与撤单期间的成交，完成状态核对后才允许显式恢复。

| 验收场景 | 预期结果 |
|---|---|
| 策略 A 行情 Overrun，策略 B 共用账户与标的 | 默认跨 Venue 停止 A 并撤销 A 所属订单，不能误撤 B 的订单 |
| 策略请求队列已满，Manager 已退出 | 请求显式失败，独立的停止通知仍能生效 |
| A 的回报队列满，故障可隔离 | 不覆盖未读回报，停止 A，继续处理 B 和交易所事件 |
| 私有流失联或内部回报传递失败，整个 Venue 的状态不确定 | 扩大停止范围至该 Venue，核对未知状态，不把发出撤单视为撤单成功 |

**待定**事项包括序号的物理字段布局、依赖未满足时的请求调度、订单归属映射的交接方式，以及回报缺口和进程重启后的恢复协议。
