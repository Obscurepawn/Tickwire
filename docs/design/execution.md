# 执行进程与交易回报

**简体中文** · [English](execution.en.md) ｜ [设计总览](../../README.md) · [共享内存](shared-memory.md) · [交易所约束](exchange-constraints.md)

第一版的每个执行进程有两个热路径线程，各独占一个物理核。**只有 Execution 能修改核心交易状态，只有 Report RX 能向策略回报队列写入消息。** 策略可能在 Execution 更新订单状态之前就收到成交回报。处理依赖这笔成交的请求时，Execution 必须先应用该回报。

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

## 策略 Framework 如何跟踪回报依赖

策略每将一条私有流回报纳入自身状态，策略 Framework 就记录该回报的 `exchange_event_seq`。Framework 按执行实例、私有回报流和重启 Epoch 分别维护进度，不跨实例、流或 Epoch 比较序号。一次决策结束后，Framework 保留这项进度，发单时自动把相应的最新序号填入请求的 `required_report_seq`。

| 序号 | 作用域与用途 |
|---|---|
| `exchange_event_seq` | 执行实例、私有回报流及其重启 Epoch 内的事件序号 |
| `publication_seq` | 每条策略回报 SHM 的发布序号，包含本地回报，用于检查发布连续性 |
| `last_applied_report_seq` | Execution 对相应私有回报流已连续应用的进度 |
| `required_report_seq` | 策略请求所依赖的私有流事件序号，沿用该事件的实例、流与 Epoch |

同一条私有流可以包含多个策略的回报。假设事件 39 和 41 属于策略 A，事件 40 属于策略 B。A 看到的 `exchange_event_seq` 从 39 跳到 41，单凭这次跳号不能判定 A 丢了回报。A 用自己的 `publication_seq` 检查发布连续性。这个序号还计入本地回报，私有流可能永远达不到相应序号，因此禁止用它声明请求依赖。

若 `last_applied_report_seq < required_report_seq`，Execution 在处理当前订单时直接按序消费 Exchange Report SPSC，无需额外的 Deferred Request Queue。每条回报涉及的 OMS、RMS、STP 等状态全部更新后，Execution 才推进连续应用进度。进度达到目标后，Execution 根据更新后的状态检查当前订单。独立的 Kill Switch 停单指令无须等待回报进度。

Report RX 必须先向 Exchange Report SPSC 成功提交回报，再向策略回报队列发布。策略将回报纳入状态后，才能通过请求队列提交依赖它的订单。只要这三条队列的提交语义与内存序正确，Execution 读到请求时，所依赖的回报就一定已经提交。若 Execution 无法消费到目标序号，必须按[回报链路故障](#ex-04)进入 Fail-Closed 流程，禁止无限自旋等待。

![成交 41 以发布序号 67 到达策略。Execution 已应用到 40，需先应用成交 41，再检查依赖它的请求。](figures/report-order.zh.svg)

1. 策略 A 将一笔成交纳入策略状态。该成交的 `exchange_event_seq = 41`，`publication_seq = 67`。
2. 下一次行情更新触发 A 发单，Framework 自动在请求中填入 `required_report_seq = 41`。
3. Execution 已连续应用到 40，直接从 Exchange Report SPSC 读取成交 41。
4. Execution 完成成交 41 涉及的状态更新，将 `last_applied_report_seq` 推进到 41，再检查这笔订单。

<a name="ex-04"></a>

## 故障处置与验收

Kill Switch 支持不同的停止范围，通知通道独立于普通交易队列，不依赖 SHM Manager 的存活。回报链路故障默认按 Fail-Closed 处置。停止受影响范围内的新单，阻止尚未发送的普通请求，保留撤单和回报处理能力。发起必要撤单后，继续跟踪在途订单与撤单期间的成交，完成状态核对后才允许显式恢复。

| 验收场景 | 预期结果 |
|---|---|
| 策略 A 行情 Overrun，策略 B 共用账户与标的 | 默认跨 Venue 停止 A 并撤销 A 所属订单，不能误撤 B 的订单 |
| 策略请求队列已满，Manager 已退出 | 请求显式失败，独立的停止通知仍能生效 |
| 请求依赖 41，Execution 只应用到 40，核实提交位置后仍无法取得 41 | 不发送当前订单，立即停止受影响的交易。禁止无限自旋或将请求转入延后队列 |
| 请求依赖 41，Execution 已连续应用到 42 | 直接检查当前订单，不重复应用 41，也不多取一条回报 |
| A 的回报队列满，故障可隔离 | 不覆盖未读回报，停止 A，继续处理 B 和交易所事件 |
| 私有流失联或内部回报传递失败，整个 Venue 的状态不确定 | 扩大停止范围至该 Venue，核对未知状态，不把发出撤单视为撤单成功 |

**待定**事项包括序号的物理字段布局、订单归属映射的交接方式，以及回报缺口和进程重启后的恢复协议。接口设计阶段再决定是否直接用 Exchange Report SPSC 的逻辑游标表示 `required_report_seq`。
