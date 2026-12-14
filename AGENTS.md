# Tickwire 设计约束索引

**简体中文** · [English](AGENTS.en.md) ｜ [设计总览](README.md) · [待决问题](docs/design/open-questions.md)

本索引供开发者和 Agent 查找已确认的行为约束。编号在中英文文档中相同。点击编号查看条件、例外和示例。各模块的验收场景描述预期行为，项目目前仍在需求分析阶段。

| 编号 | 已确认的约束 |
| --- | --- |
| [SYS-01](README.md#sys-01) | AWS 热路径采用 DPDK Native，内核网络栈至少保留一个 ENI。热路径禁止动态分配。 |
| [MD-01](docs/design/market-data.md#md-01) | 按 Stream 分片。同一逻辑订阅的冗余连接归同一行情进程。 |
| [MD-02](docs/design/market-data.md#md-02) | 每条事件标明来源。价格与数量用定点整数。`DepthDiff` 整批生效。 |
| [MD-03](docs/design/market-data.md#md-03) | 按频道规则识别乱序、缺口与重置。只让无法证明连续的 Stream 及依赖失效。 |
| [MD-04](docs/design/market-data.md#md-04) | 先缓存增量，再经 HTTP 或 TCP 按需取快照。核对 Stream、Epoch 和 `RequestId`。 |
| [FX-01](docs/design/strategy.md#fx-01) | 只有策略 Framework 构建 Feature 和 Book。同一实例复用相同节点，进程之间不共享可变 Book。 |
| [FX-02](docs/design/strategy.md#fx-02) | 编译期先生成精简 Graph。未使用的 Feature 不保留状态或执行路径。 |
| [FX-03](docs/design/strategy.md#fx-03) | 按依赖关系判断 Feature 有效性。Book 恢复不能代替历史预热。 |
| [SHM-01](docs/design/shared-memory.md#shm-01) | 行情广播允许覆盖，Reader 必须检测丢失。交易 SPSC 禁止覆盖未读消息。 |
| [SHM-02](docs/design/shared-memory.md#shm-02) | Manager 负责动态注册和发现。Manager 退出不影响已有通道。 |
| [SHM-03](docs/design/shared-memory.md#shm-03) | 仅重建或重新初始化队列才换代。安全接管队列与行情同步分别判断。 |
| [EX-01](docs/design/execution.md#ex-01) | 独立主账户可分片。需要实时共享交易状态的业务由同一执行进程管理。 |
| [EX-02](docs/design/execution.md#ex-02) | Execution 独占交易状态。Report RX 独占策略回报 SHM 写端。两个线程各独占一核。 |
| [EX-03](docs/design/execution.md#ex-03) | 请求依赖私有流的 `exchange_event_seq`，禁止用 `publication_seq` 替代。 |
| [EX-04](docs/design/execution.md#ex-04) | Kill Switch 走独立路径。回报链路故障默认停止受影响范围内的新单，继续撤单与核对。 |

## 如何核对变更

- 涉及回报时，分别检查事件入队、状态生效、策略收到消息三个时点。用 [EX-03](docs/design/execution.md#ex-03) 中的 41 和 67 验证序号没有混用。
- 涉及恢复时，分别核对 [SHM-03](docs/design/shared-memory.md#shm-03) 的队列接管条件与 [MD-03](docs/design/market-data.md#md-03) 的逐流连续性。
- [交易所规则](docs/design/exchange-constraints.md)给出设计依据。示例数字、候选布局和 [Q48–Q53](docs/design/open-questions.md#q48) 都没有设定生产默认值。
