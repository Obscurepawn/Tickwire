# Tickwire

**简体中文** · [English](README.en.md) ｜ [设计约束索引（英文）](AGENTS.md)

Tickwire 是面向 AWS 的超低延迟加密资产高频交易系统。行情进程按订阅流分片，策略进程独立维护特征和订单簿，执行进程集中管理需要实时协调的交易状态。

**设计状态 · 2026-12-15**　当前处于需求分析阶段（P0）。本文档记录讨论至 Q47 已确认的约束及其验收场景，尚无交易实现或实测延迟数据。[未决问题](docs/design/open-questions.md)从 Q48 继续，包含尚未选定的实现方案。

## 一条行情如何触发交易

![实时行情走共享内存，快照按需传输。策略向 Execution 发请求，Report RX 返回回报。](docs/design/figures/overview.zh.svg)

图中画出一条交易路径。策略可直接读取多个行情队列，多个策略也可共享一个执行进程。共享内存（SHM）的 Manager 负责注册与发现。正常读写和紧急停单都不依赖它在线。

1. 行情进程验证交易所序列并发布完整的逻辑事件。订阅同一条流的多条连接在进程内抢速。行情进程不建簿。
2. 策略 Framework 将按需取得的快照与增量衔接，按编译期依赖图更新本地 Feature。OrderBook 也是可选 Feature。
3. 策略通过专属请求队列提交指令。Execution 线程处理完该请求依赖的回报后，再做风控、限流和防自成交检查。它管理订单的完整生命周期。
4. Report RX 线程先将私有流事件交给 Execution 线程，再直接向所属策略发布，无需等待订单状态更新。本地拒单和下单通道的响应也由 Report RX 统一发布。[回报依赖](docs/design/execution.md)保证策略看见成交后发出的关联请求不会基于过期状态执行。

## 如何划分进程

| 单元 | 拆分依据 | 必须守住的边界 |
| --- | --- | --- |
| 行情 | Exchange、Market、Instrument、Stream 和负载 | 同一逻辑 Stream 的冗余连接由同一个行情进程处理 |
| 策略 | 策略实例及其 Feature 依赖 | 跨进程不共享可变 Book，同一实例中相同的 Feature 只构建一次 |
| 执行 | Venue 所拥有的实时交易状态 | 需要共享实时限额、风控或本地防自成交（STP）状态的业务放在同一进程 |

例如，同一标的的 DepthDiff 和 BBO 可以分给两个行情进程。两个策略都能订阅它们，各自按需建簿。两个主账户若可能在同一盘口自成交并需要本地检查，则由同一个执行进程管理。独立账户可以按负载分配给不同执行进程。

<a name="sys-01"></a>

## 部署与性能约束

- 在 AWS EC2 上部署。热路径网络收发采用 DPDK Native。至少保留一个弹性网络接口（ENI）给内核网络栈，冷路径可走内核网络。
- 热路径使用隔离的物理核。执行进程的两个热路径线程各独占一核。部署时需核对 [EC2 的核心与硬件线程拓扑](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instance-optimize-cpu.html)，避免误把同一物理核上的两个 SMT 线程当作两个核。
- 通过 C++ 模板在编译期特化协议处理、热路径行为和特征图。启动配置指定账户、订阅分片、连接、绑核及队列映射。Reader 和 Writer 可以在运行中注册。
- 热路径禁止动态内存分配。数据依赖、缓存局部性、冷热代码隔离和内联策略是后续编程规范的重点。具体规则、测量边界及延迟预算见[待决清单](docs/design/open-questions.md)。

## 设计文档

| 文档 | 主要问题 |
| --- | --- |
| [行情与同步](docs/design/market-data.md) | 哪些事件进入 SHM，快照如何衔接，如何区分乱序、缺口和重置 |
| [策略与 FlexModel](docs/design/strategy.md) | 谁维护 Book，怎样裁剪 Feature，什么条件下特征才有效 |
| [共享内存](docs/design/shared-memory.md) | 谁读写每条队列，慢消费者、队列满和管理进程退出时怎么办 |
| [执行与回报](docs/design/execution.md) | 账户如何分片，哪个线程修改订单状态，如何处理先到的成交回报 |
| [交易所约束](docs/design/exchange-constraints.md) | 哪些交易所规则影响 Venue 的划分及协议选择 |
| [待决问题与验证计划](docs/design/open-questions.md) | Q48–Q53 及后续设计阶段还需决定什么 |
