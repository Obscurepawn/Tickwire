# 行情接入与盘口同步

**简体中文** · [English](market-data.en.md) ｜ [设计总览](../../README.md) · [共享内存](shared-memory.md) · [策略](strategy.md)

行情进程负责从交易所接入数据，校验并发布事件。它维护连接、订阅、去重、序列和快照请求等协议状态，**不维护 OrderBook，也不计算 Feature**。每个策略进程在自己的 Framework 中按需建簿。

<a name="md-01"></a>

## 按逻辑 Stream 分片

Stream 表示一项逻辑订阅。交易所、市场、标的、频道及影响数据语义的订阅参数共同决定订阅内容。连接是传输载体，一条连接可以承载多个订阅。

部署时可以按市场、标的或 Stream 分片。例如 Binance Spot 的 BTCUSDT 可以按下表部署，也可以将三路合并到同一个行情进程。

| 进程 | 订阅 | 默认发布位置 |
|---|---|---|
| MD 0 | BTCUSDT 的 DepthDiff，多个连接抢速 | BroadcastQueue 0 |
| MD 1 | BTCUSDT 的 BBO | BroadcastQueue 1 |
| MD 2 | BTCUSDT 的 Trade 和 PartialDepth | BroadcastQueue 2 |

同一 Stream 的冗余连接归同一行情进程管理，由它统一抢速、去重和判断连续性。每个进程默认向一条队列写入，保留该进程确认并发布事件的顺序。策略直接消费所需的多条队列，无中心合并进程。各队列的发布顺序无法确定跨队列的全局顺序。

<a name="md-02"></a>

## 策略收到的事件

每条共享内存（SHM）行情事件都标明交易所、市场、标的、Stream 和事件类型。行情来源独立于执行侧的 Venue。价格与数量采用定点整数，精度由标的元数据（Instrument Metadata）指定。标准化后仍保留校验序列、解释更新及验证盘口所需的交易所特有信息。

| 事件 | 语义 | 行情进程到策略的通道 |
|---|---|---|
| BBO | 交易所直接提供的买一、卖一及数量 | SHM |
| DepthDiff | 一个逻辑批次中发生变化的价位 | SHM |
| PartialDepth | 当前前 N 档的完整视图 | SHM |
| Trade / AggregateTrade | 区分逐笔成交与聚合成交 | SHM |
| DepthSnapshot | 建簿或恢复所需的快照 | HTTP 或 TCP |
| Gap / Reset 通知 | 标识受影响的 Stream 和同步状态变化 | SHM |

订阅深度不能决定更新方式。[Binance Spot 的 PartialDepth](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#partial-book-depth-streams) 定期给出前 N 档。[Bybit 的 50 档订阅](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook) 先给快照，随后给增量。上表说明事件含义，首批接入的完整频道清单仍待确定。

一条 DepthDiff 可以包含多档买卖更新，长度可变。策略在整批数据通过完整性检查后才交给 FlexModel。Book 应用完整批次后，下游 Feature 才能观察结果。SHM 若在读取期间覆盖了数据，整批作废并进入错误处理。

例如，启用 [Kraken 现货 WebSocket v2 的盘口校验](https://docs.kraken.com/exchange/guides/websockets/book-checksum-v2)时，策略须先应用一条消息中的全部更新，再对买卖各前十档计算 CRC32。行情进程须保留消息边界，并让策略能还原价格和数量的原始精度，包括 `398.70000` 末尾的零。

<a name="md-03"></a>

## 连续性与故障范围

行情进程按各频道的协议判断连续性。正常事件无须等待其他连接。发现潜在缺口时，仅对相关 Stream 启用预分配的有界乱序缓存，等待时间与容量都有上限。补齐后按序发布，超限仍无法衔接则进入恢复流程。其他 Stream 继续处理。

| 情况 | 处理 |
|---|---|
| 同一事件的多连接副本 | 只发布一次 |
| 协议允许的空更新 | 保留活性和序列语义，不虚构盘口变化 |
| 连续的序号重置 | 接受新的序列进度，维持盘口连续性 |
| 无法补齐的 Gap 或破坏性重置 | 通知策略使相关状态失效，重新同步 |
| 单个 Reader 遭遇 SHM 覆盖 | 由该 Reader 执行 Overrun 错误策略，Writer 不等待 |

例如 [OKX 增量盘口](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel) 允许空更新 `15 → 15` 和维护期间的连续重置 `15 → 3`。仅比较新序号与历史最大值会误丢合法更新。交易所序列、Stream Epoch 与 SHM 发布序号分别用于协议衔接、同步周期识别和本地覆盖检测。

### 队列换代后逐条 Stream 检查

只有重建或重新初始化队列时，Queue Generation 才会改变。仅重启 Writer 或 Manager 不会让队列换代。

换代后，Reader 重新定位读取位置。策略按交易所规则逐条检查 Stream 能否衔接。能证明连续的 Stream 保留 Book 和 Feature 状态。无法证明连续时，只有受影响的 Stream 及依赖它的 Feature 失效，策略重新同步该 Stream。是否允许继续交易仍取决于策略的错误处理规则。

<a name="md-04"></a>

## 按需建簿与恢复

每个策略为需要建簿的 Stream 独立维护同步状态。新策略先缓存增量，再通过 HTTP 或 TCP 请求快照。等待期间，Reader 继续从 SHM 读取增量。同步失效后，由错误策略决定何时重新同步。

![新策略通过 HTTP 或 TCP 获取快照，同时缓存 SHM 增量，验证连续性后建簿](figures/snapshot.zh.svg)

行情进程按交易所协议获取快照，向策略按需提供，不周期性广播。某个策略的请求不能重置其他策略的 Book。交易所主动下发需要重建的快照时，SHM 传递重置通知，快照内容仍走独立通道。

策略只接受当前 Stream、Stream Epoch 和 `RequestId` 都匹配的响应，并按交易所规则验证快照与缓存增量能否衔接。若能衔接，策略应用快照和后续增量，恢复正常更新。各 Feature 分别判断是否完成预热。无法衔接时 Book 保持不可用，策略重新同步。

以 [Binance Spot](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly) 为例，若快照只到 100，缓存从 103 开始，则缺少建簿所需的更新。增量中的数量是价位的新数量，零量表示删除价位。

## 验收场景

- 严格连续的 Stream 已到 100，先收到 102，在乱序缓存超时或耗尽前收到 101。策略依次观察到 101 和 102，各一次。另一 Stream 的处理不受阻。
- 请求 A 发出后发生破坏性重置。新周期的请求 B 已同步成功，此后返回的 A 不得改变 Book。
- 同一批增量同时修改买卖双方。下游 Feature 看不到仅修改买方的中间状态。读到半批发生覆盖时，任何 Feature 都不得应用这批数据。
- 队列换代后，Stream A 连续，Stream B 有缺口。策略保留 A 的 Book，重新同步 B。依赖 A、B 两者的 Feature 也必须失效。

连接轮换、区间重叠的取舍和等待缺口期间的策略行为见[待定问题](open-questions.md)。
