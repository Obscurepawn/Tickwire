# 交易所规则如何影响 Venue 划分

**简体中文** · [English](exchange-constraints.en.md) ｜ [设计总览](../../README.md) · [执行进程](execution.md)

截至 2026-12-15，本文选取七家交易所的公开规则，说明如何划分 Venue。列入调研不代表 Tickwire 已接入该交易所或计划在首版支持它。账户模式、协议和额度取决于地区、账户等级及授权，接入前需按目标账户复核。

## 划分依据

Tickwire 优先支持统一交易账户（UTA）和组合保证金。第一版每个主账户只使用一个交易账户，不管理同一主账户下的多个子账户。多个主账户可以合并部署，也可以分片。**需要实时共享风险或限流状态，或共同进行本地自成交保护（STP）检查的账户，必须由同一执行进程管理。**

![主账户 A 和 B 需要共同执行本地 STP 检查，归入同一执行进程。独立的主账户 C 可以单独部署。](figures/venue.zh.svg)

划分 Venue 时，先确认哪些业务会修改同一份交易状态，再核对各项规则的作用范围。一个 Venue 内可以有多个独立的限流计数器、风险检查和交易会话。

## 哪些状态必须一起管理

### Binance

[Portfolio Margin](https://www.binance.com/en/portfolio-margin) 允许全仓杠杆、USDⓈ-M 和 COIN-M 合约共用抵押品。若三个产品各自用全部可用余额审批订单，就可能重复占用同一份抵押品。[API 限流规则](https://developers.binance.com/en/docs/products/derivatives-trading-portfolio-margin/general-info) 按账户统计订单频率，按 IP 统计请求权重。第一版不协调跨进程的 IP 限流，主账户分片后仍须核对实际出口 IP。

### OKX

[组合保证金](https://www.okx.com/help/portfolio-margin-mode-cross-margin-trading-risk-unit-merge) 可将同一底层资产的永续、交割和期权合并计算风险。[交易限流](https://www.okx.com/docs-v5/en/#overview-rate-limits-trading-related-apis) 通常按用户和标的计数，期权按合约族计数。REST 与 WebSocket 共用相应额度，下单、改单、撤单各自计数。因此风险检查与限流需要使用不同的分组依据。

策略共享账户时还要核对撤单范围。未指定 `tag` 的 [Cancel All After](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-cancel-all-after) 会影响该账户下各订单簿交易标的的挂单。直接用它处理单个策略故障，可能误撤其他策略的订单。

### Bitget

[UTA 多资产保证金模式](https://www.bitget.com/docs/uta/uta-intro) 支持跨产品共享保证金。[MM/PRO 机构限流](https://www.bitget.com/docs/uta/rate-limit/institutional/institutional-rate-limit) 将现货和合约分开计数。[现货与现货杠杆共享订单簿](https://www.bitget.com/support/articles/12560603828286)。同一交易对的这两类委托可能互相成交，本地 STP 需要一并检查。

### Bybit

[UTA 2.0 全仓和组合保证金](https://bybit-exchange.github.io/docs/v5/acct-mode) 支持现货、正反向合约和期权共享保证金。对于启用 [SMP 交易组](https://bybit-exchange.github.io/docs/v5/smp) 的账户，变更组成员只影响新订单。评估存量挂单的自成交风险时，需要考虑下单时生效的组别。

### KuCoin

[UTA V2 下单](https://www.kucoin.com/docs-new/v2/rest/ua/place-order) 使用同一入口处理现货、杠杆和合约，按 `tradeType` 区分产品。活跃订单数同时受 UID 和交易对约束。[UTA 交易限流](https://www.kucoin.com/docs-new/rate-limit-rule-uta) 还要求 REST 与 WebSocket 交易请求共用相应额度。挂单数量和请求频率需要分别维护。

## 接入协议改变了什么

### Deribit

获得授权的账户可以同时通过标准 API 和 Starbase 管理同一个 Portfolio。两者[共享仓位、余额和保证金](https://docs.deribit.com/starbase/account-model)，交易请求额度各自独立。标准私有 WebSocket 订单流看不到 Starbase 活动订单及其生命周期事件，需使用原始 SBE 会话或 FIX Drop Copy。异常处置也必须覆盖各入口。[Portfolio Lock](https://docs.deribit.com/starbase/portfolio-management) 只拦截直连订单，无法阻止普通 REST 下单。

### Kraken

[现货交易引擎](https://docs.kraken.com/exchange/guides/general/ratelimits) 按交易对维护随时间衰减的计数器，REST、WebSocket 和 FIX 共享。改单和撤单消耗还取决于订单在簿时间。切换协议时需保留计数状态，执行线程也需要能从订单记录中取得相关时间。

### FIX 与 SBE

Tickwire 要求支持 FIX 和 SBE。接入时应分别核对会话职责、消息编码和回报时效。例如 [Binance Spot FIX](https://github.com/binance/binance-spot-api-docs/blob/master/fix-api.md#fix-sbe) 支持文本请求搭配 SBE 响应，也支持双向 SBE。[Order Entry 可接收执行回报，Drop Copy 数据延迟一秒](https://github.com/binance/binance-spot-api-docs/blob/master/fix-api.md#fix-api-order-entry-sessions)。该市场的实时回报链路不能仅依赖 Drop Copy。
