# How exchange rules shape Venue boundaries

[简体中文](exchange-constraints.md) · **English** | [Overview](../../README.en.md) · [Execution](execution.en.md)

This review draws on public rules from seven exchanges as of 2026-12-15. The examples do not indicate current integrations or planned support for the first release. Account modes, protocols, and quotas depend on region, account tier, and permissions. Verify them for each account before integration.

## How to group accounts

Tickwire prioritizes unified trading accounts (UTA) and portfolio margin. The first release uses one trading account per master account. It does not manage multiple subaccounts under one master account. An execution process can manage several master accounts, or deployments can distribute them across processes.

**One execution process must manage accounts that share live risk or rate limit state**. The same rule applies to accounts that require joint local self-trade prevention (STP) checks.

![Master accounts A and B share an execution process for local STP. Independent master account C can run in a separate process.](figures/venue.en.svg)

First identify which trading activities can modify the same state. Then check the scope of each exchange rule. A Venue can have several independent rate counters, risk checks, and trading sessions.

## Which state must stay together

### Binance

[Portfolio Margin](https://www.binance.com/en/portfolio-margin) lets Cross Margin, USDⓈ-M Futures, and COIN-M Futures share collateral. Checking each product against the full available balance could commit the same collateral more than once. [API limits](https://developers.binance.com/en/docs/products/derivatives-trading-portfolio-margin/general-info) count orders per account and request weight per IP address. The first release does not coordinate IP limits across processes. Check the public source IP after distributing master accounts across processes.

### OKX

[Portfolio margin](https://www.okx.com/help/portfolio-margin-mode-cross-margin-trading-risk-unit-merge) can group perpetual futures, expiry futures, and options on the same underlying asset for risk calculations. [Trading limits](https://www.okx.com/docs-v5/en/#overview-rate-limits-trading-related-apis) generally apply per user and instrument, or per user and instrument family for options. REST and WebSocket share the relevant limits. Order placement, amendment, and cancellation each have separate counters. Risk checks and rate limits therefore need different grouping rules.

When strategies share an account, check the cancellation scope. Without a `tag`, [Cancel All After](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-cancel-all-after) covers pending orders across all order books for that account. Using it for one failed strategy could cancel other strategies’ orders.

### Bitget

[UTA Multi-Asset Margin Mode](https://www.bitget.com/docs/uta/uta-intro) allows products to share margin. [Institutional limits for MM/PRO accounts](https://www.bitget.com/docs/uta/rate-limit/institutional/institutional-rate-limit) count spot and futures requests separately. [Spot and spot margin share an order book](https://www.bitget.com/support/articles/12560603828286). Their orders can match on the same pair, so local STP must check both together.

### Bybit

[UTA 2.0 cross margin and portfolio margin](https://bybit-exchange.github.io/docs/v5/acct-mode) let spot, linear contracts, inverse contracts, and options share margin. Changes to [SMP trading groups](https://bybit-exchange.github.io/docs/v5/smp) affect only new orders. For resting orders, assess self-trade risk using the group membership in effect at submission.

### KuCoin

[UTA V2](https://www.kucoin.com/docs-new/v2/rest/ua/place-order) accepts spot, margin, and futures orders through one endpoint. The `tradeType` field identifies the product. Open orders count against both UID and trading pair limits. Under [UTA trading limits](https://www.kucoin.com/docs-new/rate-limit-rule-uta), REST and WebSocket share the relevant request quotas. Track open orders separately from request rates.

## How protocol choice affects execution

### Deribit

Authorized accounts can use the standard API and Starbase for the same Portfolio. Both paths [share positions, balances, and margin](https://docs.deribit.com/starbase/account-model) but have separate trading quotas. The standard private WebSocket order feed omits open Starbase orders and their lifecycle events. Use the originating SBE session or FIX Drop Copy for those events. Failure handling must cover every entry path. [Portfolio Lock](https://docs.deribit.com/starbase/portfolio-management) blocks direct access orders only, leaving ordinary REST order entry available.

### Kraken

The [spot trading engine](https://docs.kraken.com/exchange/guides/general/ratelimits) keeps a decaying counter for each pair across REST, WebSocket, and FIX. Amendment and cancellation costs also depend on how long the order has rested on the book. Preserve the counter when switching protocols. The execution thread needs access to the relevant timestamps in each order record.

### FIX and SBE

Tickwire requires support for FIX and SBE. Check session roles, message encoding, and report latency for each integration. [Binance Spot FIX](https://github.com/binance/binance-spot-api-docs/blob/master/fix-api.md#fix-sbe) supports text requests with SBE responses and SBE in both directions. [Order Entry receives execution reports, and Drop Copy has a one-second delay](https://github.com/binance/binance-spot-api-docs/blob/master/fix-api.md#fix-api-order-entry-sessions). Real-time reporting on Binance Spot cannot rely on Drop Copy alone.
