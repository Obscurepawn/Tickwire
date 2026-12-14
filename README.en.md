# Tickwire

[简体中文](README.md) · **English** | [Design constraints](AGENTS.en.md)

Tickwire targets ultra-low-latency, high-frequency cryptocurrency trading on AWS. Market data processes own subscriptions. Each strategy builds its own features and order books. Each execution process owns the trading state that its accounts must coordinate in real time.

**Design status · 2026-12-15**

The project is in the requirements phase (P0). These documents cover decisions through Q47 and describe how to test them. There is no trading implementation or measured latency yet. [Open questions](docs/design/open-questions.en.md) start at Q48 and include outstanding implementation choices.

## From a market update to an order

![Real-time market data uses shared memory. Snapshots travel separately. Strategies send requests to Execution and receive reports from Report RX.](docs/design/figures/overview.en.svg)

The diagram follows one trading path. A strategy can read several market data queues. Several strategies can share an execution process. The shared memory (SHM) manager handles registration and discovery. Established data paths and emergency stops work even when the manager is offline.

1. A market data process checks exchange sequences and publishes complete logical events. Redundant connections for one stream race within that process. It builds no book.
2. The strategy framework aligns an on-demand snapshot with incremental updates. It updates local features using a graph built at compile time. The order book is itself an optional feature.
3. Each strategy sends orders through a dedicated queue. Execution applies any reports the request depends on before checking risk, rate limits and self-trade prevention. It owns the order lifecycle.
4. Report RX first enqueues private events for Execution. It then publishes them to the owning strategy without waiting for order state to change. It also publishes local rejections and order entry responses. [Report dependencies](docs/design/execution.en.md) keep requests triggered by fills from using stale state.

## Process boundaries

| Process | How to partition work | Constraint |
| --- | --- | --- |
| Market data | Exchange, market, instrument, stream and load | Keep redundant connections for the same logical stream in one process. |
| Strategy | Strategy instance and feature dependencies | Keep mutable books private. Build each distinct feature once per instance. |
| Execution | Real-time trading state owned by a Venue | Keep shared risk, rate limit and local self-trade prevention (STP) state in one process. |

For example, two processes can handle DepthDiff and BBO for the same instrument. Two strategies can subscribe to both and build their own books. Master accounts that could cross on the same book and require local STP belong in one execution process. Independent accounts can run in separate processes.

<a name="sys-01"></a>

## Deployment and latency constraints

- Run on AWS EC2. Use native DPDK on the network hot path. Reserve at least one elastic network interface (ENI) for the kernel network stack, which can serve the cold path.
- Isolate hot-path cores. Each of the two execution threads owns a physical core. Check the [EC2 core and thread topology](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instance-optimize-cpu.html) to avoid placing both on sibling SMT threads.
- Use C++ templates to specialize protocols, hot paths and feature graphs at compile time. Configure accounts, subscriptions, connections, core assignments and queue mappings at startup. Readers and writers can register at runtime.
- The hot path must not allocate memory dynamically. Later coding standards will cover data dependencies, cache locality, cold branches and inlining. [Open questions](docs/design/open-questions.en.md) cover the remaining rules, measurement boundaries and latency budgets.

## Design documents

| Document | What it covers |
| --- | --- |
| [Market data and synchronization](docs/design/market-data.en.md) | Events, snapshot alignment, gaps, reordering and sequence resets |
| [Strategy and FlexModel](docs/design/strategy.en.md) | Book ownership, compile-time pruning and feature readiness |
| [Shared memory](docs/design/shared-memory.en.md) | Queue ownership, slow readers, full queues and recovery |
| [Execution and reports](docs/design/execution.en.md) | Account placement, thread ownership and requests that depend on fills |
| [Exchange rules](docs/design/exchange-constraints.en.md) | How exchange rules constrain Venue boundaries and protocol selection |
| [Open questions and validation](docs/design/open-questions.en.md) | Q48–Q53 and decisions for later design phases |
