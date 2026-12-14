# Tickwire design constraints

[简体中文](AGENTS.md) · **English** | [Overview](README.en.md) · [Open questions](docs/design/open-questions.en.md)

This index lets developers and agents look up confirmed behavior. Both languages use the same IDs. Follow an ID for conditions, exceptions and examples. Acceptance scenarios describe expected behavior. The project is still in the requirements phase.

| ID | Confirmed constraint |
| --- | --- |
| [SYS-01](README.en.md#sys-01) | Use native DPDK on the hot path and reserve at least one ENI for the kernel. Never allocate dynamically on the hot path. |
| [MD-01](docs/design/market-data.en.md#md-01) | Shard by stream. Keep redundant connections for one logical subscription in one market data process. |
| [MD-02](docs/design/market-data.en.md#md-02) | Identify the source of every event. Use fixed-point prices and quantities. Apply each `DepthDiff` as one batch. |
| [MD-03](docs/design/market-data.en.md#md-03) | Handle gaps, reordering and resets per channel. Invalidate only streams with unproven continuity and their dependents. |
| [MD-04](docs/design/market-data.en.md#md-04) | Buffer deltas before fetching snapshots over HTTP or TCP. Match stream, epoch and request ID. |
| [FX-01](docs/design/strategy.en.md#fx-01) | Only the strategy framework builds features and books. Reuse identical nodes within an instance. Keep mutable books private. |
| [FX-02](docs/design/strategy.en.md#fx-02) | Reduce the graph at compile time. Unused features incur no storage or execution cost. |
| [FX-03](docs/design/strategy.en.md#fx-03) | Propagate validity through dependencies. A book snapshot cannot restore lost feature history. |
| [SHM-01](docs/design/shared-memory.en.md#shm-01) | Broadcast readers must detect overwrites. Trading SPSC queues must preserve unread messages. |
| [SHM-02](docs/design/shared-memory.en.md#shm-02) | The manager handles registration and discovery. Established channels survive its exit. |
| [SHM-03](docs/design/shared-memory.en.md#shm-03) | Only rebuilding or reinitializing a queue changes its generation. Assess safe takeover and feed continuity separately. |
| [EX-01](docs/design/execution.en.md#ex-01) | Shard independent master accounts. Keep shared real-time trading state within one execution process. |
| [EX-02](docs/design/execution.en.md#ex-02) | Execution owns trading state. Report RX alone writes strategy reports. Each thread owns a physical core. |
| [EX-03](docs/design/execution.en.md#ex-03) | Use `exchange_event_seq` for request dependencies. Never substitute `publication_seq`. |
| [EX-04](docs/design/execution.en.md#ex-04) | Keep the kill switch independent. On report failure, block affected new orders and continue cancellations and reconciliation by default. |

## Reviewing a change

- For reports, distinguish enqueueing, applying state and delivering the event. Use 41 and 67 in [EX-03](docs/design/execution.en.md#ex-03) to check the sequence domains.
- For recovery, check queue takeover in [SHM-03](docs/design/shared-memory.en.md#shm-03) and continuity per stream in [MD-03](docs/design/market-data.en.md#md-03).
- [Exchange rules](docs/design/exchange-constraints.en.md) explain the design. Example values, candidate layouts and [Q48–Q53](docs/design/open-questions.en.md#q48) set no production defaults.
