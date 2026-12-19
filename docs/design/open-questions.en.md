# Open questions and validation plan

[简体中文](open-questions.md) · **English** | [Overview](../../README.en.md) · [Market data](market-data.en.md) · [Shared memory](shared-memory.en.md) · [Execution](execution.en.md)

<a name="q48"></a>

The [decision index](rfc.en.md#decisions) covers Q48 through Q83. The questions below concern unresolved choices and validation. Examples do not set production defaults. Use the [proposal template](rfc-template.en.md) to bring a specific design to review.

<a name="network"></a>

## Next topic · Native DPDK on AWS

The [deployment requirements](../../README.en.md#sys-01) reserve at least one ENI for the kernel. The hot path uses native DPDK. These constraints leave several choices open.

| Decision | What to verify |
| --- | --- |
| Network ownership | Which processes need their own ENIs? Can the two execution threads safely use distinct queues on one port? |
| Connection placement | Can the chosen instance and driver deliver traffic for each session to its owning core? What happens after reconnects? |
| Protocols | Where do TCP, TLS, WebSocket, FIX sessions and SBE processing run? Which tasks may use the kernel? |
| Time | Which hardware timestamps are available? What clock error and conversion overhead can measurements tolerate? |

<a name="interfaces"></a>

## Open interface decisions

- **Execution.** Can the logical cursor of the Exchange Report SPSC represent `required_report_seq` within its scope? Define how to encode dependencies on multiple streams. The [direct consumption rule](execution.en.md#ex-03) is settled.
- **Event loop.** Choose polling budgets, precedence for simultaneous boundaries and scheduling limits that prevent starvation. Decide how to preserve unread trades in a partially consumed record.
- **Market data.** Set reorder limits and connection replacement thresholds. Define safe handling for feeds without a reliable event identity.
- **Logging and tests.** Choose record layouts, durability levels and incomplete-log markers. Set timing tolerances for Mock Exchange and define the comparison method for replay.
- **FlexModel.** Compare graph construction costs, state layout and dispatch code size. Measure updates and queries separately across graph sizes and query frequencies. Keep event history and feature identity unchanged.

## Remaining design work

| Phase | Scope |
| --- | --- |
| P0 Requirements | Select initial exchanges, markets, channels, and trading protocols. Define instrument counts, connection counts, peak rates, burst duration, and capacity targets. Set measurement boundaries and latency budgets for market data to order submission and report receipt to strategy delivery. |
| P1 Architecture | Select EC2 instances and map cores, NIC queues, connections, and shards. Define report timeouts and when a failure affects one strategy or the entire Venue. |
| P2 Coding standards | Hot paths already prohibit dynamic allocation. Specify when to force inlining and when to isolate errors in separate functions with inlining disabled. Define checks for cache layout and data dependencies. |
| P3 Modules and interfaces | Compare a variable-length byte ring with separate descriptor and payload rings. Define event size limits, wraparound handling, and reference lifetimes. Specify how to reconcile missing reports and recover after restart. |
| P4 Validation design | Define correctness tests, fault injection, benchmarks, and acceptance thresholds. |
| P5 Implementation | Build modules in dependency order. Run acceptance tests and optimize based on measurements. |

<a name="validation"></a>

## Validation plan

Compare only designs that pass the same [cross-module acceptance scenarios](rfc.en.md#acceptance). Report the start and end events, time source, units, workload and environment for each measurement. Identify whether data came from Mock Exchange, offline replay or live trading. Latency targets and pass thresholds remain open.

- **Safe reads.** Zero-copy reads are the optimization goal. Include copies into preallocated local buffers in the benchmark. Both approaches must demonstrate safe concurrent access. If an overwrite occurs during a read, no partial batch may reach FlexModel.
- **Polling multiple queues.** The performance target is 2–8 strategies per execution process. This range imposes no hard limit. Compare polling policies with identical core affinity, compiler flags, and workloads. Cover sparse traffic, concentrated bursts, and a single slow strategy. Measure P50, P99, and P99.9 latency, throughput, and queue backlog separately for order submission, cancellation, and report delivery.
- **Recovery and isolation.** Inject Writer restarts, queue generation changes, stale snapshots, report backlogs, and stalled strategy readers. Verify safe takeover, per-Stream recovery, and the scope of trading halts. Use the acceptance scenarios for [shared memory](shared-memory.en.md) and [execution](execution.en.md).
