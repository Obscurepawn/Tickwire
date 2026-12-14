# Open questions and validation plan

[简体中文](open-questions.md) · **English** | [Overview](../../README.en.md) · [Market data](market-data.en.md) · [Shared memory](shared-memory.en.md) · [Execution](execution.en.md)

The requirements discussion has reached Q47. Q48–Q53 remain open. None of the options below has a default.

<a name="q48"></a>

## Resume at Q48

| Question | Established constraint | What remains open |
| --- | --- | --- |
| Q48 Connection rotation | One market data process manages redundant connections for the same Stream. | Should connections rotate proactively? When should old and new connections overlap? When can a new connection join the race and the old one retire? |
| Q49 Deduplication | Deduplication and sequence checks must respect each channel’s semantics. | Should different Stream types use different algorithms? How should redundant connections work when the channel provides no reliable event identity? |
| Q50 Overlapping ranges | A DepthDiff batch must reach the strategy intact. | After publishing through 105, how should the process handle `[104, 107]` from another connection? What does the overlap mean for Features that depend on event history? |
| Q51 Waiting for missing events | Event 102 can wait for 101 within time and capacity bounds. | Should the strategy receive a warning during that wait? Can a decision triggered by another Stream use the last complete book? Should each strategy choose? |
| Q52 Connection quality | Multiple connections can race to deliver the same Stream. | Which latency, loss, and race statistics should Tickwire collect? Should these measurements trigger connection replacement or changes in connection count? |
| Q53 Recording and replay | Each queue preserves publication order. A strategy can read several queues. | Is deterministic replay required? Which inputs should it capture? Must it preserve how the strategy interleaved queue reads, snapshots, timers, and execution reports? |

## Remaining design work

| Phase | Scope |
| --- | --- |
| P0 Requirements | Select initial exchanges, markets, channels, and trading protocols. Define instrument counts, connection counts, peak rates, burst duration, and capacity targets. Set measurement boundaries and latency budgets for market data to order submission and report receipt to strategy delivery. |
| P1 Architecture | Select EC2 instances and map cores, NIC queues, connections, and shards. Define report timeouts and when a failure affects one strategy or the entire Venue. |
| P2 Coding standards | Hot paths already prohibit dynamic allocation. Specify when to force inlining and when to isolate errors in separate functions with inlining disabled. Define checks for cache layout and data dependencies. |
| P3 Modules and interfaces | Compare a variable-length byte ring with separate descriptor and payload rings. Define event size limits, wraparound handling, and reference lifetimes. Specify how to reconcile missing reports and recover after restart. |
| P4 Validation design | Define correctness tests, fault injection, benchmarks, and acceptance thresholds. |
| P5 Implementation | Build modules in dependency order. Run acceptance tests and optimize based on measurements. |

## Validation plan

- **Safe reads.** Zero-copy reads are the optimization goal. Include copies into preallocated local buffers in the benchmark. Both approaches must demonstrate safe concurrent access. If an overwrite occurs during a read, no partial batch may reach FlexModel.
- **Polling multiple queues.** The performance target is 2–8 strategies per execution process. This range imposes no hard limit. Compare polling policies with identical core affinity, compiler flags, and workloads. Cover sparse traffic, concentrated bursts, and a single slow strategy. Measure P50, P99, and P99.9 latency, throughput, and queue backlog separately for order submission, cancellation, and report delivery.
- **Recovery and isolation.** Inject Writer restarts, queue generation changes, stale snapshots, report backlogs, and stalled strategy readers. Verify safe takeover, per-Stream recovery, and the scope of trading halts. Use the acceptance scenarios for [shared memory](shared-memory.en.md) and [execution](execution.en.md).
