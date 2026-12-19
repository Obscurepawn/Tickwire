# Tickwire design RFC

[简体中文](rfc.md) · **English** | [Overview](../../README.en.md) · [Constraint index](../../AGENTS.md) · [Open decisions](open-questions.en.md)

| Field | Current status |
| --- | --- |
| ID and status | `RFC-0001` · Living baseline of confirmed requirements · Updated 2026-12-20 |
| Decision history | [Design through Q47](https://github.com/Obscurepawn/Tickwire/commit/05dbc745d9c9b3fc3ea8c14c0f85f811013e542a) and [revision through Q83](https://github.com/Obscurepawn/Tickwire/commit/076f7b25b680b025d049f3ade4daa956557cc299) |
| Implementation | P0 requirements analysis. No trading implementation, latency measurements or completed acceptance tests yet. |
| Navigation | [Trade-offs](#tradeoffs) · [Acceptance scenarios](#acceptance) · [Decision index](#decisions) · [Open questions](open-questions.en.md) · [Proposal template](rfc-template.en.md) |

## Problem and scope

A strategy can see a fill before Execution updates its position. How can it react immediately while the next order still uses current risk state? Similar ordering issues arise when merging feeds, batching decisions and replaying a session.

**Correctness and low latency share top priority.** The design identifies who writes each state, when readers can use it and who stops trading after a gap. The sections linked from the [constraint index](../../AGENTS.md) define the rules. Question numbers trace the discussion. Constraint IDs locate the current contract.

**The first release excludes** coordination of subaccounts under one master, cross-process coordination of IP rate limits and replay from checkpoints. [Network placement](open-questions.en.md#network), [message layouts](open-questions.en.md#interfaces) and [performance targets](open-questions.en.md#validation) remain open. Sequence numbers and batch sizes below are examples.

## Trace a request from a fill

![Report RX commits fill 41 before publication 67. Execution consumes through 41 before checking the next order.](figures/report-order.en.svg)

1. [Report RX](execution.en.md#ex-02) commits fill 41 to the Exchange Report SPSC before publishing it to the owning strategy. The strategy sees `publication_seq = 67` because its queue also carries local reports.
2. The strategy applies the fill and receives a market update. At the next [decision boundary](strategy.en.md#loop-01), the framework attaches `required_report_seq = 41` to the dependent request. The private stream might never reach 67.
3. [Execution](execution.en.md#ex-03) has applied through 40. It reads 41 inline and updates trading state before checking the request. If the target remains unreachable after checking the committed position, it must [fail closed](execution.en.md#ex-04).
4. Replay uses recorded inputs, clock values and boundaries. [Mock Exchange](logging-replay.en.md#test-01) separately tests the full protocol path with historical timing.

<a name="tradeoffs"></a>

## Design trade-offs

| Decision | Alternative and consequence | Cost of the chosen design |
| --- | --- | --- |
| [Allow broadcast overwrites](shared-memory.en.md#shm-01) | Waiting for every reader lets the slowest strategy stall publication. | Each reader must detect overwrites and reject damaged batches before invoking features. |
| [Build books per strategy](strategy.en.md#fx-01) | A mutable book shared across processes requires coordination of reads and update visibility. | Strategies spend memory and CPU maintaining independent copies. |
| [Publish after enqueueing](execution.en.md#ex-03) | Waiting for Execution to acknowledge each update adds another handoff before the strategy sees the fill. | Three queues must preserve causal order. Execution may have to consume reports before checking an order. |
| [Record actual decision boundaries](logging-replay.en.md#replay-01) | Per-queue ordering alone lets replay make decisions after different events. | Recording uses extra bandwidth. Missing inputs prevent the strategy from certifying a complete replay. |

<a name="acceptance"></a>

## Cross-module acceptance scenarios

These scenarios describe planned tests. Each row links an observable outcome to its governing constraints.

| Input or fault | Expected outcome | Constraints |
| --- | --- | --- |
| After queue replacement, only stream A can establish continuity. | Reposition the reader. Preserve A, invalidate B and its dependents. If B needs a book, buffer deltas before requesting a snapshot. | [SHM-03](shared-memory.en.md#shm-03) · [MD-03](market-data.en.md#md-03) · [MD-04](market-data.en.md#md-04) · [FX-03](strategy.en.md#fx-03) |
| Five trades arrive in one round. The batch limit is three. No events force a decision. The next round is empty. | Update five times. Decide after trades three and five. Skip the empty round by default. Replay must reproduce both boundaries. | [MD-02](market-data.en.md#md-02) · [LOOP-02](strategy.en.md#loop-02) · [REPLAY-01](logging-replay.en.md#replay-01) |
| An order requires 41. Execution has applied through 42. | Check the order directly. Do not reapply 41 or consume another report for this dependency. | [EX-03](execution.en.md#ex-03) |
| An order requires 41. Execution has applied 40 and still cannot read 41 after checking the committed position. | Block submission and stop affected trading. Never spin indefinitely or defer the order. Keep the kill switch available. | [EX-03](execution.en.md#ex-03) · [EX-04](execution.en.md#ex-04) |
| A disk write fails during research recording, losing a clock read that affects a decision. | By default, stop recording, alert and mark the gap. Trading can continue. The incomplete interval fails replay validation. | [TIME-02](time.en.md#time-02) · [LOG-02](logging-replay.en.md#log-02) · [REPLAY-01](logging-replay.en.md#replay-01) |

Use the [validation plan](open-questions.en.md#validation) for latency studies. Verify equivalent inputs, state and decisions before comparing latency across the same measurement boundaries.

<a name="decisions"></a>

## Decision index

The [overview](../../README.en.md) describes process boundaries. [Exchange rules](exchange-constraints.en.md) explain account and protocol constraints. The following entries trace Q48–Q83 to the relevant sections. Implementation options remain open where indicated.

### Feed continuity and connections

| Question | Decision |
| --- | --- |
| [Q48](market-data.en.md#md-05) | Stagger reconnects. Validate the replacement before retiring the old connection. Keep the book if the stream remains continuous. |
| [Q49](market-data.en.md#md-03) | Use channel-specific sequence rules. Compile-time specialization remains an implementation option. |
| [Q50 / Q50.1 / Q50.2](market-data.en.md#md-03) | Publish valid advancing overlaps intact. Buffer genuine gaps within limits. Apply levels idempotently. Features advance on published events. |
| [Q51](market-data.en.md#md-03) | No warning during the wait by default. Immediate warnings are configurable. Both modes recover after a confirmed gap. |
| [Q52](market-data.en.md#md-05) | Track connection quality and allow configurable replacement. |

### Recording, replay and event granularity

| Question | Decision |
| --- | --- |
| [Q53](logging-replay.en.md#log-02) | Support local binary recording in market data, strategy and execution processes. |
| [Q54](logging-replay.en.md#log-01) | Provide binary and readable logging. Event recording reuses the Binary Logger. |
| [Q55](logging-replay.en.md#log-02) | Choose reliability by log purpose. |
| [Q56](logging-replay.en.md#replay-01) | Require L2 replay of strategy decisions in the first release. |
| [Q57](market-data.en.md#md-02) | Dispatch independent trades individually. Apply each logical DepthDiff atomically. |
| [Q58](strategy.en.md#loop-01) | The framework schedules updates and decision callbacks. The strategy decides whether to trade. |
| [Q59](logging-replay.en.md#log-02) | Recording defaults to off. When enabled, the strategy records complete inputs in observed order. |
| [Q60](time.en.md#time-02) | The framework supplies time inputs that affect decisions. |
| [Q61](logging-replay.en.md#replay-01) | Match features, timers and orders under the same build and environment. Compare floating-point results bit for bit. |
| [Q62](logging-replay.en.md#log-01) | Prune logging at compile time. Filter retained diagnostics in the background. |
| [Q63](logging-replay.en.md#log-01) | Format readable logs asynchronously. Correctness and latency share top priority. |
| [Q64](logging-replay.en.md#log-02) | On research recording failure, alert, mark the gap and stop recording by default. Trading continues. |
| [Q65](logging-replay.en.md#replay-01) | Live and replay share strategy code. Replay cannot submit live orders. |
| [Q66](logging-replay.en.md#replay-01) | Replay starts from the initial state. The first release has no checkpoints. |

### Clocks and scheduling

| Question | Decision |
| --- | --- |
| [Q67](time.en.md#time-01) | Prefer CPU counters on the hot path. Calibrate on the cold path. |
| [Q68](time.en.md#time-02) | Preserve exchange and receive time semantics. Carry other times as needed. Compile out performance-only probes. |
| [Q69](time.en.md#time-02) | Strategies explicitly select time semantics. |
| [Q70](time.en.md#time-02) | Distinguish fixed event time from a fresh clock read. |
| [Q71](time.en.md#time-03) | Schedule timers on the strategy thread without IPC or system calls. Dispatch them to FlexModel. Remove checks when unused. |
| [Q72](time.en.md#time-02) | Fix `event_time()` at dispatch for each logical event. |
| [Q73](time.en.md#time-01) | Use the arrival time of the last required data. |
| [Q74](market-data.en.md#md-05) | Choose the first decoded, valid copy eligible for publication. |
| [Q75](time.en.md#time-02) | Prefer fixed event time. Record and replay all consequential clock reads in use order. |
| [Q76](strategy.en.md#loop-01) | Configure order, budgets and boundaries at compile time. Update state before deciding. Record the actual boundaries. |
| [Q77](time.en.md#time-03) | Configure missed periods separately for each timer. |

### Decision boundaries and report dependencies

| Question | Decision |
| --- | --- |
| [Q78](strategy.en.md#loop-02) | Charge budgets per logical event. A physical batch may span rounds. |
| [Q79](strategy.en.md#loop-01) | Configure boundaries by source or category. Events can force a decision. |
| [Q80](time.en.md#time-02) | Fix `decision_time()` for each decision. |
| [Q81](strategy.en.md#loop-02) | Skip decisions on empty polls by default. |
| [Q82](strategy.en.md#loop-02) | Decide on a nonempty partial batch at round end without waiting. |
| [Q83](execution.en.md#ex-03) | Attach dependencies automatically. Execution consumes through the target on the current request. Fail closed if it cannot reach the target. |
