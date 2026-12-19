# Tickwire design RFC

[简体中文](rfc.md) · **English** | [Overview](../../README.en.md) · [Constraint index](../../AGENTS.md) · [Open decisions](open-questions.en.md)

**Requirements through Q83 · 2026-12-20**

The architecture remains in the requirements phase. The decisions below describe expected behavior. Module documents define scope, exceptions and acceptance cases. [Open decisions](open-questions.en.md) cover network placement, field layouts, thresholds and performance targets.

## Trace a request from a fill

![Report RX commits fill 41 before publication 67. Execution consumes through 41 before checking the next order.](figures/report-order.en.svg)

1. Report RX commits fill 41 to the internal queue. The strategy receives it as publication 67.
2. The strategy applies the fill and receives a market update. At the next decision boundary, the framework attaches dependency 41 to the new request.
3. Execution has applied through 40. It reads 41 directly from the Exchange Report SPSC, updates trading state and checks the request. It must [fail closed](execution.en.md#ex-04) if it cannot reach the target.
4. Replay uses recorded inputs, clock values and boundaries. [Mock Exchange](logging-replay.en.md#test-01) separately tests the full protocol path with historical timing.

The [overview](../../README.en.md) covers process boundaries, [shared memory](shared-memory.en.md), [FlexModel](strategy.en.md), [order ownership](execution.en.md) and [exchange constraints](exchange-constraints.en.md). The following entries track decisions since Q47. Each question number links to its design section.

## Feed continuity and connections

| Question | Decision |
| --- | --- |
| [Q48](market-data.en.md#md-05) | Stagger reconnects. Validate the replacement before retiring the old connection. Keep the book if the stream remains continuous. |
| [Q49](market-data.en.md#md-03) | Use channel-specific sequence rules. Compile-time specialization remains an implementation option. |
| [Q50 / Q50.1 / Q50.2](market-data.en.md#md-03) | Publish valid advancing overlaps intact. Buffer genuine gaps within limits. Apply levels idempotently. Features advance on published events. |
| [Q51](market-data.en.md#md-03) | No warning during the wait by default. Immediate warnings are configurable. Both modes recover after a confirmed gap. |
| [Q52](market-data.en.md#md-05) | Track connection quality and allow configurable replacement. |

## Recording, replay and event granularity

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

## Clocks and scheduling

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

## Decision boundaries and report dependencies

| Question | Decision |
| --- | --- |
| [Q78](strategy.en.md#loop-02) | Charge budgets per logical event. A physical batch may span rounds. |
| [Q79](strategy.en.md#loop-01) | Configure boundaries by source or category. Events can force a decision. |
| [Q80](time.en.md#time-02) | Fix `decision_time()` for each decision. |
| [Q81](strategy.en.md#loop-02) | Skip decisions on empty polls by default. |
| [Q82](strategy.en.md#loop-02) | Decide on a nonempty partial batch at round end without waiting. |
| [Q83](execution.en.md#ex-03) | Attach dependencies automatically. Execution consumes through the target on the current request. Fail closed if it cannot reach the target. |
