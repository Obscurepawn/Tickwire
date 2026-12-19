# Binary logging and deterministic replay

[简体中文](logging-replay.md) · **English** | [Design RFC](rfc.en.md) · [Event loop](strategy.en.md#loop-01) · [Clocks](time.en.md)

A strategy may cancel an order if a timeout arrives before a fill. Separate feed logs cannot reconstruct which event the strategy saw first. When recording is enabled, the strategy captures its complete inputs, their processing order and the actual decision boundaries.

<a name="log-01"></a>

## Two loggers share storage capabilities

Market data, strategy and execution processes can all use the shared logging infrastructure. The Binary Logger writes structured records to local disk. Event recording uses this same logger. The Readable Logger formats text in the background. Both loggers belong in a common directory alongside SHM. The module design will specify directory names and storage interfaces.

| Stage | Behavior |
| --- | --- |
| Build | Compile out disabled features and log levels, including code, argument evaluation, branches, dedicated buffers and other resources. |
| Hot path | Submit records to preallocated storage. Avoid per-record runtime level checks. Keep text formatting, disk writes and unbounded waits off this path. |
| Background | Filter diagnostics within the compiled levels, format text and write asynchronously. The producer still pays for argument evaluation and enqueueing before filtering. |

<a name="log-02"></a>

## What each process records

**Recording is off by default.** With deterministic recording enabled, logging levels, sampling and performance probes must preserve every required input. The following table separates the three purposes. Field layouts and file formats remain open.

| Process | Question | Records |
| --- | --- | --- |
| Market data | Which connection delivered a valid update? What was published? | Possible records include raw messages, connection IDs, sequence ranges, receive times and publication order. |
| Strategy | What did the strategy observe? Where did it decide? | Complete event payloads, dispatch order and actual decision boundaries. Include snapshots, timers, trading reports, time inputs and relevant configuration changes. |
| Execution | When did an order pass its checks? How did state change? | Possible records include requests, risk checks, submissions, responses, fills and order transitions. |

Reliability depends on the recording purpose. If buffers fill, storage runs out or writes fail, ordinary research recording stops by default. It raises an alert and marks the affected interval incomplete. Trading continues. Stricter configurations may stop affected trading. No mode may certify a replay that lacks required inputs. How to preserve failure markers when the disk cannot accept writes remains open.

<a name="replay-01"></a>

## L2 replay reproduces strategy decisions

L2 here denotes the replay target, separate from Level 2 market depth. The first release replays from the initial state without checkpoints. Live and replay runtimes use the same strategy implementation with different compile-time bindings. Replay must never send live orders.

![The strategy records events, clock reads and decision boundaries in observed order. Replay compares features and orders without live order entry.](figures/replay.en.svg)

1. Match the live strategy build, environment, configuration and initial state. Complete strategy inputs remove the need to reconstruct events from upstream queue references.
2. Deliver each logical event in observed order. Replay timers, clock reads and any external inputs that affect behavior. Include random values or reproducible generator state where applicable.
3. Invoke decisions at recorded boundaries. Queue availability can differ even with the same polling budgets. Replay must not reconstruct batches from offline queue readiness.
4. Compare logical book state, feature validity, integer values, timer order and the business fields and order of trading instructions. Floating-point results must match bit for bit under the same build and environment. Report a divergence if clock reads differ in count or order.

Suppose a live strategy sees update A, a timer, then update B. It first decides just after the timer. Delivering B before that decision must fail validation even if both runs finish with identical books. L2 does not require reproducing network races or operating system scheduling.

<a name="test-01"></a>

## Mock Exchange tests the full path

Mock Exchange is a dedicated test component. It simulates TCP, TLS and WebSocket behavior, reproduces historical feed timing, accepts orders and cancellations, and sends reports including fills. It exercises the actual networking, market data, strategy and execution paths for latency and regression tests.

Strategy replay checks decisions under identical observed inputs. Mock Exchange tests how network and process interactions affect behavior and latency. [Open questions](open-questions.en.md) cover timing tolerances, workloads and measurement boundaries.
