# Timestamps and timers

[简体中文](time.md) · **English** | [Design RFC](rfc.en.md) · [Market data](market-data.en.md) · [Event loop](strategy.en.md#loop-01) · [Replay](logging-replay.en.md)

A market update may span packets. A decision may depend on several events. Tickwire distinguishes message receipt, event dispatch and the start of a decision.

<a name="time-01"></a>

## When a message arrives

Redundant connections race for the same logical stream. The first event eligible for publication after decoding and protocol checks wins. It carries the receive time from its own connection. Publication does not wait for other connections to compare timestamps.

![A receives all bytes at 100 ns and is ready at 350 ns. B receives them at 120 ns and wins at 250 ns.](figures/receive-time.en.svg)

The example uses one time base. A finishes receiving first, but B finishes processing first. B’s published event carries 120 ns as its receive time. Neither A’s 100 ns nor B’s 250 ns qualifies.

| Time | Meaning |
| --- | --- |
| Exchange Time | The source timestamp with the meaning defined by the exchange channel |
| Receive Time | The latest arrival of any data required to complete the message on the winning connection |
| Publish Time | The time the writer commits the event to SHM, collected when needed |

Suppose a missing middle packet arrives after the packet containing the end of the message. The middle packet determines the receive time. Account for all TCP, TLS and application data needed to reconstruct the message. Several trades in one physical batch may share a receive time. Dispatch each trade separately.

Prefer CPU counters on the hot path. Calibrate them on the cold path. Use hardware RX timestamps where available. [AWS timestamps individual packets](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/set-time.html). Verify [DPDK ENA support](https://doc.dpdk.org/guides/nics/ena.html) on the target instance. Check time bases, conversion error and drift before measuring across clocks or cores. Clock sources, calibration methods and error budgets remain open.

<a name="time-02"></a>

## Which time the strategy reads

These names describe semantics. The C++ interface remains open. Strategies can explicitly choose exchange time, receive time or a local time supplied by the framework.

| Name | Sampling point | Repeated reads |
| --- | --- | --- |
| `event_time()` | Start of dispatch for one logical event | Fixed for that event’s feature updates and strategy processing |
| `decision_time()` | Start of a trading decision | Fixed throughout that decision, even after several events |
| `now()` | Each call | May change. Replay returns recorded values in call order. |

Collect, store and transport times according to business needs. Preserve the meaning of exchange and receive times for market data. Compiling out performance probes removes their dedicated clock reads, storage, branches and recording. Keep any value needed for business logic or replay.

Deterministic recording captures every time input that affects features, decisions or order behavior, in actual use order. Log filters and performance sampling must preserve those inputs. Prefer fixed event time during event handling. If two calls to `now()` straddle a timeout, replay must reproduce both values and the resulting decision.

<a name="time-03"></a>

## Timers run on the strategy thread

The framework schedules timers locally in the existing strategy event loop. Checking and firing timers requires no IPC, system calls or extra thread. When a strategy uses no timers, compile out every timer check and its dedicated state.

Each timer event can enter FlexModel with its identity, scheduled time and actual firing time. Configure missed periods independently for each periodic timer. Suppose a timer runs every 100 μs. The thread handles the first event at 100 μs and resumes polling at 450 μs.

| Policy | Example behavior |
| --- | --- |
| Catch Up | Deliver the three events scheduled for 200, 300 and 400 μs in order. |
| Coalesce | Fire once with the number of missed periods. |
| Skip | Skip missed periods and wait until 500 μs. |
| Fail | Report the timeout and invoke the configured error handling. |

The [polling configuration](strategy.en.md#loop-01) orders timers relative to reports and market data. Replay follows the actual firing order and decision boundaries. The timer data structure remains open.
