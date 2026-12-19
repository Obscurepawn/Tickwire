# Execution and order reports

[简体中文](execution.md) · **English** | [Overview](../../README.en.md) · [Shared memory](shared-memory.en.md) · [Exchange rules](exchange-constraints.en.md)

In the first release, each execution process has two hot-path threads, each on a dedicated physical core. **Only Execution updates core trading state. Only Report RX writes to the queues that deliver reports to strategies.** A strategy can receive a fill before Execution updates the order. Execution must apply that fill before checking a dependent request.

<a name="ex-01"></a>

## Venues and account sharding

A Venue groups orders, rate limits, risk controls, and self-trade prevention (STP) under one execution process. A Venue can be configured to span several markets and trading gateways. Tickwire prioritizes unified trading accounts (UTA) and portfolio margin. It must support FIX and SBE. The exchange determines which sessions and encodings can be combined.

Tickwire partitions work by master account. Each master account uses one trading account. The first release excludes coordination among multiple subaccounts under one master account. One process can manage multiple master accounts. Independent master accounts can also run in separate processes.

Trading activity that shares real-time risk or rate-limit state must stay in one process. Suppose orders from master accounts A and B can match on the same book and require joint local STP checks. Both accounts must run in the same process. Execution checks its own live and in-flight orders and enables native STP where available. Processes do not synchronize this state in real time. The first release excludes coordination of IP rate limits across processes.

<a name="ex-02"></a>

## Request and report paths

Each strategy has two dedicated shared memory (SHM) queues per execution process, one for requests and one for reports. Each queue has a single producer and a single consumer (SPSC). An execution process serving N strategies connects to 2N such queues. Two additional SPSC queues carry reports between its threads.

![Execution handles requests and order responses. Report RX receives private events and publishes all strategy reports. Two SPSC queues connect the threads in opposite directions.](figures/execution.en.svg)

Execution handles strategy requests, Order Entry responses, and private events. Only Execution updates the order management system (OMS), risk management system (RMS), STP state, and rate limiters. The OMS tracks order ownership, in-flight requests, and the entire order lifecycle. Strategies can maintain local views from their reports.

- **Private reports** flow from Report RX to Execution. Report RX receives, decodes, and normalizes private WebSocket events, removing duplicates as needed. It must successfully enqueue each event on the Exchange Report SPSC before publishing it directly to the target strategy. It need not wait for Execution to update the OMS or acknowledge the event.
- **Local reports and Order Entry responses** flow from Execution to Report RX. Execution writes local risk, STP, and rate-limit rejections to the Local Report SPSC. It also sends Order Entry acknowledgements and rejections through this queue. Report RX routes and publishes them.
- **Order ownership** uses the Strategy ID embedded in the Client Order ID where the protocol permits. When a report contains only the Exchange Order ID, Report RX needs a separate mapping to find the owning strategy. It must never read mutable OMS state concurrently with Execution.

Both internal queues use preallocated storage. Neither may overwrite unread events. The threads must never spin indefinitely waiting for each other. The first release has no separate publisher or single-thread mode.

The diagram shows fills arriving over a private WebSocket. Some exchanges deliver fills on the originating order session, as [Deribit Starbase](https://docs.deribit.com/starbase/gateway-connectivity) does. Order attribution, deduplication across channels, and dependency sequencing for these fills remain open for each protocol.

<a name="ex-03"></a>

## How the strategy framework tracks report dependencies

When a strategy incorporates a private report into its state, the strategy framework records the report’s `exchange_event_seq`. It tracks progress separately for each execution instance, private stream, and restart epoch. Only numbers from the same instance, stream, and epoch are comparable. The framework retains this progress across decisions. When submitting an order, it automatically sets `required_report_seq` to the latest applicable sequence number.

| Sequence | Scope and purpose |
|---|---|
| `exchange_event_seq` | Event number within one execution instance, private report stream, and restart epoch |
| `publication_seq` | Publication number for one strategy report queue, including local reports, used to detect gaps |
| `last_applied_report_seq` | Highest event number Execution has applied without gaps on the corresponding private stream |
| `required_report_seq` | Private event number required by a request, scoped to the same execution instance, stream, and epoch |

One private stream can carry reports for several strategies. Suppose events 39 and 41 belong to strategy A and event 40 belongs to B. The jump in `exchange_event_seq` from 39 to 41 alone does not imply that A missed a report. A checks its own `publication_seq` for gaps in delivery. This number includes local reports, so the private stream may never reach it. A request must never depend on `publication_seq`.

If `last_applied_report_seq < required_report_seq`, Execution consumes reports in order from the Exchange Report SPSC while handling the current order. This requires no separate Deferred Request Queue. Execution advances `last_applied_report_seq` only after completing each report’s updates to the OMS, RMS, STP, and other trading state. Once it reaches the target, Execution checks the current order against the updated state. The independent Kill Switch must be able to stop trading without waiting for Execution to reach the target.

Report RX must commit each report to the Exchange Report SPSC before publishing it to the strategy’s report queue. The strategy incorporates the report into its state before submitting a dependent order through the request queue. All three queues must preserve this causal order through their commit and memory ordering guarantees. When Execution reads the request, the report must already be committed. If Execution cannot consume reports through the target, it must [fail closed](#ex-04). It must never spin indefinitely.

![The strategy receives fill 41 as publication 67. Execution has applied 40 and must apply 41 before checking the dependent request.](figures/report-order.en.svg)

1. Strategy A incorporates a fill with `exchange_event_seq = 41` and `publication_seq = 67` into its state.
2. The next market update triggers an order from A. The framework automatically sets `required_report_seq = 41` on the request.
3. Execution has applied all events through 40. It reads fill 41 directly from the Exchange Report SPSC.
4. Execution completes the state updates for fill 41, advances `last_applied_report_seq` to 41, then checks the order.

<a name="ex-04"></a>

## Failure handling and acceptance scenarios

The Kill Switch supports multiple scopes. Its notification path operates independently of normal trading queues and remains available if the SHM Manager exits. A report path failure defaults to fail-closed behavior. Execution blocks new orders and unsent ordinary requests in the affected scope while continuing to process cancellations and reports. After requesting cancellations, Execution tracks in-flight orders and fills that occur during cancellation. Explicit resumption requires reconciliation first.

| Scenario | Expected behavior |
|---|---|
| Strategy A overruns its market data queue. Strategy B shares the account and instrument. | By default, stop A across all its Venues. Cancel A’s orders and leave B’s orders intact. |
| The request queue is full and the Manager has exited. | The request fails explicitly. The independent stop signal still works. |
| A request requires 41. Execution has applied 40 and cannot read 41 after checking the committed position. | Block the order and fail closed for the affected scope. Never spin indefinitely or enqueue the request for later. |
| A request requires 41 and Execution has applied through 42. | Check the order directly. Do not reapply 41 or consume another report to satisfy the dependency. |
| A’s report queue fills up and the failure is isolated. | Preserve unread reports. Stop A. Continue processing B’s requests and exchange events. |
| A private stream disconnects or internal delivery fails, leaving the entire Venue’s state uncertain. | Stop the affected Venue. Reconcile unknown states. Sending a cancellation does not confirm it succeeded. |

**Open decisions** include field layouts and how Report RX obtains the ownership mapping. Recovery protocols for report gaps and process restarts also remain open. Interface design will determine whether the logical cursor of the Exchange Report SPSC can represent `required_report_seq` directly.
