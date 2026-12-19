# Tickwire design constraints

[Overview](README.en.md) · [Design RFC](docs/design/rfc.en.md) · [Open questions](docs/design/open-questions.en.md) · [RFC rules](#rfc-rules)

This index lists confirmed design constraints for developers and agents. Follow each ID for conditions, exceptions and examples. Acceptance scenarios describe expected behavior. The project is still in the requirements phase.

| ID | Confirmed constraint |
| --- | --- |
| [SYS-01](README.en.md#sys-01) | Use native DPDK on the hot path and reserve at least one ENI for the kernel. Never allocate dynamically on the hot path. |
| [MD-01](docs/design/market-data.en.md#md-01) | Shard by stream. Keep redundant connections for one logical subscription in one market data process. |
| [MD-02](docs/design/market-data.en.md#md-02) | Identify the source of every event. Use fixed-point prices and quantities. Apply each `DepthDiff` as one batch. |
| [MD-03](docs/design/market-data.en.md#md-03) | Handle gaps, reordering and resets per channel. Invalidate only streams with unproven continuity and their dependents. |
| [MD-04](docs/design/market-data.en.md#md-04) | Buffer deltas before fetching snapshots over HTTP or TCP. Match stream, epoch and request ID. |
| [MD-05](docs/design/market-data.en.md#md-05) | Stagger reconnects. Publish the first valid copy that can advance the stream. Use the winning connection’s receive time. |
| [FX-01](docs/design/strategy.en.md#fx-01) | Only the strategy framework builds features and books. Reuse identical nodes within an instance. Keep mutable books private. |
| [FX-02](docs/design/strategy.en.md#fx-02) | Reduce the graph at compile time. Unused features incur no storage or execution cost. |
| [FX-03](docs/design/strategy.en.md#fx-03) | Propagate validity through dependencies. A book snapshot cannot restore lost feature history. |
| [LOOP-01](docs/design/strategy.en.md#loop-01) | Configure polling order, budgets and decision boundaries at compile time. Finish state updates through each boundary before deciding. |
| [LOOP-02](docs/design/strategy.en.md#loop-02) | Count logical events. Decide on the nonempty tail at round end. Skip empty polls by default. |
| [TIME-01](docs/design/time.en.md#time-01) | Use the latest arrival of data required to complete the message. Keep exchange time distinct. |
| [TIME-02](docs/design/time.en.md#time-02) | Fix time separately per event and per decision. Record every time input that affects replay, in use order. |
| [TIME-03](docs/design/time.en.md#time-03) | Run timers locally on the strategy thread without IPC or system calls. Compile out all timer checks when unused. |
| [SHM-01](docs/design/shared-memory.en.md#shm-01) | Broadcast readers must detect overwrites. Trading SPSC queues must preserve unread messages. |
| [SHM-02](docs/design/shared-memory.en.md#shm-02) | The manager handles registration and discovery. Established channels survive its exit. |
| [SHM-03](docs/design/shared-memory.en.md#shm-03) | Only rebuilding or reinitializing a queue changes its generation. Assess safe takeover and feed continuity separately. |
| [EX-01](docs/design/execution.en.md#ex-01) | Shard independent master accounts. Keep shared real-time trading state within one execution process. |
| [EX-02](docs/design/execution.en.md#ex-02) | Execution owns trading state. Report RX alone writes strategy reports. Each thread owns a physical core. |
| [EX-03](docs/design/execution.en.md#ex-03) | Attach `required_report_seq` from `exchange_event_seq`, never `publication_seq`. Consume through the target inline. Fail closed if unreachable. No deferred queue. |
| [EX-04](docs/design/execution.en.md#ex-04) | Keep the kill switch independent. On report failure, block affected new orders and continue cancellations and reconciliation by default. |
| [LOG-01](docs/design/logging-replay.en.md#log-01) | Compile out disabled log calls and arguments. Filter diagnostics and format text off the hot path. |
| [LOG-02](docs/design/logging-replay.en.md#log-02) | Recording uses the binary logger and defaults to off. Mark intervals with missing required inputs as incomplete. |
| [REPLAY-01](docs/design/logging-replay.en.md#replay-01) | Replay actual inputs and decision boundaries from initial state. Compare strategy results and never submit live orders. |
| [TEST-01](docs/design/logging-replay.en.md#test-01) | Use Mock Exchange to test protocol paths and latency with historical timing. |

## Reviewing a change

- For reports, distinguish enqueueing, applying state and delivering the event. Use 41 and 67 in [EX-03](docs/design/execution.en.md#ex-03) to check the sequence domains.
- For recovery, check queue takeover in [SHM-03](docs/design/shared-memory.en.md#shm-03) and continuity per stream in [MD-03](docs/design/market-data.en.md#md-03).
- [Exchange rules](docs/design/exchange-constraints.en.md) explain the design. The [RFC](docs/design/rfc.en.md) separates confirmed behavior from [open decisions](docs/design/open-questions.en.md). Examples do not set production limits.

<a name="rfc-rules"></a>

## RFC authoring and maintenance

### Choose the right document

- Keep [RFC-0001](docs/design/rfc.en.md) as the living requirements baseline. Its decision index traces the discussion. The linked module sections define current behavior, conditions and exceptions.
- Edit clarifications and corrections in place. Record a confirmed requirement in its defining section and link it from the baseline. Keep unresolved choices in [open questions](docs/design/open-questions.en.md).
- Use a focused proposal for a disputed design or a change to a confirmed contract. Copy the [English](docs/design/rfc-template.en.md) and [Chinese](docs/design/rfc-template.md) templates into `docs/design/`.
- Assign the next unused four-digit RFC number after RFC-0001. Use `rfc-NNNN-short-name.md` and `rfc-NNNN-short-name.en.md` in `docs/design/`. Link each version from the corresponding open item. Keep RFC numbers, discussion numbers and constraint IDs distinct.

### Write a reviewable proposal

1. State one decision, its motivation, affected constraint IDs, goals and exclusions. Show the smallest event sequence that exposes the problem.
2. Compare the current behavior and feasible alternatives under the same workload. Explain the cost of the proposed choice.
3. Identify state owners, visibility and ordering guarantees, failure scope and recovery where relevant. Cover compatibility, migration and rollback for changes to deployed interfaces or stored data.
4. Specify observable outcomes for normal operation and at least one boundary or failure. Link [acceptance scenarios](docs/design/rfc.en.md#acceptance) when they already cover the case.
5. For hot paths, account for allocation, copying, contention and cache access. Label targets, estimates and measurements separately. For latency results, report workload, hardware, build, clocks, units, measurement boundaries and the latency distribution.
6. Cite primary evidence near each external claim. Pin code references to a revision. State which questions block the decision and which can wait for implementation.

### Record decisions and check the change

- Start proposals in `Draft`. Mark them `Accepted`, `Rejected` or `Withdrawn` only when the discussion or review records that outcome. Record the date, rationale and decision reference. Only accepted proposals change the requirements. Track implementation and test results separately.
- Preserve resolved proposals. Link accepted decisions from the baseline and retain the disposition of rejected or withdrawn proposals with their discussion. For replacements, link both directions and identify the changed constraints. Mark an earlier proposal `Superseded` only when its entire scope has been replaced.
- When a decision changes, update the baseline, affected module sections, open items and this constraint index together. Update the overview and diagrams if their claims change. Keep old anchors reachable. Never reuse an ID for unrelated behavior.
- Keep this file English-only. Pair Chinese and English RFCs, including reciprocal navigation, matching anchors, statuses, defaults, examples and localized figures. State every essential guarantee in text.
- Run `git diff --check`. Verify local links, fragments, translations and image paths, including new files. Render changed diagrams. Check each affected acceptance case against the new wording and report any unverified behavior.

The template adapts [Rust’s comparison of alternatives](https://github.com/rust-lang/rfcs/blob/master/0000-template.md) and [Fuchsia’s performance and compatibility review](https://fuchsia.dev/fuchsia-src/contribute/governance/rfcs/TEMPLATE). The maintenance rules draw on [Kubernetes test and rollback planning](https://github.com/kubernetes/enhancements/blob/master/keps/NNNN-kep-template/README.md) and [Python’s decision history](https://peps.python.org/pep-0001/).
