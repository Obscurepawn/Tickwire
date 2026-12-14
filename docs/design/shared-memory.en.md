# Shared memory queues and recovery

[简体中文](shared-memory.md) · **English** | [Overview](../../README.en.md) · [Market data](market-data.en.md) · [Execution](execution.en.md)

A slow reader can fall behind the market data stream. Trading requests and reports must remain available until the consumer reads them. Tickwire uses two queue types to express these requirements.

<a name="shm-01"></a>

## Readers and writers

| Queue | Writer | Reader | At capacity |
| --- | --- | --- | --- |
| `BroadcastQueue` | One market data process | Independent subscribers with separate cursors | The writer overwrites old data. Each reader must detect overruns. |
| `SPSCQueue` | One producer | One consumer | Never overwrite unread messages or wait indefinitely. |

![The broadcast queue retains sequences 100 through 107. A reader waiting for 98 has overrun. Trading requests and reports use separate queues.](figures/queues.en.svg)

The market data writer never checks reader progress or waits for the slowest reader. Every subscriber can consume the same retained events independently. If the writer overwrites data during a read, the reader must reject the damaged batch before invoking any feature.

Readers can customize error handling. They must still verify integrity, report gaps and invalidate features that depend on missing history. The failure scenarios below give the default scope of order cancellation.

Each strategy connects to an execution process through two separate one-way SPSC queues. The strategy writes requests for Execution. Report RX writes reports for the strategy. Each request queue preserves FIFO order. There is no global enqueue order across strategies.

An execution process serving N strategies uses 2N logical trading queues in shared memory. Two additional [in-process SPSC queues](execution.en.md) carry reports between threads.

Logical queue counts do not determine the number of memory segments. The first version excludes shared multi-producer request queues and competing consumers.

<a name="shm-02"></a>

## Management and data paths

A dedicated manager process handles registration, discovery and lifetimes for queues, readers and writers. The Board holds the shared registry. The control interface can use TCP or HTTP. Processes register at startup or at runtime. Once attached, they access queues directly without consulting the Board or routing messages through the manager.

Existing market data, trading and independent kill switch paths must keep working if the manager exits. Protocols for new registrations, reclamation and manager recovery remain open.

<a name="shm-03"></a>

## Queue identity and stream continuity

![Decide whether the writer can resume the queue separately from checking each market data stream for gaps.](figures/recovery.en.svg)

| Identifier | What it tells the reader |
| --- | --- |
| Queue Generation | Only rebuilding or reinitializing the queue changes its generation. |
| SHM Sequence | Which entries the writer committed within this generation and whether a reader missed any. |
| Stream Epoch and exchange sequence | Which synchronization cycle the snapshot belongs to and whether incremental updates connect under the channel rules. |

**Restarting a writer or the manager alone does not change the generation.** The new writer should first try to take over the existing queue. It may resume at the last committed position only if all four checks pass.

1. The old writer can no longer write.
2. The queue layout is compatible.
3. The new writer can verify the last committed position.
4. It can handle incomplete writes safely.

Safe takeover preserves both the generation and the continuity of SHM Sequence. If any check fails, the writer must not resume blindly. Readers must discard old cursors and reposition when the generation changes.

Consecutive SHM records can hide a gap upstream. Conversely, a stream can stay valid across queue generations if the strategy can establish continuity. Check each stream independently. Invalidate affected streams and dependent features when data is missing or continuity is uncertain. To rebuild a book, [buffer updates before requesting a snapshot](market-data.en.md).

## Failure scenarios

| Condition | Expected behavior |
| --- | --- |
| A reader falls behind the oldest retained event | It reports an overrun. Other readers continue. By default, stop the affected strategy across all Venues and cancel its orders. |
| A request queue fills | Enqueueing fails explicitly. The independent kill switch can still reach Execution. |
| A report queue fills | Preserve unread reports. Fail closed for the affected scope while continuing cancellations and exchange report processing. |
| A writer resumes safely but missed upstream updates for A only | The generation stays unchanged. Resynchronize A and keep B valid if it remained continuous. |
| A queue is rebuilt and both streams show continuity | Readers reposition. Neither stream needs a new snapshot solely because the generation changed. |

These rules do not guarantee disk persistence. [Open questions](open-questions.en.md) cover report reconciliation, variable-length storage and concurrent reads.
