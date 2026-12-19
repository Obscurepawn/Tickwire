# Market data and order book synchronization

[简体中文](market-data.md) · **English** | [Overview](../../README.en.md) · [Shared memory](shared-memory.en.md) · [Strategy](strategy.en.md)

The market data process receives exchange data, validates it and publishes events. It tracks connections, subscriptions, duplicates, sequence numbers and snapshot requests. **It neither maintains order books nor computes features.** Each strategy process builds the books it needs within its own framework.

<a name="md-01"></a>

## Sharding by logical stream

A stream represents one logical subscription. Its identity includes the exchange, market, instrument, channel and any subscription parameters that affect the data. A single connection can carry multiple subscriptions.

Operators can shard subscriptions by market, instrument or stream. This example splits BTCUSDT on Binance Spot across three processes. One process could also handle all three workloads.

| Process | Subscriptions | Default output |
|---|---|---|
| MD 0 | BTCUSDT DepthDiff over multiple racing connections | BroadcastQueue 0 |
| MD 1 | BTCUSDT BBO | BroadcastQueue 1 |
| MD 2 | BTCUSDT Trade and PartialDepth | BroadcastQueue 2 |

One market data process manages all redundant connections for a given stream. It races the connections, removes duplicates and checks continuity. By default, each process writes to one queue in publication order. Strategies read directly from the queues they need without a central merger. The order within each queue cannot establish a global order across queues.

<a name="md-02"></a>

## Events delivered to strategies

Each market event in shared memory (SHM) identifies its exchange, market, instrument, stream and event type. The data source is independent of the execution Venue. Instrument metadata specifies the precision of fixed-point integers for prices and quantities. Normalization preserves exchange-specific information needed to check sequences, interpret updates and validate books.

| Event | Meaning | Delivery to strategy |
|---|---|---|
| BBO | Best bid and ask prices and quantities supplied by the exchange | SHM |
| DepthDiff | Price levels that changed in one logical batch | SHM |
| PartialDepth | Complete view of the top N levels on each side | SHM |
| Trade / AggregateTrade | Distinct events for individual and aggregated trades | SHM |
| DepthSnapshot | Snapshot for initialization or recovery | HTTP or TCP |
| Gap / Reset notification | Affected stream and change in synchronization status | SHM |

Depth alone does not determine how to apply updates. [Binance Spot PartialDepth](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#partial-book-depth-streams) periodically supplies the top N levels. [Bybit's 50-level feed](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook) sends a snapshot followed by deltas. The table defines event semantics. The full channel list for the first release remains open.

### Logical events within a message

Both a WebSocket message and an SHM record can carry multiple logical events. By default, Tickwire preserves independent events without aggregation. Feature history advances once per complete logical event published by the market data process. Exchange aggregates retain their original meaning. Tickwire cannot reconstruct intermediate changes the exchange omitted.

- **Individual trades** retain their original order. On [Bybit spot and futures](https://bybit-exchange.github.io/docs/v5/websocket/public/trade), one message can contain several trades, and several messages can share a `seq`. Each trade advances the relevant features once. The `seq` field alone cannot identify duplicates.
- **DepthDiff** can change multiple levels on both sides in one variable-length logical batch. The strategy passes the batch to FlexModel only after verifying its integrity. Downstream features see the result only after the book applies the entire batch. If the writer overwrites data during a read, the reader discards the entire batch and invokes error handling.

When [Kraken Spot WebSocket v2 checksums](https://docs.kraken.com/exchange/guides/websockets/book-checksum-v2) are enabled, the strategy first applies every update in the message. It then computes CRC32 over the top ten levels on each side. The market data process preserves message boundaries and enough information to recover the original precision of prices and quantities. This includes trailing zeros such as those in `398.70000`.

<a name="md-03"></a>

## Continuity and failure scope

Each stream uses a sequence policy that follows its channel's protocol. A channel may identify events by trade ID, link consecutive updates with sequence numbers or publish ranges of updates. Without a reliable event identity, matching price, quantity and time do not establish that two trades are duplicates. Compile-time specialization of the sequence policy remains an implementation option.

### Overlaps and gaps

Each row starts at published sequence 105. This example assumes contiguous update IDs and a protocol that allows overlapping ranges. On [KuCoin Classic Spot](https://www.kucoin.com/docs-new/3470068w0), for example, the start and end sequences of the entire update determine continuity.

| Incoming range | Action |
| --- | --- |
| `[101, 105]` | This range is already covered. Skip it. |
| `[104, 107]` | The batch covers 106 and advances to 107. Publish it immediately with the original range intact. |
| `[109, 112]` | Updates 106 through 108 are missing. Buffer this batch and keep it out of the book. |

The strategy's book applies updates idempotently at each price level. An overlap must never double-count a change or restore a deleted level from stale data. Features still consume complete batches as published.

### Notifications while waiting for missing updates

Normal events never wait for other connections. On a gap, only the affected stream uses a preallocated reorder buffer with time and capacity limits. Other streams continue processing.

By default, the strategy receives no warning during the wait. A strategy or stream can opt into immediate notification to suspend decisions that depend on that stream. If the gap closes in time, publish in sequence and clear the temporary status without rebuilding the book. If time or space runs out first, both modes must notify the strategy and start recovery.

| Condition | Response |
|---|---|
| Multiple copies of the same event | Publish once. |
| Empty update allowed by the protocol | Preserve liveness and sequence information without inventing a book change. |
| Sequence reset with continuity | Accept the new sequence and keep the book valid. |
| Unresolved gap or destructive reset | Notify the strategy to invalidate affected state and resynchronize. |
| SHM overrun for one reader | That reader applies its overrun policy. The writer does not wait. |

For example, [OKX incremental books](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel) allow an empty update `15 → 15` and a continuous reset `15 → 3` during maintenance. Checking only the highest sequence seen would discard valid updates. Exchange sequences establish continuity. Stream Epoch identifies the synchronization cycle. Readers use SHM Sequence to detect local overruns.

### Per-stream checks after a queue generation change

Queue Generation changes only when the queue is rebuilt or reinitialized. Restarting the writer or manager alone leaves the generation unchanged.

After a generation change, the reader repositions its cursor. The strategy checks each stream for continuity under exchange rules. It retains the book and feature state for each stream with proven continuity. Otherwise, it invalidates only the affected stream and dependent features, then resynchronizes that stream. The strategy's error policy determines whether trading may continue.

<a name="md-04"></a>

## On-demand initialization and recovery

Each strategy tracks synchronization separately for every stream that needs a book. A new strategy starts buffering deltas before requesting a snapshot via HTTP or TCP. The reader continues to collect deltas from SHM while waiting. If synchronization fails, the error policy determines when to retry.

![A new strategy buffers SHM deltas while fetching a snapshot over HTTP or TCP and checks continuity before building the book](figures/snapshot.en.svg)

The market data process obtains snapshots according to exchange rules and serves them on demand without periodic broadcasts. One strategy's request must not reset another strategy's book. If an unsolicited exchange snapshot requires a rebuild, SHM carries the reset notification. The snapshot itself still travels over the separate channel.

The strategy accepts a response only if the stream, Stream Epoch and `RequestId` all match the current request. It verifies that the snapshot and buffered deltas form a continuous sequence under exchange rules. If continuity fails, the book remains unavailable while the strategy resynchronizes. If the sequence is continuous, the strategy applies the snapshot and subsequent deltas, then resumes normal updates. Each feature checks whether its own warm-up is complete.

For example, on [Binance Spot](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly), a snapshot at 100 cannot bridge a buffer starting at 103. Each quantity in a delta replaces the previous quantity at that price. Zero removes the level.

<a name="md-05"></a>

## Connection racing and rolling reconnects

The first copy to finish decoding, pass validation and advance the stream without a gap wins. Publish immediately without waiting to compare arrival times. Use the winning connection's receive time. For messages spanning multiple packets, take the latest arrival time among all required packets, even after reordering. See [time semantics](time.en.md).

During rotation, the process opens a new connection, subscribes and validates its sequence before it joins the race. The old connection retires after a brief overlap. Stagger rotations across redundant connections. The book stays valid throughout a reconnect if the logical stream remains continuous.

The first release tracks connection quality and supports configurable replacement. Candidate metrics include win rate, relative arrival delay, missed events and disconnects. The hot path captures only the required observations. The cold path aggregates them and decides whether to replace a connection. Measurement windows and thresholds remain open.

## Acceptance scenarios

- A strictly sequential stream reaches 100 and receives 102. Update 101 arrives before the buffer fills or times out. The strategy observes 101 and 102 once each, in order. Other streams keep running.
- A destructive reset follows request A. Request B completes synchronization in the new epoch. A late response to A must leave the book unchanged.
- One batch changes both sides of the book. Downstream features never see a state with only the bids updated. If an overrun occurs mid-read, no feature applies the batch.
- After a queue generation change, stream A remains continuous and stream B has a gap. The strategy retains A's book and resynchronizes B. A feature that depends on both streams must also become invalid.
- A receives the complete message first. B validates first and can advance the stream. Publish only B's copy with B's receive time. If B stays continuous while A reconnects, the strategy keeps its book.
- One message contains five distinct trades. Even across two polling rounds, the trade window advances five times in the original order.
- Test both gap notification modes. Neither may publish across a gap. Only the opt-in mode warns immediately. Both start recovery if the wait expires.
