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

A variable-length DepthDiff can update multiple levels on both sides. The strategy passes the batch to FlexModel only after verifying its integrity. Downstream features see the result only after the book applies the entire batch. If the writer overwrites data during a read, the reader discards the entire batch and invokes error handling.

When [Kraken Spot WebSocket v2 checksums](https://docs.kraken.com/exchange/guides/websockets/book-checksum-v2) are enabled, the strategy first applies every update in the message. It then computes CRC32 over the top ten levels on each side. The market data process preserves message boundaries and enough information to recover the original precision of prices and quantities. This includes trailing zeros such as those in `398.70000`.

<a name="md-03"></a>

## Continuity and failure scope

The market data process checks continuity under each channel's protocol. It publishes normal events without waiting for other connections. On a possible gap, only the affected stream uses a preallocated reorder buffer with time and capacity limits. If the gap closes, the process publishes the buffered events in sequence. If the buffer fills or times out before the gap closes, recovery begins. Other streams continue processing.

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

## Acceptance scenarios

- A strictly sequential stream reaches 100 and receives 102. Update 101 arrives before the buffer fills or times out. The strategy observes 101 and 102 once each, in order. Other streams keep running.
- A destructive reset follows request A. Request B completes synchronization in the new epoch. A late response to A must leave the book unchanged.
- One batch changes both sides of the book. Downstream features never see a state with only the bids updated. If an overrun occurs mid-read, no feature applies the batch.
- After a queue generation change, stream A remains continuous and stream B has a gap. The strategy retains A's book and resynchronizes B. A feature that depends on both streams must also become invalid.

[Open questions](open-questions.en.md) cover connection rotation, overlapping sequence ranges and strategy behavior while waiting for missing updates.
