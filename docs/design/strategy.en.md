# Strategy framework and FlexModel

[简体中文](strategy.md) · **English** | [Design RFC](rfc.en.md) · [Market data](market-data.en.md) · [Clocks](time.en.md) · [Execution](execution.en.md)

Only the strategy framework builds and maintains features, including the order book. Market data processes publish protocol events. Execution owns orders and risk state. A strategy may track orders from reports, but only the Execution thread updates the authoritative state inside Tickwire.

<a name="fx-01"></a>

## One feed, different graphs

![Two strategies consume trades independently. A VWAP strategy needs no book. Features that use the same book share it within one instance.](figures/features.en.svg)

Strategy A computes a rolling volume-weighted average price (VWAP) from trades alone. Strategy B uses one book for the midpoint and imbalance. It combines both with trades in a custom feature.

Built-in and user-defined features follow the same node semantics. The strategy reads selected queues directly. Only complete, valid events enter the graph. Nodes update in dependency order. Queries read state without advancing event history.

Two distinct trades at the same price and quantity are two observations. Both must advance a rolling window even if no query runs between them.

Each FlexModel instance builds a given feature once. A book’s identity can depend on its exchange, market, instrument, feed and depth. Two features that need the same book share it. Books for different markets or depths can coexist. Separate strategy processes keep private books, trading duplicate computation for local access without concurrent updates.

<a name="fx-02"></a>

## Remove unused dependencies at compile time

The [FlexModelPlanner specification, sections 3.2–3.4](https://github.com/Obscurepawn/FlexModelPlanner/blob/d9494a9555e91e44c863245ab5a9785d7d05402f/SPECS.md#L142-L174) defines how `roots` prunes the schedule. Inactive nodes still occupy slots for state and values. The [engine](https://github.com/Obscurepawn/FlexModelPlanner/blob/d9494a9555e91e44c863245ab5a9785d7d05402f/include/flexmodel/engine.hpp#L118-L133) stores both tuples directly.

Tickwire first collects all dependencies of the selected nodes at compile time. It merges identical nodes and passes the reduced graph to FlexModelPlanner. An unused feature must consume no storage for state or values. It adds no construction, destruction, event dispatch, runtime branches, data dependencies or subscriptions.

<a name="fx-03"></a>

## Which features remain valid after a gap?

The framework tracks readiness per feature. Nodes that need history can move from `Invalid` through `WarmingUp` to `Ready`. Invalid inputs affect dependent nodes. Independent nodes can keep updating. Features that need no warm-up should incur no runtime checks for it.

For example, once market A’s book recovers, its midpoint can be calculated from current prices. A rolling feature that lost required events must recover that history or warm up again. Independent nodes for market B can remain valid. A cross-market feature becomes usable only when every required input meets its validity conditions.

Feature readiness alone never clears a kill switch. [Execution recovery rules](execution.en.md) determine when trading can resume.

<a name="loop-01"></a>

## Two-phase event loop

**Every logical event advances state. Only a decision boundary invokes the strategy’s trading logic.** Both phases run on the same strategy thread. One round can contain several decisions.

1. **Update state.** Process each event in dispatch order. Update FlexModel, feature validity and local strategy state. Evaluations needed by event handlers can run here.
2. **Decide.** Finish all updates through the boundary before invoking the strategy. The strategy queries features as needed and decides whether to submit orders. The framework schedules the callback. A callback may produce no orders.

![Five updates yield five decisions in per-event mode, two with a batch limit of three, or one per round.](figures/event-loop.en.svg)

Configure these three dimensions independently at compile time.

| Setting | Scope |
| --- | --- |
| Polling Order | Order in which the loop checks market data, reports, local timers and other sources. No single priority order is prescribed. |
| Polling Budget | Consumption limit by event category, counted in logical events |
| Decision Boundary | Per event, queue, category, round or bounded batch. Select by source or category. Specific events can force a decision. |

For example, a fill can close a batch early. The decision must reflect the fill and all earlier dispatched updates. Later events cannot affect that decision. The [kill switch](execution.en.md#ex-04) keeps its independent control path.

<a name="loop-02"></a>

## Polling budgets and batch limits

Suppose a record holds five independent trades and the budget allows two more. Process the first two and resume at the third on the next visit. Protect the remaining data or detect overwrites before consuming it. Never reuse an overwritten SHM reference. One logical DepthDiff counts once and applies atomically, even with hundreds of levels.

The batch size is a ceiling. At the end of a round, decide immediately on any remaining nonempty batch. Empty polls produce no decision by default. A [timer](time.en.md#time-03) can trigger periodic work.

Each event has a fixed `event_time()`. Each decision has its own `decision_time()`. Record the [actual decision boundaries](logging-replay.en.md#replay-01). Even with identical event order, queue availability can differ between rounds.

The framework tracks reports already reflected in strategy state. An order based on a fill must carry the corresponding [`required_report_seq`](execution.en.md#ex-03), even across several decision boundaries.

## Acceptance scenarios

- A strategy that uses only trades builds no book and needs no depth subscription.
- Each book applies a complete multi-level DepthDiff once. Dependent features see the book after all levels have changed.
- Two distinct trades with identical prices and quantities advance the window twice. Repeated queries never advance it.
- A confirmed gap invalidates dependent nodes. Independent nodes on another continuous stream keep their state.
- Without forced boundaries, five events in one round produce five updates in all three modes. Per-event decisions, batches of three and per-round decisions yield five, two and one calls respectively. The next empty round produces none by default.
- A strategy receives fill 41, processes a market update and then submits an order. The intervening market event must not erase the dependency on fill 41.
