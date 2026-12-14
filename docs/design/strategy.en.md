# Strategy framework and FlexModel

[简体中文](strategy.md) · **English** | [Overview](../../README.en.md) · [Market data](market-data.en.md) · [Execution](execution.en.md)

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

## Acceptance scenarios

- A strategy that uses only trades builds no book and needs no depth subscription.
- Each book applies a complete multi-level DepthDiff once. Dependent features see the book after all levels have changed.
- Two distinct trades with identical prices and quantities advance the window twice. Repeated queries never advance it.
- A confirmed gap invalidates dependent nodes. Independent nodes on another continuous stream keep their state.
