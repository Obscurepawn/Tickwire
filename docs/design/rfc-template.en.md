# RFC-NNNN · Name the behavior under review

[简体中文](rfc-template.md) · **English** | [Baseline](rfc.en.md) · [Open questions](open-questions.en.md) · [Maintenance rules](../../AGENTS.md#rfc-rules)

> Copy both templates into this directory. Use the same number and slug. Link the translations to each other. Remove this note and replace the prompts.

| Field | Value |
| --- | --- |
| Status | `Draft` |
| Updated | YYYY-MM-DD |
| Discussion | Question IDs, issue or review link |
| Affected areas | Processes, threads, interfaces and constraint IDs linked to their defining sections |
| Resolution | Pending. Once resolved, record the date, decision, reason and supporting reference. |
| Supersession | None. If replacing a decision, link the earlier RFC and identify the affected scope. |

## Problem, goals and scope

Start with an input or event sequence that reproduces the problem. What happens today? What observable behavior should change? Which guarantees must hold? List non-goals.

## Proposal and trade-offs

Describe the normal path and relevant failures. Who writes each piece of state? When can other threads observe it? Consider reordering, overwrites, timeouts and restarts where applicable. Which state stays valid? Who stops trading and how does recovery work?

Compare the current behavior, proposal and feasible alternatives using the same criteria. Explain benefits, costs, failure conditions and what evidence would change the choice.

## Acceptance and evidence

| Scenario | Preconditions and input | Observable outcome and forbidden behavior | Verification method or evidence |
| --- | --- | --- | --- |
| Normal | Minimal event sequence | Expected state, ordering and output | Plan or measured result |
| Boundary or failure | Specific fault to inject | Affected scope and recovery conditions | Plan or measured result |

For hot paths, describe changes to allocation, synchronization, copies and cache access. Compare latency with the same workload, clock, measurement boundaries and units. If measurements are unavailable, describe the test plan.

## Compatibility and open questions

Explain effects on existing deployments, SHM layouts, logs and replay. If migration is necessary, describe the rollout order, rollback triggers and recovery steps. Separate questions blocking the decision from those that implementation can resolve. Link the relevant open items.
