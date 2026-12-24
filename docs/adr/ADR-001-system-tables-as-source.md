# ADR-001 — System tables as the source

## Context

A FinOps platform needs usage facts: what ran, on what compute, for how long, and what it consumed. The options are scraping cloud bills, instrumenting every job, buying a third-party cost tool, or reading the usage data Databricks already records in system tables (`system.billing.usage`, `system.compute.clusters`, job-run history).

## Decision

Model the inputs on system tables. `fact_job_runs` and `fact_cluster_usage` use system-table-shaped columns, and notebook 01 generates synthetic data in exactly that shape. Moving to a real workspace replaces the generator with system-table reads; notebooks 02–06 do not change.

## Alternatives considered

- **Cloud bill exports** — authoritative for money, but they arrive late, aggregate away job-level detail, and cannot explain *why* a job was slow. Rejected as the primary source; still the reconciliation target for finance.
- **Instrumenting every job** — precise Spark signals, but it only covers jobs whose owners cooperate, and governance that depends on the governed opting in does not govern. Rejected.
- **Third-party FinOps tool** — faster to start, but the logic (thresholds, attribution, estimates) becomes a black box the team cannot audit or tune. Rejected for this platform; the rules here are config the team owns.

## Consequences

- The platform inherits system tables' limits: they must be enabled by a workspace admin, retention is finite, and some Spark signals (spill, GC) need job-history exports rather than billing tables. The runbook documents the migration path and the null-signal rule: diagnostics skip missing signals instead of guessing.
- Attribution quality depends on tagging discipline. Untagged usage is bucketed as `unattributed` and surfaced, never silently spread across teams.
