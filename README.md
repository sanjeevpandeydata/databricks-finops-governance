# Databricks FinOps & Performance Governance

A governance platform that watches cost and performance across a whole Databricks workspace — what every job costs, where the waste is, what the root cause is, and what the fix is, with the evidence attached.

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8?style=flat-square)](https://delta.io/)
[![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)

## The problem

Databricks bills and slow jobs usually have no owner. A scheduled job quietly runs on an all-purpose cluster that never terminates. A skewed join makes one task run for an hour while the rest finish in minutes. A shuffle spills to disk every night. Nobody notices until the invoice arrives — and then nobody can say which team, job, or cluster caused it, or what to change first.

This project is the layer that answers those questions with data: cost attribution per team and job, performance diagnostics that map Spark signals to named root causes, config-driven waste detection, and a recommendation for every finding — each one carrying an **estimated** impact and a step to verify it on your own workspace.

## What it proves

- **Cost has an owner** — daily DBU and estimated cost attributed to team and job, with budget alerts before the month ends, not after.
- **Slow has a root cause** — skew, shuffle pressure, spill, and GC pressure are detected from Spark signals and named, with the evidence values attached.
- **Waste is found by rules, not by luck** — idle clusters, missing auto-termination, scheduled jobs on all-purpose compute, oversized clusters, and Photon-disabled SQL workloads are flagged by config-driven rules.
- **Every finding ends in a fix** — each waste finding maps to a concrete action, an estimated impact range to verify, and the measurement that proves whether it worked.
- **Governance sticks** — cluster policies as code stop the same waste from being recreated next week.

## Architecture

```mermaid
flowchart LR
    SRC[Usage data<br/>system-table-shaped facts] --> ATTR[Cost attribution<br/>team / job / day]
    SRC --> DIAG[Performance diagnostics<br/>skew · shuffle · spill · GC]
    SRC --> WASTE[Waste detection<br/>config-driven rules]
    ATTR --> BUDGET[Budget alerts]
    WASTE --> REC[Recommendations<br/>estimated impact + verify step]
    DIAG --> REC
    REC --> POL[Cluster policies<br/>as code]
    BUDGET --> RPT[Governance report]
    REC --> RPT
```

All tables live in catalog `main`, schema `finops_governance`.

| Table | Purpose |
|---|---|
| `fact_job_runs` | One row per job run: compute, duration, DBU, and Spark signals (shuffle, spill, GC, task-duration spread). |
| `fact_cluster_usage` | One row per cluster: auto-termination, idle time, uptime, DBU per day. |
| `cost_attribution` | Daily runs, DBU, and estimated cost per team and job. |
| `perf_diagnostics` | Named root cause per problem run, with the evidence values that triggered it. |
| `waste_findings` | One row per waste-rule hit, with evidence and estimated monthly waste in DBU. |
| `recommendations` | Concrete action per finding, with estimated impact and a verify step. |
| `budget_alerts` | Per-team monthly budget status: OK, WARN, or CRITICAL. |

## Run order

| # | Notebook | What it does |
|---|---|---|
| 1 | `notebooks/01_generate_usage_data.py` | Generates deterministic synthetic usage data (~30 days, 8 jobs, 4 teams, 10 clusters) with deliberately planted waste, plus one healthy control job that must produce no findings. |
| 2 | `notebooks/02_cost_attribution.py` | Daily cost attribution, z-score spend-anomaly detection, and per-team budget alerts. |
| 3 | `notebooks/03_performance_diagnostics.py` | Maps skew, shuffle, spill, and GC signals to named root causes with evidence. |
| 4 | `notebooks/04_waste_detection.py` | Runs the config-driven waste rules in `config/waste_rules.json` into `waste_findings`. |
| 5 | `notebooks/05_recommendations_and_policies.py` | Turns findings into actions with estimated impact and a verify step; loads the cluster policies in `config/cluster_policies.json`. |
| 6 | `notebooks/06_governance_report.py` | Human-readable summary: top waste by estimated DBU, budget status, diagnostics by root cause. Raises if any budget is CRITICAL. |

## Configuration

- `config/waste_rules.json` — the waste rules. Adding a rule is a JSON entry, not a code change.
- `config/budgets.json` — per-team monthly DBU budgets, plus the `dbu_price_usd` assumption (see Limits).
- `config/cluster_policies.json` — Databricks cluster-policy definitions to apply in a workspace. They are definitions only; nothing here applies them.

## Design decisions

The reasoning is recorded in `docs/adr/`:

- [ADR-001 — System tables as the source](docs/adr/ADR-001-system-tables-as-source.md)
- [ADR-002 — Rules before ML](docs/adr/ADR-002-rules-before-ml.md)
- [ADR-003 — Estimates, not promises](docs/adr/ADR-003-estimates-not-promises.md)
- [ADR-004 — Policies as code](docs/adr/ADR-004-policies-as-code.md)

Full detail: [architecture](docs/architecture.md) · [data dictionary](docs/data_dictionary.md) · [runbook](docs/runbook.md).

## Limits — read this before quoting any number

- **The data is synthetic, generated sample data with deliberately planted waste.** It is not production data, and the planted faults (an idle 24/7 cluster, a skewed job, a spill-heavy shuffle, a spend spike) exist so the framework has something known to catch.
- **Every impact figure is an estimate to verify, never a measured saving.** Recommendations carry an estimated range and the measurement that would prove it on your workspace. Nothing here has saved anyone money.
- **The DBU price is a labelled assumption** (`dbu_price_usd` in `config/budgets.json`). Real Databricks pricing varies by tier, region, and commitment; replace it with your contracted rate before using any cost figure. Estimated cost is not a bill.
- **The notebooks were syntax-checked only; they have not been run on Databricks.** No production result is claimed. Run them on your own workspace — starting from your real system tables — and record the outcome in `results/finops_review_template.md`.

## Author

Sanjeev Kumar Pandey — Data Engineer → AI Engineer.
[LinkedIn](https://www.linkedin.com/in/sanjeev-pandey-7a45831ba) · [GitHub](https://github.com/sanjeevpandeydata)
