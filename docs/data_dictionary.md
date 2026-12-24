# Data dictionary — Databricks FinOps & Performance Governance

All tables live in catalog `main`, schema `finops_governance`. Column names are identical across the notebooks, config files, sample data, and these docs.

## `fact_job_runs` (input fact, one row per job run)

| Column | Type | Meaning |
|---|---|---|
| `run_id` | STRING | Unique run identifier. |
| `job_id` | STRING | Job identifier. |
| `job_name` | STRING | Human-readable job name. |
| `team` | STRING | Owning team (cost attribution key). |
| `cluster_id` | STRING | Cluster the run executed on. |
| `compute_type` | STRING | `JOB` or `ALL_PURPOSE`. |
| `node_type` | STRING | Worker node type. |
| `worker_count` | INT | Number of workers. |
| `photon_enabled` | BOOLEAN | Whether Photon was enabled for the run. |
| `start_ts` / `end_ts` | TIMESTAMP | Run start and end. |
| `duration_min` | DOUBLE | Wall-clock duration in minutes. |
| `dbu_consumed` | DOUBLE | DBU consumed by the run. |
| `shuffle_read_gb` / `shuffle_write_gb` | DOUBLE | Shuffle volume in GB. |
| `spill_gb` | DOUBLE | Data spilled to disk in GB. |
| `gc_time_pct` | DOUBLE | Share of executor time in garbage collection, percent. |
| `max_task_duration_min` | DOUBLE | Slowest task in the run, minutes. |
| `median_task_duration_min` | DOUBLE | Median task duration, minutes (skew signal with the max). |
| `status` | STRING | Run status, e.g. `SUCCESS`, `FAILED`. |

## `fact_cluster_usage` (input fact, one row per cluster)

| Column | Type | Meaning |
|---|---|---|
| `cluster_id` | STRING | Cluster identifier. |
| `cluster_name` | STRING | Human-readable cluster name. |
| `team` | STRING | Owning team. |
| `node_type` | STRING | Worker node type. |
| `worker_count` | INT | Number of workers. |
| `auto_termination_min` | INT | Auto-termination setting in minutes; NULL means the setting is missing. |
| `idle_min_per_day` | DOUBLE | Average idle minutes per day. |
| `uptime_hours_per_day` | DOUBLE | Average uptime hours per day (24 = never terminates). |
| `is_single_user` | BOOLEAN | Single-user access mode. |
| `dbu_per_day` | DOUBLE | Average DBU consumed per day. |

## `cost_attribution` (output of notebook 02)

| Column | Type | Meaning |
|---|---|---|
| `usage_date` | DATE | Date of the job runs (`start_ts` date). |
| `team` | STRING | Owning team. |
| `job_name` | STRING | Job name. |
| `runs` | INT | Runs that day. |
| `total_dbu` | DOUBLE | DBU consumed that day. |
| `estimated_cost` | DOUBLE | `total_dbu * dbu_price_usd`. An estimate under a labelled price assumption, not a bill. |

## `budget_alerts` (output of notebook 02)

| Column | Type | Meaning |
|---|---|---|
| `team` | STRING | Team. |
| `budget_dbu_monthly` | DOUBLE | Monthly DBU budget from `config/budgets.json`. |
| `actual_dbu` | DOUBLE | Month-to-date DBU from `cost_attribution`. |
| `pct_of_budget` | DOUBLE | `actual_dbu / budget_dbu_monthly * 100`. |
| `alert_level` | STRING | `OK` (< 80%), `WARN` (>= 80%), `CRITICAL` (>= 100%). Thresholds are design choices. |

## `perf_diagnostics` (output of notebook 03)

| Column | Type | Meaning |
|---|---|---|
| `run_id` | STRING | Run the diagnostic belongs to. |
| `job_name` | STRING | Job name. |
| `finding` | STRING | Root-cause label: `DATA_SKEW`, `MEMORY_SPILL`, `SHUFFLE_PRESSURE`, or `GC_PRESSURE`. |
| `root_cause` | STRING | Plain-language explanation of the cause. |
| `evidence` | STRING | The signal values that triggered the finding. |

## `waste_findings` (output of notebook 04)

| Column | Type | Meaning |
|---|---|---|
| `finding_id` | STRING | Unique finding identifier. |
| `rule_name` | STRING | Waste rule from `config/waste_rules.json`. |
| `resource_type` | STRING | `CLUSTER` or `JOB`. |
| `resource_name` | STRING | Cluster or job the finding is about. |
| `severity` | STRING | `HIGH`, `MEDIUM`, or `LOW`, from the rule config. |
| `evidence` | STRING | Observed values behind the finding (idle minutes, uptime, DBU). |
| `estimated_monthly_waste_dbu` | DOUBLE | Estimated waste per month in DBU. An estimate to verify, never a measured saving. |

## `recommendations` (output of notebook 05)

| Column | Type | Meaning |
|---|---|---|
| `recommendation_id` | STRING | Unique recommendation identifier. |
| `finding_id` | STRING | The `waste_findings` row it addresses. |
| `rule_name` | STRING | Waste rule that produced the finding (denormalised from `waste_findings` for reporting). |
| `resource_name` | STRING | Cluster or job the recommendation is about (denormalised from `waste_findings`). |
| `action` | STRING | The concrete change to make. |
| `estimated_impact` | STRING | Estimated impact range, always worded as an estimate to verify. |
| `confidence` | STRING | `HIGH`, `MEDIUM`, or `LOW`. |
| `verify_step` | STRING | The measurement that proves whether the change worked. |

## Config schemas

### `config/waste_rules.json`

A JSON array of rule objects:

| Field | Meaning |
|---|---|
| `rule_name` | Rule identifier, e.g. `IDLE_CLUSTER`. Must match an evaluator in notebook 04. |
| `resource_type` | `CLUSTER` or `JOB`. |
| `condition` | Human-readable condition, including its threshold. Thresholds are design choices. |
| `severity` | `HIGH`, `MEDIUM`, or `LOW`. |
| `estimated_waste_method` | How `estimated_monthly_waste_dbu` is computed from observed usage. |

### `config/budgets.json`

| Field | Meaning |
|---|---|
| `dbu_price_usd` | Assumed price per DBU. A labelled assumption to replace with your contracted rate; real pricing varies by tier, region, and commitment. |
| `budgets` | Array of `{team, budget_dbu_monthly}` objects. |

### `config/cluster_policies.json`

Databricks cluster-policy definitions in the platform's policy JSON shape (attribute paths with `type` and `value`/`values`). These are definitions to review and apply in a workspace; nothing in this repo applies them.
