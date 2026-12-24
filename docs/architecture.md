# Architecture — Databricks FinOps & Performance Governance

## Purpose

Govern cost and performance across a whole Databricks workspace: attribute every DBU to a team and job, name the root cause of slow runs, detect waste with config-driven rules, and turn each finding into a fix whose impact is estimated up front and verified after.

The platform is a set of Delta tables plus six notebooks. There is no service to run and no external tool to buy: the inputs are shaped like Databricks system tables, so moving from the synthetic data in this repo to a real workspace means pointing notebook 01's outputs at `system.billing.usage`, `system.compute.clusters`, and job-run history instead.

## Data model

All tables live in catalog `main`, schema `finops_governance`.

**Facts (inputs).** `fact_job_runs` holds one row per job run with compute attributes (`compute_type`, `node_type`, `worker_count`, `photon_enabled`), timing (`start_ts`, `end_ts`, `duration_min`), consumption (`dbu_consumed`), and Spark signals (`shuffle_read_gb`, `shuffle_write_gb`, `spill_gb`, `gc_time_pct`, `max_task_duration_min`, `median_task_duration_min`). `fact_cluster_usage` holds one row per cluster with `auto_termination_min` (null means the setting is missing), `idle_min_per_day`, `uptime_hours_per_day`, `is_single_user`, and `dbu_per_day`.

**Outputs.** `cost_attribution` (daily per team/job), `budget_alerts` (per team), `perf_diagnostics` (root cause per problem run), `waste_findings` (rule hits with estimated monthly waste in DBU), and `recommendations` (action, estimated impact, confidence, verify step).

The split is deliberate: facts are append-only evidence; outputs are derived and can be rebuilt from facts plus config at any time. If a rule threshold changes, re-running notebooks 02–05 regenerates every output — no state is trapped in a notebook.

## Attribution method

Notebook 02 aggregates `fact_job_runs` by `usage_date` (the date of `start_ts`), `team`, and `job_name` into runs, `total_dbu`, and `estimated_cost = total_dbu * dbu_price_usd`. The price comes from `config/budgets.json` and is a labelled assumption: real Databricks pricing varies by tier, region, and commitment, so estimated cost is a planning figure, never a bill.

Spend anomalies use a z-score against rolling history: for each team, daily total DBU is compared with the mean and standard deviation of the preceding days in the window; a day with |z| > 3 is flagged. The threshold is a design choice, stated here and in the notebook, not a tuned result. With a short history the method is weak, and the notebook says so rather than emitting confident noise — the same honesty rule as the budget thresholds below.

Budget status per team compares month-to-date `actual_dbu` with `budget_dbu_monthly` from `config/budgets.json`: OK below 80% of budget, WARN at or above 80%, CRITICAL at or above 100%. Both thresholds are design choices. Notebook 06 raises when any team is CRITICAL, so an overspend cannot pass silently in a scheduled run.

## Diagnostics mapping (signal → root cause → fix)

Notebook 03 maps Spark signals to named root causes. Each diagnostic row carries the evidence values that triggered it, so a reviewer never has to trust the label alone.

| Signal | Threshold (design choice) | Root cause | Typical fix |
|---|---|---|---|
| `max_task_duration_min / median_task_duration_min` | ratio > 5 | `DATA_SKEW` | Salt the skewed key, enable AQE skew handling, or pre-aggregate the hot key. |
| `spill_gb` | > 0 | `MEMORY_SPILL` | More memory per worker, fewer partitions per executor, or reduce shuffle volume before the join. |
| `shuffle_read_gb + shuffle_write_gb` vs `duration_min` | shuffle GB per minute above the stated cut-off in the notebook | `SHUFFLE_PRESSURE` | Pre-aggregate before the shuffle, broadcast the small side, or repartition on the join key once. |
| `gc_time_pct` | > 10% | `GC_PRESSURE` | Larger heap per executor, fewer cached objects, or off-heap storage format. |

Thresholds are starting points to tune on a real workspace, not measured optima. The healthy control job in the synthetic data (`gold_daily_sales`) sits below every threshold and must produce zero diagnostics — it is the regression test that the mapping does not cry wolf.

## Waste-rule design

Waste rules live in `config/waste_rules.json`, not in notebook code. Each rule has a `rule_name`, `resource_type` (CLUSTER or JOB), a human-readable `condition`, a `severity` (HIGH / MEDIUM / LOW), and an `estimated_waste_method` describing how `estimated_monthly_waste_dbu` is computed. Notebook 04 implements one evaluator per rule name and writes one `waste_findings` row per hit, with an `evidence` string containing the actual values (idle minutes, uptime hours, DBU per day) behind the finding.

The six rules: `IDLE_CLUSTER`, `NO_AUTO_TERMINATION`, `ALL_PURPOSE_FOR_SCHEDULED_JOB`, `OVERSIZED_CLUSTER`, `PHOTON_DISABLED`, `SINGLE_USER_24X7`. Adding a seventh rule is a config entry plus one evaluator function — the run log, findings table, and report need no change.

Estimated waste is computed from observed usage (for example, idle fraction of `dbu_per_day` projected over a month). It is an estimate of what is being wasted, labelled as such in every output; it is not a measured saving, because the saving only exists after someone applies the fix and re-measures.

## Recommendations and estimate honesty

Notebook 05 maps each finding to one concrete action. Every recommendation carries:

- `action` — the specific change (enable auto-termination at 30 minutes, move the job to job compute, enable Photon, right-size workers, salt the skewed key).
- `estimated_impact` — a range in DBU per month, always worded as an estimate to verify.
- `confidence` — HIGH when the waste is directly observed (idle time), LOW when it depends on workload behaviour (Photon on a SQL-heavy job).
- `verify_step` — the exact measurement to take after the change (compare the job's DBU per run over the next 7 days with the previous 7; check idle minutes drop to near zero).

This is the core honesty rule of the platform, recorded in ADR-003: the framework estimates, the workspace proves. A recommendation without a verify step is an opinion, and this platform does not emit opinions.

## Policies as code

`config/cluster_policies.json` holds Databricks cluster-policy definitions in the platform's policy JSON shape: fixed auto-termination, job-compute-only for scheduled workloads, a node-type allowlist, and Photon required for SQL workloads. These are definitions to review and apply in a workspace; nothing in this repo applies them. Detection finds waste after it happens; policy prevents the same waste from being recreated — both halves are needed, which is why the repo ships both.

## Failure modes

| Failure | What happens | How it is handled |
|---|---|---|
| A job has no team tag | Its cost lands in an `unattributed` bucket and inflates nobody's budget. | Attribution groups missing teams explicitly instead of dropping rows; the report surfaces the unattributed total so tagging gets fixed. |
| Short history for anomaly detection | Z-scores on a handful of days are meaningless. | The notebook requires a minimum history window and reports insufficient history instead of a verdict. |
| A threshold is wrong for a workload | False findings erode trust in the whole report. | Every finding carries evidence values; thresholds are config/design choices to tune, and the healthy control job guards against over-flagging. |
| Estimated waste is quoted as a saving | Leadership expects money that never appears. | Estimates are labelled everywhere, recommendations carry a verify step, and the runbook's first rule is: report savings only after re-measurement. |
| System tables are not enabled on the workspace | No facts to govern. | The synthetic generator shows the exact shape needed; enabling system tables is a workspace-admin step documented in the runbook. |
| A policy definition is applied unreviewed | Legitimate workloads break. | Policies ship as definitions only, with a review-and-stage step in the runbook; nothing auto-applies. |

## Testing approach

The synthetic data is the test fixture. Notebook 01 plants known waste — an idle 24/7 all-purpose cluster with no auto-termination, a scheduled job on all-purpose compute, a skewed job, a shuffle/spill-heavy job, an oversized cluster, a Photon-disabled SQL job, a one-team spend spike — and one healthy control job. A correct run of notebooks 02–06 must flag every planted fault, attribute the spike to the right team, and produce zero findings for the control job. If a change to a rule or threshold breaks that, the fixture catches it before a real workspace does.

## Limits

- The data is synthetic, generated sample data with deliberately planted waste. It is not production data.
- Every impact figure is an estimate to verify, never a measured saving. The DBU price is a labelled assumption to replace with your contracted rate.
- The notebooks were syntax-checked only; they have not been run on Databricks. No production result is claimed.
- Cluster policies are definitions to apply after review; this repo does not apply them, and applying them is a workspace-admin decision.
