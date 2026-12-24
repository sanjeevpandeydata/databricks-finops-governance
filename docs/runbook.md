# Runbook — Databricks FinOps & Performance Governance

First rule of this platform: **report savings only after re-measurement.** Everything the notebooks emit is an estimate to verify. A number becomes a saving when the verify step on its recommendation has been run and the DBU actually dropped.

## "The bill spiked"

1. Run notebook 02 and read `budget_alerts`: which team moved, and is anyone WARN or CRITICAL?
2. In `cost_attribution`, compare the spike day with the same team's previous days. The z-score flag in notebook 02 names the anomalous day; the per-job rows name the job.
3. Check `fact_cluster_usage` for a cluster whose `uptime_hours_per_day` jumped to 24 — a cluster that stopped terminating is the most common cause of a step-change bill.
4. Check `waste_findings` for new HIGH findings (notebook 04) and work them in estimated-DBU order.
5. Tell the owning team the job, the day, and the evidence values — not just "spend is up". Attribution without evidence gets ignored.

## "A job got slow"

1. Find the job's recent runs in `fact_job_runs` and compare `duration_min` and `dbu_consumed` with its own history. Slow and expensive together usually means skew or spill; slow at the same cost usually means waiting (queueing, small files, downstream lock).
2. Read `perf_diagnostics` for the job (notebook 03): the `finding` names the root cause and `evidence` carries the signal values.
3. Match the fix to the cause: `DATA_SKEW` → salt the hot key or enable AQE skew handling; `MEMORY_SPILL` → more memory per worker or less shuffle volume; `SHUFFLE_PRESSURE` → pre-aggregate before the shuffle or broadcast the small side; `GC_PRESSURE` → larger heap, fewer cached objects.
4. Apply one change at a time and re-measure the same job. Two changes at once means you never learn which one worked.

## "A budget alert fired"

- **WARN (>= 80% of monthly budget):** notify the team with their top jobs by DBU from `cost_attribution` and any open waste findings. No action is forced; the point is no surprises at month end.
- **CRITICAL (>= 100%):** notebook 06 raises, so a scheduled governance run fails loudly. Escalate to the team owner the same day with the evidence. Decide explicitly: raise the budget (with a reason recorded), cut the waste (work the findings), or accept the overspend (recorded, not silent).
- Thresholds (80% / 100%) are design choices in notebook 02. Tune them to your finance cycle; do not treat them as universal truths.

## Verifying a recommendation actually saved anything

1. Before the change, record the baseline from the recommendation's `verify_step` (for example, the job's DBU per run over the last 7 days, or the cluster's idle minutes per day).
2. Apply exactly the action in the recommendation.
3. After the verify window, take the same measurement. The difference — and only the difference — is the measured saving.
4. Record baseline, after-value, and dates in `results/finops_review_template.md`. If the saving is smaller than the estimate, say so; the estimate was a range to verify, and an honest miss keeps the platform credible.

## Adding a waste rule

1. Add the rule to `config/waste_rules.json`: `rule_name`, `resource_type`, `condition` (with its threshold stated), `severity`, and `estimated_waste_method`.
2. Add one evaluator function for the new `rule_name` in notebook 04 that returns findings with evidence strings.
3. Add a recommendation mapping for the rule in notebook 05, including an estimated impact range and a verify step. A rule without a fix is just a complaint.
4. Extend the synthetic data in notebook 01 with a planted case the new rule must catch, and confirm the healthy control job still produces no findings.

## Applying cluster policies

`config/cluster_policies.json` contains policy definitions only; nothing applies them automatically.

1. Review each policy with the teams it will constrain. A policy that breaks a legitimate workload will be removed within a week, and governance with it.
2. Stage in a non-production workspace first, or attach to one team's clusters before going workspace-wide.
3. Apply through the workspace admin UI or the Cluster Policies API, and record who approved it and when.
4. Watch `waste_findings` for two weeks after: the targeted rule should stop firing for new resources. If it does not, the policy is not attached where you think it is.

## Moving from synthetic data to a real workspace

1. Enable Databricks system tables (workspace admin step) if they are not already on.
2. Replace notebook 01's generator with reads from `system.billing.usage` and `system.compute.clusters`, shaped into `fact_job_runs` and `fact_cluster_usage` per the data dictionary. Job-run Spark signals come from job run history and Spark UI metrics exports; where a signal is unavailable, leave it null — diagnostics skip null signals rather than guessing.
3. Replace `dbu_price_usd` in `config/budgets.json` with your contracted rate, and set real team budgets.
4. Tune thresholds (idle minutes, skew ratio, GC percent, budget percentages) against two weeks of real data before showing findings to teams. Every threshold in this repo is a stated design choice, not a measured optimum.
