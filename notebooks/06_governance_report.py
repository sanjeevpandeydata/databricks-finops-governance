# Databricks notebook source
# MAGIC %md
# MAGIC # 06 — Governance report
# MAGIC
# MAGIC One human-readable summary: budget status per team, top waste findings
# MAGIC by estimated DBU, diagnostics by root cause, and the recommendations to
# MAGIC work first. Structured print only — no email or Slack call is made.
# MAGIC
# MAGIC The report **raises** at the end if any team is at CRITICAL budget
# MAGIC status, so a scheduled governance run fails loudly instead of filing an
# MAGIC overspend nobody reads. With the planted spend spike in the synthetic
# MAGIC data, that raise is the expected outcome.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "main"
SCHEMA = "finops_governance"

budget_alerts = spark.table(f"{CATALOG}.{SCHEMA}.budget_alerts")
waste_findings = spark.table(f"{CATALOG}.{SCHEMA}.waste_findings")
perf_diagnostics = spark.table(f"{CATALOG}.{SCHEMA}.perf_diagnostics")
recommendations = spark.table(f"{CATALOG}.{SCHEMA}.recommendations")
cost_attribution = spark.table(f"{CATALOG}.{SCHEMA}.cost_attribution")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Budget status per team

# COMMAND ----------

print("=== Budget status (month to date) ===")
for row in budget_alerts.orderBy(F.desc("pct_of_budget")).collect():
    print(
        f"{row['team']:<16} {row['alert_level']:<8} "
        f"{row['actual_dbu']:>10.1f} / {row['budget_dbu_monthly']:.0f} DBU "
        f"({row['pct_of_budget']}% of budget)"
    )

unattributed = (
    cost_attribution.filter(F.col("team") == "unattributed")
    .agg(F.sum("total_dbu").alias("dbu")).first()["dbu"]
)
if unattributed:
    print(f"\nUnattributed usage: {unattributed:.1f} DBU — fix team tagging "
          "so this cost has an owner.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Top waste findings by estimated monthly waste
# MAGIC
# MAGIC Estimated DBU to verify, ranked so the biggest suspected waste is
# MAGIC fixed first. Overlapping findings on the same resource are listed
# MAGIC separately and must not be summed.

# COMMAND ----------

print("\n=== Top waste findings (estimated DBU/month to verify) ===")
for row in waste_findings.orderBy(
        F.desc("estimated_monthly_waste_dbu")).limit(10).collect():
    print(
        f"[{row['severity']}] {row['rule_name']} on {row['resource_name']}: "
        f"estimated {row['estimated_monthly_waste_dbu']:.0f} DBU/month to verify"
    )
    print(f"    evidence: {row['evidence']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Diagnostics by root cause, and first recommendations

# COMMAND ----------

print("\n=== Performance diagnostics by root cause ===")
for row in (perf_diagnostics.groupBy("job_name", "finding")
            .agg(F.count("*").alias("runs_flagged"))
            .orderBy("job_name", "finding").collect()):
    print(f"{row['job_name']:<24} {row['finding']:<18} "
          f"{row['runs_flagged']} runs flagged")

print("\n=== Recommendations to work first ===")
top_recommendations = (
    recommendations.join(
        waste_findings.select("finding_id", "estimated_monthly_waste_dbu"),
        on="finding_id", how="left")
    .orderBy(F.desc("estimated_monthly_waste_dbu"))
    .limit(5)
)
for row in top_recommendations.collect():
    print(f"{row['resource_name']}: {row['action']}")
    print(f"    {row['estimated_impact']} (confidence: {row['confidence']})")
    print(f"    verify: {row['verify_step']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fail loudly on CRITICAL budgets

# COMMAND ----------

critical = budget_alerts.filter(F.col("alert_level") == "CRITICAL").collect()
if critical:
    teams = ", ".join(
        f"{r['team']} at {r['pct_of_budget']}% of budget" for r in critical)
    raise RuntimeError(
        f"CRITICAL budget alert: {teams}. Escalate to the team owner with "
        "the evidence above; decide explicitly to raise the budget, cut "
        "the waste, or record the overspend. See docs/runbook.md."
    )
print("No CRITICAL budget alerts.")
