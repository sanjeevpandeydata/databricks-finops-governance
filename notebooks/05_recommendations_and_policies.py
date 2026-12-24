# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Recommendations and cluster policies
# MAGIC
# MAGIC Every waste finding maps to one concrete action. Each recommendation
# MAGIC carries an **estimated** impact range to verify, a confidence level, and
# MAGIC the verify step — the exact measurement that proves whether the change
# MAGIC worked. Estimates are not measured savings (ADR-003).
# MAGIC
# MAGIC Cluster policies in `config/cluster_policies.json` are definitions to
# MAGIC review and apply in a workspace after staging (see `docs/runbook.md`).
# MAGIC Nothing in this notebook applies them.

# COMMAND ----------

import json

from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

CATALOG = "main"
SCHEMA = "finops_governance"

# Path to the repo config in your workspace (Git folder or Volume). Replace
# <your-workspace> with your workspace path.
CONFIG_DIR = "/Workspace/<your-workspace>/databricks-finops-governance/config"

waste_findings = spark.table(f"{CATALOG}.{SCHEMA}.waste_findings")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Finding → action mapping
# MAGIC
# MAGIC Confidence is HIGH when the waste is directly observed (idle time),
# MAGIC MEDIUM when it depends on rates or right-sizing behaviour, and LOW when
# MAGIC it depends on workload response (Photon). The estimated impact range is
# MAGIC derived from the finding's estimated monthly waste, widened to a range —
# MAGIC a point estimate would invite being quoted as a commitment.

# COMMAND ----------

ACTIONS = {
    "IDLE_CLUSTER": (
        "Enable auto-termination at 30 idle minutes, or move the workloads "
        "to job compute so the cluster exists only while work runs.",
        "HIGH",
        "Compare idle_min_per_day and dbu_per_day for 7 days before and "
        "after the change.",
    ),
    "NO_AUTO_TERMINATION": (
        "Set auto_termination_min to 30, enforced by the "
        "finops-auto-termination cluster policy.",
        "HIGH",
        "Confirm the cluster terminates when idle and idle_min_per_day "
        "drops near zero.",
    ),
    "SINGLE_USER_24X7": (
        "Enable auto-termination at 30 idle minutes on the single-user "
        "cluster; personal clusters should not run overnight.",
        "HIGH",
        "Compare uptime_hours_per_day and dbu_per_day for 7 days before "
        "and after the change.",
    ),
    "ALL_PURPOSE_FOR_SCHEDULED_JOB": (
        "Move the scheduled job from all-purpose compute to a job cluster, "
        "enforced by the finops-scheduled-jobs-on-job-compute policy.",
        "MEDIUM",
        "Compare job DBU per run for 7 days on job compute against the "
        "previous 7 days on all-purpose compute.",
    ),
    "OVERSIZED_CLUSTER": (
        "Right-size the job cluster toward 6 workers (from the observed "
        "worker_count), or enable autoscaling with a lower maximum.",
        "MEDIUM",
        "Re-run right-sized for 7 days and compare DBU per run and "
        "duration_min; accept only if duration stays within the job SLA.",
    ),
    "PHOTON_DISABLED": (
        "Enable Photon for this SQL-heavy job, enforced for SQL workloads "
        "by the finops-photon-for-sql policy after a trial.",
        "LOW",
        "Enable Photon for one week and compare DBU per run and "
        "duration_min against the previous week.",
    ),
}


def estimated_range(estimated_monthly_waste_dbu):
    """Widen a point estimate into an honest range, labelled as an estimate."""
    low = round(estimated_monthly_waste_dbu * 0.7)
    high = round(estimated_monthly_waste_dbu * 1.1)
    return f"Estimated saving of {low}-{high} DBU/month to verify"


recommendation_rows = []
for finding in waste_findings.collect():
    rule_name = finding["rule_name"]
    if rule_name not in ACTIONS:
        raise ValueError(f"No recommendation mapping for waste rule {rule_name}")
    action, confidence, verify_step = ACTIONS[rule_name]
    recommendation_rows.append(Row(
        recommendation_id=f"rec-{len(recommendation_rows) + 1:04d}",
        finding_id=finding["finding_id"],
        rule_name=rule_name,
        resource_name=finding["resource_name"],
        action=action,
        estimated_impact=estimated_range(finding["estimated_monthly_waste_dbu"]),
        confidence=confidence,
        verify_step=verify_step,
    ))

recommendations_schema = StructType([
    StructField("recommendation_id", StringType()),
    StructField("finding_id", StringType()),
    StructField("rule_name", StringType()),
    StructField("resource_name", StringType()),
    StructField("action", StringType()),
    StructField("estimated_impact", StringType()),
    StructField("confidence", StringType()),
    StructField("verify_step", StringType()),
])

recommendations = spark.createDataFrame(
    recommendation_rows, schema=recommendations_schema)
recommendations.write.mode("overwrite").saveAsTable(
    f"{CATALOG}.{SCHEMA}.recommendations")
print(f"recommendations: {recommendations.count()} rows "
      "(estimated impact to verify, not measured savings)")
display(recommendations)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cluster policies as code
# MAGIC
# MAGIC Loaded and printed for review only. Applying a policy is a staged,
# MAGIC reviewed workspace-admin action (runbook: "Applying cluster policies").

# COMMAND ----------

with open(f"{CONFIG_DIR}/cluster_policies.json") as f:
    cluster_policies = json.load(f)

print(cluster_policies["note"])
for policy in cluster_policies["policies"]:
    print(f"\n{policy['name']}: {policy['description']}")
    print(json.dumps(policy["definition"], indent=2))
