# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Waste detection (config-driven rules)
# MAGIC
# MAGIC Rules live in `config/waste_rules.json`, not in this notebook. Each rule
# MAGIC has a name, a resource type, a stated condition, a severity, and the
# MAGIC method for estimating monthly waste. This notebook holds one evaluator
# MAGIC per rule name; adding a rule is a config entry plus one evaluator.
# MAGIC
# MAGIC `estimated_monthly_waste_dbu` is an **estimate to verify**, computed
# MAGIC from observed usage — never a measured saving. Findings on the same
# MAGIC resource can overlap (an idle cluster with no auto-termination fires two
# MAGIC rules); do not sum overlapping findings.

# COMMAND ----------

import json

from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

CATALOG = "main"
SCHEMA = "finops_governance"

# Path to the repo config in your workspace (Git folder or Volume). Replace
# <your-workspace> with your workspace path.
CONFIG_DIR = "/Workspace/<your-workspace>/databricks-finops-governance/config"

with open(f"{CONFIG_DIR}/waste_rules.json") as f:
    waste_rules = json.load(f)

RULES = {r["rule_name"]: r for r in waste_rules}
print(f"Loaded {len(RULES)} waste rules: {sorted(RULES)}")

fact_job_runs = spark.table(f"{CATALOG}.{SCHEMA}.fact_job_runs")
fact_cluster_usage = spark.table(f"{CATALOG}.{SCHEMA}.fact_cluster_usage")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cluster rules

# COMMAND ----------

IDLE_MIN_PER_DAY_THRESHOLD = 240    # design choice, matches config condition
NO_AUTO_TERM_IDLE_THRESHOLD = 120   # design choice, matches config condition
SINGLE_USER_UPTIME_THRESHOLD = 23   # design choice, matches config condition


def idle_waste_estimate(idle_min_per_day, dbu_per_day):
    """Estimated monthly waste from idle time. Estimate to verify."""
    return round((idle_min_per_day / 1440.0) * dbu_per_day * 30, 1)


def eval_idle_cluster(clusters):
    rows = clusters.filter(
        F.col("idle_min_per_day") > IDLE_MIN_PER_DAY_THRESHOLD).collect()
    return [Row(
        rule_name="IDLE_CLUSTER", resource_type="CLUSTER",
        resource_name=r["cluster_name"],
        evidence=(f"idle_min_per_day={r['idle_min_per_day']}, "
                  f"uptime_hours_per_day={r['uptime_hours_per_day']}, "
                  f"dbu_per_day={r['dbu_per_day']}"),
        estimated_monthly_waste_dbu=idle_waste_estimate(
            r["idle_min_per_day"], r["dbu_per_day"]),
    ) for r in rows]


def eval_no_auto_termination(clusters):
    # A busy 24/7 streaming cluster with low idle time is not flagged:
    # missing auto-termination only matters when the cluster actually idles.
    rows = clusters.filter(
        F.col("auto_termination_min").isNull()
        & (F.col("idle_min_per_day") > NO_AUTO_TERM_IDLE_THRESHOLD)).collect()
    return [Row(
        rule_name="NO_AUTO_TERMINATION", resource_type="CLUSTER",
        resource_name=r["cluster_name"],
        evidence=(f"auto_termination_min=NULL, "
                  f"idle_min_per_day={r['idle_min_per_day']}, "
                  f"dbu_per_day={r['dbu_per_day']}"),
        estimated_monthly_waste_dbu=idle_waste_estimate(
            r["idle_min_per_day"], r["dbu_per_day"]),
    ) for r in rows]


def eval_single_user_24x7(clusters):
    rows = clusters.filter(
        (F.col("is_single_user") == True)  # noqa: E712 - Spark column comparison
        & (F.col("uptime_hours_per_day") >= SINGLE_USER_UPTIME_THRESHOLD)).collect()
    return [Row(
        rule_name="SINGLE_USER_24X7", resource_type="CLUSTER",
        resource_name=r["cluster_name"],
        evidence=(f"is_single_user=true, "
                  f"uptime_hours_per_day={r['uptime_hours_per_day']}, "
                  f"idle_min_per_day={r['idle_min_per_day']}, "
                  f"dbu_per_day={r['dbu_per_day']}"),
        estimated_monthly_waste_dbu=idle_waste_estimate(
            r["idle_min_per_day"], r["dbu_per_day"]),
    ) for r in rows]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Job rules

# COMMAND ----------

ALL_PURPOSE_PREMIUM_ESTIMATE = 0.35  # planning assumption, estimate to verify
OVERSIZED_WORKER_THRESHOLD = 16      # design choice, matches config condition
OVERSIZED_RIGHT_SIZE_TARGET = 6      # workers, estimate to verify
PHOTON_ESTIMATE_MIDPOINT = 0.20      # 10-30% range midpoint, estimate to verify


def job_monthly_dbu(job_runs):
    """Monthly DBU per job, scaled from the observed window."""
    days = job_runs.select(F.countDistinct(F.to_date("start_ts")).alias("d")).first()["d"]
    return (
        job_runs.groupBy("job_name")
        .agg((F.sum("dbu_consumed") / days * 30).alias("monthly_dbu"))
    )


def eval_all_purpose_for_scheduled_job(job_runs):
    monthly = job_monthly_dbu(
        job_runs.filter(F.col("compute_type") == "ALL_PURPOSE")).collect()
    return [Row(
        rule_name="ALL_PURPOSE_FOR_SCHEDULED_JOB", resource_type="JOB",
        resource_name=r["job_name"],
        evidence=(f"compute_type=ALL_PURPOSE, "
                  f"monthly_dbu={round(r['monthly_dbu'], 1)}"),
        estimated_monthly_waste_dbu=round(
            r["monthly_dbu"] * ALL_PURPOSE_PREMIUM_ESTIMATE, 1),
    ) for r in monthly]


def eval_oversized_cluster(job_runs):
    oversized = (
        job_runs.filter(
            (F.col("worker_count") >= OVERSIZED_WORKER_THRESHOLD)
            & (F.col("duration_min") < 20)
            & ((F.col("shuffle_read_gb") + F.col("shuffle_write_gb")) < 10))
        .groupBy("job_name", "worker_count")
        .agg(F.count("*").alias("runs"),
             F.avg("duration_min").alias("avg_duration_min"))
    )
    monthly = {r["job_name"]: r["monthly_dbu"]
               for r in job_monthly_dbu(job_runs).collect()}
    return [Row(
        rule_name="OVERSIZED_CLUSTER", resource_type="JOB",
        resource_name=r["job_name"],
        evidence=(f"worker_count={r['worker_count']}, "
                  f"avg_duration_min={round(r['avg_duration_min'], 1)}, "
                  f"runs={r['runs']}"),
        estimated_monthly_waste_dbu=round(
            monthly[r["job_name"]]
            * (1 - OVERSIZED_RIGHT_SIZE_TARGET / r["worker_count"]), 1),
    ) for r in oversized.collect()]


def eval_photon_disabled(job_runs):
    photon_off = (
        job_runs.filter(
            (F.col("photon_enabled") == False)  # noqa: E712 - Spark column comparison
            & (F.col("duration_min") > 30))
        .groupBy("job_name")
        .agg(F.count("*").alias("runs"),
             F.avg("duration_min").alias("avg_duration_min"))
    )
    monthly = {r["job_name"]: r["monthly_dbu"]
               for r in job_monthly_dbu(job_runs).collect()}
    return [Row(
        rule_name="PHOTON_DISABLED", resource_type="JOB",
        resource_name=r["job_name"],
        evidence=(f"photon_enabled=false, "
                  f"avg_duration_min={round(r['avg_duration_min'], 1)}, "
                  f"runs={r['runs']}"),
        estimated_monthly_waste_dbu=round(
            monthly[r["job_name"]] * PHOTON_ESTIMATE_MIDPOINT, 1),
    ) for r in photon_off.collect()]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run every configured rule
# MAGIC
# MAGIC A rule in config with no evaluator fails loudly — silently skipping a
# MAGIC rule would under-report waste. Severity comes from config, never code.

# COMMAND ----------

EVALUATORS = {
    "IDLE_CLUSTER": lambda: eval_idle_cluster(fact_cluster_usage),
    "NO_AUTO_TERMINATION": lambda: eval_no_auto_termination(fact_cluster_usage),
    "SINGLE_USER_24X7": lambda: eval_single_user_24x7(fact_cluster_usage),
    "ALL_PURPOSE_FOR_SCHEDULED_JOB": lambda: eval_all_purpose_for_scheduled_job(fact_job_runs),
    "OVERSIZED_CLUSTER": lambda: eval_oversized_cluster(fact_job_runs),
    "PHOTON_DISABLED": lambda: eval_photon_disabled(fact_job_runs),
}

finding_rows = []
for rule_name in RULES:
    if rule_name not in EVALUATORS:
        raise ValueError(f"No evaluator implemented for waste rule {rule_name}")
    for finding in EVALUATORS[rule_name]():
        finding_rows.append(Row(
            finding_id=f"find-{len(finding_rows) + 1:04d}",
            rule_name=finding["rule_name"],
            resource_type=finding["resource_type"],
            resource_name=finding["resource_name"],
            severity=RULES[rule_name]["severity"],
            evidence=finding["evidence"],
            estimated_monthly_waste_dbu=finding["estimated_monthly_waste_dbu"],
        ))

findings_schema = StructType([
    StructField("finding_id", StringType()),
    StructField("rule_name", StringType()),
    StructField("resource_type", StringType()),
    StructField("resource_name", StringType()),
    StructField("severity", StringType()),
    StructField("evidence", StringType()),
    StructField("estimated_monthly_waste_dbu", DoubleType()),
])

waste_findings = spark.createDataFrame(finding_rows, schema=findings_schema)
waste_findings.write.mode("overwrite").saveAsTable(
    f"{CATALOG}.{SCHEMA}.waste_findings")
print(f"waste_findings: {waste_findings.count()} rows "
      "(estimated waste to verify, not measured savings)")
display(waste_findings.orderBy(F.desc("estimated_monthly_waste_dbu")))
