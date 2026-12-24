# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Generate synthetic usage data
# MAGIC
# MAGIC Deterministic, seeded synthetic data shaped like Databricks system tables:
# MAGIC ~30 days of job runs across 8 jobs and 4 teams, plus 10 clusters.
# MAGIC
# MAGIC The waste is **deliberately planted** so the rest of the platform has known
# MAGIC faults to catch:
# MAGIC
# MAGIC 1. `shared-analytics-cluster` — all-purpose, up 24/7, ~18 idle hours/day, no auto-termination.
# MAGIC 2. `nightly_customer_360` — a scheduled job running on all-purpose compute.
# MAGIC 3. `orders_aggregation` — a skewed job (slowest task ~11x the median) with spill.
# MAGIC 4. `clickstream_join` — shuffle- and spill-heavy, with GC pressure.
# MAGIC 5. `ml_feature_build` — 24 workers for a 12-minute, low-shuffle job (oversized).
# MAGIC 6. `ad_hoc_reporting_sql` — long-running SQL job with Photon disabled.
# MAGIC 7. `campaign_attribution` — marketing spend spikes in the last week (anomaly + budget).
# MAGIC 8. `gold_daily_sales` — the healthy control job. It must produce **no** findings.
# MAGIC
# MAGIC This is generated sample data, not production data. On a real workspace,
# MAGIC replace this notebook with reads from `system.billing.usage`,
# MAGIC `system.compute.clusters`, and job-run history, shaped into the same tables.

# COMMAND ----------

import random
from datetime import datetime, timedelta

from pyspark.sql import Row
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CATALOG = "main"
SCHEMA = "finops_governance"
SEED = 42
DAYS = 30
START_DATE = datetime(2026, 11, 1)

random.seed(SEED)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Job definitions
# MAGIC
# MAGIC Baseline per-run values; each day's run jitters around the baseline with the
# MAGIC seeded RNG, so the data is reproducible run after run.

# COMMAND ----------

# job_name, team, cluster_id, compute_type, node_type, workers, photon,
# runs_per_day, start_hour, duration_min, dbu, shuffle_read, shuffle_write,
# spill, gc_pct, max_task_min, median_task_min
JOBS = [
    # Healthy control: job compute, Photon on, balanced tasks, no spill.
    ("gold_daily_sales", "data-platform", "etl-job-cluster", "JOB",
     "Standard_DS3_v2", 4, True, 1, 2, 25.0, 18.0, 40.0, 35.0, 0.0, 3.0, 4.2, 3.8),
    # Scheduled job on all-purpose compute.
    ("nightly_customer_360", "data-platform", "shared-analytics-cluster", "ALL_PURPOSE",
     "Standard_DS4_v2", 8, True, 1, 1, 70.0, 85.0, 220.0, 180.0, 0.0, 5.0, 12.0, 9.0),
    # Skewed: slowest task far above the median, plus spill.
    ("orders_aggregation", "analytics", "analytics-job-cluster", "JOB",
     "Standard_DS4_v2", 8, True, 1, 3, 95.0, 110.0, 300.0, 260.0, 12.0, 8.0, 68.0, 6.0),
    # Shuffle- and spill-heavy with GC pressure.
    ("clickstream_join", "data-platform", "etl-job-cluster", "JOB",
     "Standard_E8s_v3", 12, True, 1, 4, 80.0, 140.0, 900.0, 850.0, 45.0, 12.0, 20.0, 15.0),
    # Photon disabled on a long-running SQL job, 3 runs a day.
    ("ad_hoc_reporting_sql", "marketing", "reporting-cluster", "JOB",
     "Standard_DS4_v2", 6, False, 3, 9, 55.0, 60.0, 150.0, 90.0, 0.0, 6.0, 14.0, 10.0),
    # Oversized: 24 workers, 12 minutes, almost no shuffle.
    ("ml_feature_build", "ml", "ml-training-large", "JOB",
     "Standard_E8s_v3", 24, True, 1, 6, 12.0, 95.0, 3.0, 2.0, 0.0, 2.0, 2.5, 2.0),
    # Spend spike in the last week (handled below).
    ("campaign_attribution", "marketing", "marketing-job-cluster", "JOB",
     "Standard_DS3_v2", 6, True, 1, 5, 40.0, 45.0, 120.0, 80.0, 0.0, 4.0, 9.0, 7.5),
    # Normal job, no planted fault.
    ("inventory_snapshot", "analytics", "analytics-job-cluster", "JOB",
     "Standard_DS3_v2", 4, True, 1, 7, 30.0, 22.0, 60.0, 55.0, 0.0, 4.0, 6.0, 5.0),
]


def jitter(value, pct=0.05):
    return round(value * random.uniform(1 - pct, 1 + pct), 2)


run_rows = []
run_counter = 0
for day in range(DAYS):
    for job_idx, (job_name, team, cluster_id, compute_type, node_type, workers,
                  photon, runs_per_day, start_hour, duration, dbu, sh_read,
                  sh_write, spill, gc_pct, max_task, median_task) in enumerate(JOBS):
        # Planted anomaly: campaign_attribution spend spikes in the last 7 days.
        spike = 3.2 if (job_name == "campaign_attribution" and day >= DAYS - 7) else 1.0
        for run_idx in range(runs_per_day):
            run_counter += 1
            start_ts = START_DATE + timedelta(days=day, hours=start_hour + run_idx * 4)
            run_duration = jitter(duration * (2.5 if spike > 1 else 1.0))
            run_rows.append(Row(
                run_id=f"run-{run_counter:04d}",
                job_id=f"job-{job_idx + 1:03d}",
                job_name=job_name,
                team=team,
                cluster_id=cluster_id,
                compute_type=compute_type,
                node_type=node_type,
                worker_count=workers,
                photon_enabled=photon,
                start_ts=start_ts,
                end_ts=start_ts + timedelta(minutes=run_duration),
                duration_min=run_duration,
                dbu_consumed=jitter(dbu * spike),
                shuffle_read_gb=jitter(sh_read * spike),
                shuffle_write_gb=jitter(sh_write * spike),
                spill_gb=jitter(spill) if spill > 0 else 0.0,
                gc_time_pct=jitter(gc_pct),
                max_task_duration_min=jitter(max_task * (1.6 if spike > 1 else 1.0)),
                median_task_duration_min=jitter(median_task * (2.2 if spike > 1 else 1.0)),
                status="SUCCESS",
            ))

job_runs_schema = StructType([
    StructField("run_id", StringType()),
    StructField("job_id", StringType()),
    StructField("job_name", StringType()),
    StructField("team", StringType()),
    StructField("cluster_id", StringType()),
    StructField("compute_type", StringType()),
    StructField("node_type", StringType()),
    StructField("worker_count", IntegerType()),
    StructField("photon_enabled", BooleanType()),
    StructField("start_ts", TimestampType()),
    StructField("end_ts", TimestampType()),
    StructField("duration_min", DoubleType()),
    StructField("dbu_consumed", DoubleType()),
    StructField("shuffle_read_gb", DoubleType()),
    StructField("shuffle_write_gb", DoubleType()),
    StructField("spill_gb", DoubleType()),
    StructField("gc_time_pct", DoubleType()),
    StructField("max_task_duration_min", DoubleType()),
    StructField("median_task_duration_min", DoubleType()),
    StructField("status", StringType()),
])

fact_job_runs = spark.createDataFrame(run_rows, schema=job_runs_schema)
fact_job_runs.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.fact_job_runs")
print(f"fact_job_runs: {fact_job_runs.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cluster usage
# MAGIC
# MAGIC One row per cluster. Note `prod-streaming-cluster`: up 24/7 with no
# MAGIC auto-termination, but idle only 30 minutes a day — a legitimate streaming
# MAGIC cluster that the waste rules must **not** flag.

# COMMAND ----------

# cluster_id, cluster_name, team, node_type, workers, auto_termination_min,
# idle_min_per_day, uptime_hours_per_day, is_single_user, dbu_per_day
CLUSTERS = [
    ("shared-analytics-cluster", "shared-analytics-cluster", "analytics",
     "Standard_DS4_v2", 8, None, 1080.0, 24.0, False, 420.0),
    ("ds-workstation-01", "ds-workstation-01", "ml",
     "Standard_DS4_v2", 4, None, 900.0, 24.0, True, 180.0),
    ("ml-training-large", "ml-training-large", "ml",
     "Standard_E8s_v3", 24, 30, 120.0, 6.0, False, 260.0),
    ("reporting-cluster", "reporting-cluster", "marketing",
     "Standard_DS4_v2", 6, 60, 300.0, 10.0, False, 150.0),
    ("etl-job-cluster", "etl-job-cluster", "data-platform",
     "Standard_DS3_v2", 4, 20, 15.0, 3.0, False, 90.0),
    ("analytics-job-cluster", "analytics-job-cluster", "analytics",
     "Standard_DS4_v2", 8, 20, 20.0, 5.0, False, 130.0),
    ("marketing-job-cluster", "marketing-job-cluster", "marketing",
     "Standard_DS3_v2", 6, 20, 18.0, 4.0, False, 80.0),
    ("ml-job-cluster", "ml-job-cluster", "ml",
     "Standard_DS4_v2", 8, 20, 25.0, 5.0, False, 110.0),
    ("dev-sandbox", "dev-sandbox", "data-platform",
     "Standard_DS3_v2", 2, 30, 60.0, 4.0, False, 40.0),
    ("prod-streaming-cluster", "prod-streaming-cluster", "data-platform",
     "Standard_E4s_v3", 6, None, 30.0, 24.0, False, 300.0),
]

cluster_rows = [Row(
    cluster_id=c[0], cluster_name=c[1], team=c[2], node_type=c[3],
    worker_count=c[4], auto_termination_min=c[5], idle_min_per_day=c[6],
    uptime_hours_per_day=c[7], is_single_user=c[8], dbu_per_day=c[9],
) for c in CLUSTERS]

cluster_schema = StructType([
    StructField("cluster_id", StringType()),
    StructField("cluster_name", StringType()),
    StructField("team", StringType()),
    StructField("node_type", StringType()),
    StructField("worker_count", IntegerType()),
    StructField("auto_termination_min", IntegerType()),
    StructField("idle_min_per_day", DoubleType()),
    StructField("uptime_hours_per_day", DoubleType()),
    StructField("is_single_user", BooleanType()),
    StructField("dbu_per_day", DoubleType()),
])

fact_cluster_usage = spark.createDataFrame(cluster_rows, schema=cluster_schema)
fact_cluster_usage.write.mode("overwrite").saveAsTable(
    f"{CATALOG}.{SCHEMA}.fact_cluster_usage")
print(f"fact_cluster_usage: {fact_cluster_usage.count()} rows")
