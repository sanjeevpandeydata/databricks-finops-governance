# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Performance diagnostics
# MAGIC
# MAGIC Maps Spark signals to named root causes, with the evidence values attached
# MAGIC to every finding. A reviewer never has to trust the label alone.
# MAGIC
# MAGIC | Signal | Threshold (design choice) | Finding |
# MAGIC |---|---|---|
# MAGIC | max / median task duration | ratio > 5 | `DATA_SKEW` |
# MAGIC | `spill_gb` | > 0 | `MEMORY_SPILL` |
# MAGIC | shuffle GB per minute | > 15 | `SHUFFLE_PRESSURE` |
# MAGIC | `gc_time_pct` | > 10% | `GC_PRESSURE` |
# MAGIC
# MAGIC Thresholds are starting points to tune on a real workspace, not measured
# MAGIC optima. The healthy control job (`gold_daily_sales`) sits below every
# MAGIC threshold and must produce zero diagnostics.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "main"
SCHEMA = "finops_governance"

SKEW_RATIO_THRESHOLD = 5.0        # design choice
SHUFFLE_GB_PER_MIN_THRESHOLD = 15.0  # design choice
GC_PCT_THRESHOLD = 10.0           # design choice

fact_job_runs = spark.table(f"{CATALOG}.{SCHEMA}.fact_job_runs")

runs = fact_job_runs.withColumn(
    "skew_ratio",
    F.when(
        F.col("median_task_duration_min") > 0,
        F.col("max_task_duration_min") / F.col("median_task_duration_min"),
    ),
).withColumn(
    "shuffle_gb_per_min",
    F.when(
        F.col("duration_min") > 0,
        (F.col("shuffle_read_gb") + F.col("shuffle_write_gb")) / F.col("duration_min"),
    ),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## One diagnostic row per (run, finding)
# MAGIC
# MAGIC A run can carry several findings at once — the planted
# MAGIC `clickstream_join` is shuffle-heavy, spills, and GC-pressured, and all
# MAGIC three are reported. Null signals are skipped, never guessed.

# COMMAND ----------

skew = (
    runs.filter(F.col("skew_ratio") > SKEW_RATIO_THRESHOLD)
    .select(
        "run_id", "job_name",
        F.lit("DATA_SKEW").alias("finding"),
        F.lit("One or a few tasks run far longer than the median: the join or "
              "aggregation key is skewed, so most workers idle while one "
              "finishes the hot key.").alias("root_cause"),
        F.concat_ws(
            ", ",
            F.concat(F.lit("skew_ratio="), F.round("skew_ratio", 1)),
            F.concat(F.lit("max_task_duration_min="), F.col("max_task_duration_min")),
            F.concat(F.lit("median_task_duration_min="), F.col("median_task_duration_min")),
        ).alias("evidence"),
    )
)

spill = (
    runs.filter(F.col("spill_gb") > 0)
    .select(
        "run_id", "job_name",
        F.lit("MEMORY_SPILL").alias("finding"),
        F.lit("Shuffle data does not fit in executor memory and spills to "
              "disk, slowing every stage that touches it.").alias("root_cause"),
        F.concat(F.lit("spill_gb="), F.col("spill_gb")).alias("evidence"),
    )
)

shuffle = (
    runs.filter(F.col("shuffle_gb_per_min") > SHUFFLE_GB_PER_MIN_THRESHOLD)
    .select(
        "run_id", "job_name",
        F.lit("SHUFFLE_PRESSURE").alias("finding"),
        F.lit("The job moves a large shuffle volume for its runtime: "
              "pre-aggregate before the shuffle, broadcast the small side, "
              "or repartition on the join key once.").alias("root_cause"),
        F.concat_ws(
            ", ",
            F.concat(F.lit("shuffle_gb_per_min="), F.round("shuffle_gb_per_min", 1)),
            F.concat(F.lit("shuffle_read_gb="), F.col("shuffle_read_gb")),
            F.concat(F.lit("shuffle_write_gb="), F.col("shuffle_write_gb")),
        ).alias("evidence"),
    )
)

gc = (
    runs.filter(F.col("gc_time_pct") > GC_PCT_THRESHOLD)
    .select(
        "run_id", "job_name",
        F.lit("GC_PRESSURE").alias("finding"),
        F.lit("Executors spend a large share of time in garbage collection: "
              "heap pressure from cached objects or oversized partitions.")
        .alias("root_cause"),
        F.concat(F.lit("gc_time_pct="), F.col("gc_time_pct")).alias("evidence"),
    )
)

perf_diagnostics = skew.unionByName(spill).unionByName(shuffle).unionByName(gc)

perf_diagnostics.write.mode("overwrite").saveAsTable(
    f"{CATALOG}.{SCHEMA}.perf_diagnostics")
print(f"perf_diagnostics: {perf_diagnostics.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary by job and finding
# MAGIC
# MAGIC The control job must not appear here. If it does, a threshold is wrong.

# COMMAND ----------

summary = (
    perf_diagnostics
    .groupBy("job_name", "finding")
    .agg(F.count("*").alias("runs_flagged"))
    .orderBy("job_name", "finding")
)
display(summary)

control_findings = perf_diagnostics.filter(F.col("job_name") == "gold_daily_sales").count()
assert control_findings == 0, (
    f"Healthy control job produced {control_findings} diagnostics; "
    "a threshold is mis-tuned."
)
print("Control job gold_daily_sales: 0 diagnostics, as expected.")
