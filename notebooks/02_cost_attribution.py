# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Cost attribution, spend anomalies, budget alerts
# MAGIC
# MAGIC Attributes every DBU to a team and job per day (`cost_attribution`),
# MAGIC flags daily spend anomalies with a z-score against rolling history, and
# MAGIC checks each team against its monthly budget (`budget_alerts`).
# MAGIC
# MAGIC Honesty notes:
# MAGIC - `estimated_cost` uses the `dbu_price_usd` assumption from
# MAGIC   `config/budgets.json`. It is a planning figure, not a bill. Replace the
# MAGIC   assumption with your contracted rate.
# MAGIC - The anomaly threshold (|z| > 3) and budget thresholds (WARN at 80%,
# MAGIC   CRITICAL at 100%) are design choices to tune, not measured optima.

# COMMAND ----------

import json

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "main"
SCHEMA = "finops_governance"

# Path to the repo config in your workspace (Git folder or Volume). Replace
# <your-workspace> with your workspace path.
CONFIG_DIR = "/Workspace/<your-workspace>/databricks-finops-governance/config"

with open(f"{CONFIG_DIR}/budgets.json") as f:
    budgets_config = json.load(f)

DBU_PRICE_USD = budgets_config["dbu_price_usd"]  # labelled assumption, see README
print(f"dbu_price_usd assumption: {DBU_PRICE_USD} (replace with your contracted rate)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Daily attribution per team and job
# MAGIC
# MAGIC Runs with a missing team are bucketed as `unattributed` and surfaced,
# MAGIC never silently spread across teams.

# COMMAND ----------

fact_job_runs = spark.table(f"{CATALOG}.{SCHEMA}.fact_job_runs")

cost_attribution = (
    fact_job_runs
    .withColumn("usage_date", F.to_date("start_ts"))
    .withColumn("team", F.coalesce(F.col("team"), F.lit("unattributed")))
    .groupBy("usage_date", "team", "job_name")
    .agg(
        F.count("*").alias("runs"),
        F.round(F.sum("dbu_consumed"), 2).alias("total_dbu"),
    )
    .withColumn("estimated_cost", F.round(F.col("total_dbu") * DBU_PRICE_USD, 2))
    .orderBy("usage_date", "team", "job_name")
)

cost_attribution.write.mode("overwrite").saveAsTable(
    f"{CATALOG}.{SCHEMA}.cost_attribution")
print(f"cost_attribution: {cost_attribution.count()} rows")
display(cost_attribution)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Spend anomalies (z-score vs rolling history)
# MAGIC
# MAGIC For each team, today's total DBU is compared with the mean and standard
# MAGIC deviation of the preceding days. |z| > 3 flags an anomaly. A minimum
# MAGIC history is required — with too few days the method reports insufficient
# MAGIC history instead of a verdict.

# COMMAND ----------

MIN_HISTORY_DAYS = 7
Z_THRESHOLD = 3.0  # design choice, tune on real data

daily_team_dbu = (
    cost_attribution
    .groupBy("usage_date", "team")
    .agg(F.sum("total_dbu").alias("daily_dbu"))
)

history_window = (
    Window.partitionBy("team")
    .orderBy("usage_date")
    .rowsBetween(Window.unboundedPreceding, -1)
)

anomalies = (
    daily_team_dbu
    .withColumn("history_days", F.count("daily_dbu").over(history_window))
    .withColumn("history_mean", F.avg("daily_dbu").over(history_window))
    .withColumn("history_stddev", F.stddev("daily_dbu").over(history_window))
    .withColumn(
        "z_score",
        F.when(
            (F.col("history_days") >= MIN_HISTORY_DAYS)
            & (F.col("history_stddev") > 0),
            (F.col("daily_dbu") - F.col("history_mean")) / F.col("history_stddev"),
        ),
    )
    .filter(F.abs(F.col("z_score")) > Z_THRESHOLD)
    .orderBy("usage_date", "team")
)

print("Spend anomalies (|z| > 3 vs rolling history):")
display(anomalies)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Budget alerts
# MAGIC
# MAGIC Month-to-date actual vs the monthly budget per team from
# MAGIC `config/budgets.json`: OK below 80%, WARN at or above 80%, CRITICAL at
# MAGIC or above 100%. Notebook 06 raises if any team is CRITICAL.

# COMMAND ----------

WARN_PCT = 80.0      # design choice
CRITICAL_PCT = 100.0  # design choice

budgets = spark.createDataFrame(
    [(b["team"], float(b["budget_dbu_monthly"])) for b in budgets_config["budgets"]],
    ["team", "budget_dbu_monthly"],
)

actuals = (
    cost_attribution
    .groupBy("team")
    .agg(F.round(F.sum("total_dbu"), 2).alias("actual_dbu"))
)

budget_alerts = (
    budgets.join(actuals, on="team", how="left")
    .withColumn("actual_dbu", F.coalesce(F.col("actual_dbu"), F.lit(0.0)))
    .withColumn(
        "pct_of_budget",
        F.round(F.col("actual_dbu") / F.col("budget_dbu_monthly") * 100, 1),
    )
    .withColumn(
        "alert_level",
        F.when(F.col("pct_of_budget") >= CRITICAL_PCT, "CRITICAL")
        .when(F.col("pct_of_budget") >= WARN_PCT, "WARN")
        .otherwise("OK"),
    )
    .orderBy(F.desc("pct_of_budget"))
)

budget_alerts.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.budget_alerts")
display(budget_alerts)
