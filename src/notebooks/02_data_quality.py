# Databricks notebook source
# ============================================================
# 02_data_quality — DQ checks on bronze, quarantine HIGH failures
# Runs named checks per partner/week batch, writes results to
# silver.dq_results, and flags rows for quarantine when
# HIGH-severity checks exceed the failure threshold.
# ============================================================

# COMMAND ----------
import uuid
from datetime import date
import pyspark.sql.functions as F

CATALOG           = "cowboys"
SCHEMA_BRONZE     = "bronze"
SCHEMA_SILVER     = "silver"
SCHEMA_AUDIT      = "audit"
BRONZE_RAW        = f"{CATALOG}.{SCHEMA_BRONZE}.raw_sellout"
SILVER_DQ_RESULTS = f"{CATALOG}.{SCHEMA_SILVER}.dq_results"
QUARANTINE_VOLUME = f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/quarantine"
DQ_HIGH_PCT       = 20.0   # quarantine partner/week if HIGH check > this %

dbutils.widgets.text("current_week", "")
dbutils.widgets.text("current_year", "")

today       = date.today()
last_monday = today - __import__("datetime").timedelta(days=today.weekday())
current_week = int(dbutils.widgets.get("current_week") or str(last_monday.isocalendar()[1]))
current_year = int(dbutils.widgets.get("current_year") or str(last_monday.year))
print(f"DQ checks for week {current_week} / {current_year}")

# COMMAND ----------
# Create DQ results table if not exists
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA_SILVER}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_DQ_RESULTS} (
  dq_id          STRING,
  partner_name   STRING,
  file_name      STRING,
  week_number    INT,
  year           INT,
  check_name     STRING,
  severity       STRING  COMMENT 'HIGH | MEDIUM | LOW',
  rows_failed    INT,
  rows_total     INT,
  failure_pct    DECIMAL(5,2),
  sample_values  STRING  COMMENT 'JSON array of up to 5 failing examples',
  checked_at     TIMESTAMP,
  quarantined    BOOLEAN COMMENT 'True if partner/week batch was quarantined'
) USING DELTA
PARTITIONED BY (year)
TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 2555 days',
  'delta.deletedFileRetentionDuration' = 'interval 2555 days'
)
""")
print("DQ results table ready.")

# COMMAND ----------
# Load current week bronze data
df_bronze = spark.table(BRONZE_RAW).filter(
    (F.col("week_number") == current_week) & (F.col("year") == current_year)
)
total_rows = df_bronze.count()
print(f"Bronze rows this week: {total_rows}")

if total_rows == 0:
    dbutils.notebook.exit("No bronze rows found for this week — skipping DQ")

# COMMAND ----------
# DQ checks definition:
# (check_name, severity, spark_filter_expr — rows that FAIL the check)
DQ_CHECKS = [
    ("null_store_id",      "HIGH",   "raw_store_id IS NULL OR trim(raw_store_id) = ''"),
    ("null_revenue",       "HIGH",   "raw_revenue IS NULL OR trim(raw_revenue) = ''"),
    ("non_numeric_revenue","HIGH",   "raw_revenue IS NOT NULL AND TRY_CAST(raw_revenue AS DOUBLE) IS NULL"),
    ("negative_revenue",   "MEDIUM", "TRY_CAST(raw_revenue AS DOUBLE) IS NOT NULL AND TRY_CAST(raw_revenue AS DOUBLE) < 0"),
    ("null_units",         "MEDIUM", "raw_units IS NULL OR trim(raw_units) = ''"),
    ("invalid_date",       "HIGH",   "raw_week_date IS NOT NULL AND TRY_CAST(raw_week_date AS DATE) IS NULL"),
    ("null_category",      "LOW",    "raw_category IS NULL OR trim(raw_category) = ''"),
]

# COMMAND ----------
# Execute checks per partner, collect results
dq_results   = []
quarantine_keys = set()   # (partner_name, week_number, year)

partners_this_week = [r.partner_name for r in df_bronze.select("partner_name").distinct().collect()]

for partner in partners_this_week:
    df_p = df_bronze.filter(F.col("partner_name") == partner)
    total_p = df_p.count()
    file_name_val = df_p.select("file_name").first()[0] if total_p > 0 else ""

    for (check_name, severity, fail_expr) in DQ_CHECKS:
        df_fail = df_p.filter(fail_expr)
        rows_failed = df_fail.count()
        failure_pct = round(rows_failed / total_p * 100, 2) if total_p > 0 else 0.0

        # Collect up to 5 sample failing values for the store_id column
        samples = [r.raw_store_id for r in df_fail.select("raw_store_id").limit(5).collect()]
        sample_json = str(samples)

        dq_results.append({
            "dq_id":        str(uuid.uuid4()),
            "partner_name": partner,
            "file_name":    file_name_val,
            "week_number":  current_week,
            "year":         current_year,
            "check_name":   check_name,
            "severity":     severity,
            "rows_failed":  rows_failed,
            "rows_total":   total_p,
            "failure_pct":  failure_pct,
            "sample_values":sample_json,
            "quarantined":  False,
        })

        if severity == "HIGH" and failure_pct > DQ_HIGH_PCT:
            quarantine_keys.add((partner, current_week, current_year))
            print(f"  QUARANTINE triggered: {partner} / {check_name} — {failure_pct:.1f}% failed")

print(f"\nDQ checks complete. Quarantine keys: {len(quarantine_keys)}")

# COMMAND ----------
# Write quarantined rows to Volume as parquet (full audit trail, no data loss)
if quarantine_keys:
    for (partner, wk, yr) in quarantine_keys:
        df_q = df_bronze.filter(
            (F.col("partner_name") == partner) &
            (F.col("week_number") == wk) &
            (F.col("year") == yr)
        )
        q_path = f"{QUARANTINE_VOLUME}/{yr}/week{wk:02d}/{partner}"
        df_q.write.mode("overwrite").parquet(q_path)
        print(f"  Quarantined to: {q_path}  ({df_q.count()} rows)")

    # Mark quarantined flag in dq_results
    quarantine_partner_set = {k[0] for k in quarantine_keys}
    for r in dq_results:
        if r["partner_name"] in quarantine_partner_set:
            r["quarantined"] = True

# COMMAND ----------
# Write DQ results to silver table
from pyspark.sql.types import (StructType, StructField, StringType,
                                IntegerType, DoubleType, BooleanType)

# Use DoubleType for failure_pct here — Spark Connect (serverless) cannot auto-coerce
# Python float → DecimalType. The table DDL casts DECIMAL(5,2) on write.
dq_schema = StructType([
    StructField("dq_id",         StringType()),
    StructField("partner_name",  StringType()),
    StructField("file_name",     StringType()),
    StructField("week_number",   IntegerType()),
    StructField("year",          IntegerType()),
    StructField("check_name",    StringType()),
    StructField("severity",      StringType()),
    StructField("rows_failed",   IntegerType()),
    StructField("rows_total",    IntegerType()),
    StructField("failure_pct",   DoubleType()),
    StructField("sample_values", StringType()),
    StructField("quarantined",   BooleanType()),
])

dq_rows = [(
    r["dq_id"], r["partner_name"], r["file_name"], r["week_number"], r["year"],
    r["check_name"], r["severity"], r["rows_failed"], r["rows_total"],
    float(r["failure_pct"]), r["sample_values"], r["quarantined"]
) for r in dq_results]

df_dq = spark.createDataFrame(dq_rows, dq_schema) \
    .withColumn("checked_at", F.current_timestamp()) \
    .withColumn("failure_pct", F.col("failure_pct").cast("decimal(5,2)"))

df_dq.write.format("delta").mode("append").partitionBy("year").saveAsTable(SILVER_DQ_RESULTS)
print(f"\nDone. {SILVER_DQ_RESULTS}: {len(dq_results)} check results written")

# COMMAND ----------
# Summary display
spark.sql(f"""
SELECT partner_name, check_name, severity, rows_failed, rows_total,
       ROUND(failure_pct,1) AS failure_pct, quarantined
FROM {SILVER_DQ_RESULTS}
WHERE week_number = {current_week} AND year = {current_year}
ORDER BY severity, failure_pct DESC
""").show(50, truncate=False)
