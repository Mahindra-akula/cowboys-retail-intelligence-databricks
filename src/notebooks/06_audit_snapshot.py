# Databricks notebook source
# ============================================================
# 06_audit_snapshot — Immutable finance audit record
# Captures Delta table versions post-write, partner status,
# DQ summary. Enables exact reproduction of any Monday view.
#
# REPRODUCTION PATTERN (finance team):
#   SELECT bronze_delta_version, silver_delta_version, gold_delta_version
#   FROM cowboys.audit.weekly_snapshot_log
#   WHERE week_number = 42 AND year = 2025;
#   → Then: SELECT * FROM cowboys.gold.partner_weekly_summary VERSION AS OF <gold_v>;
# ============================================================

# COMMAND ----------
import uuid, json
from datetime import date
import pyspark.sql.functions as F

CATALOG           = "cowboys"
SCHEMA_BRONZE     = "bronze"
SCHEMA_SILVER     = "silver"
SCHEMA_GOLD       = "gold"
SCHEMA_AUDIT      = "audit"
BRONZE_RAW        = f"{CATALOG}.{SCHEMA_BRONZE}.raw_sellout"
SILVER_NORMALIZED = f"{CATALOG}.{SCHEMA_SILVER}.sellout_normalized"
SILVER_DQ_RESULTS = f"{CATALOG}.{SCHEMA_SILVER}.dq_results"
GOLD_PARTNER      = f"{CATALOG}.{SCHEMA_GOLD}.partner_weekly_summary"
AUDIT_SNAPSHOT    = f"{CATALOG}.{SCHEMA_AUDIT}.weekly_snapshot_log"

dbutils.widgets.text("current_week", "")
dbutils.widgets.text("current_year", "")
dbutils.widgets.text("pipeline_start_ts", "")

today       = date.today()
last_monday = today - __import__("datetime").timedelta(days=today.weekday())
current_week = int(dbutils.widgets.get("current_week") or str(last_monday.isocalendar()[1]))
current_year = int(dbutils.widgets.get("current_year") or str(last_monday.year))
pipeline_start = dbutils.widgets.get("pipeline_start_ts") or str(date.today())
print(f"Audit snapshot for week {current_week} / {current_year}")

# COMMAND ----------
# Create audit table if not exists
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA_AUDIT}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_SNAPSHOT} (
  snapshot_id           STRING    COMMENT 'UUID',
  run_date              DATE      COMMENT 'Monday date of this pipeline run',
  week_number           INT,
  year                  INT,
  bronze_delta_version  BIGINT    COMMENT 'Delta table version after bronze write',
  silver_delta_version  BIGINT    COMMENT 'Delta table version after silver write',
  gold_delta_version    BIGINT    COMMENT 'Delta table version after gold write',
  partners_received     STRING    COMMENT 'JSON array — partners with fresh files',
  partners_fallback     STRING    COMMENT 'JSON array — partners using fallback data',
  dq_summary            STRING    COMMENT 'JSON object — DQ check counts per partner',
  pipeline_start_ts     TIMESTAMP,
  pipeline_end_ts       TIMESTAMP,
  status                STRING    COMMENT 'SUCCESS | PARTIAL | FAILED'
) USING DELTA
TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 2555 days',
  'delta.deletedFileRetentionDuration' = 'interval 2555 days'
)
""")
print("Audit snapshot table ready.")

# COMMAND ----------
# Capture Delta table versions (latest version number after this run)
def get_delta_version(table_name):
    try:
        return spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 1").select("version").first()[0]
    except Exception:
        return -1

bronze_ver = get_delta_version(BRONZE_RAW)
silver_ver = get_delta_version(SILVER_NORMALIZED)
gold_ver   = get_delta_version(GOLD_PARTNER)
print(f"Delta versions  —  bronze: {bronze_ver}  silver: {silver_ver}  gold: {gold_ver}")

# COMMAND ----------
# Partners received (fresh, non-fallback)
partners_received = [
    r.partner_name for r in
    spark.table(SILVER_NORMALIZED)
         .filter((F.col("week_number") == current_week) &
                 (F.col("year") == current_year) &
                 (F.col("is_fallback") == False))
         .select("partner_name").distinct().collect()
]

# Partners on fallback
partners_fallback = [
    r.partner_name for r in
    spark.table(SILVER_NORMALIZED)
         .filter((F.col("week_number") == current_week) &
                 (F.col("year") == current_year) &
                 (F.col("is_fallback") == True))
         .select("partner_name").distinct().collect()
]

print(f"Received  ({len(partners_received)}): {partners_received}")
print(f"Fallback  ({len(partners_fallback)}): {partners_fallback}")

# COMMAND ----------
# Build DQ summary: {partner: {checks_passed: N, checks_failed: N, quarantined: bool}}
dq_rows = spark.table(SILVER_DQ_RESULTS).filter(
    (F.col("week_number") == current_week) & (F.col("year") == current_year)
).collect()

dq_summary = {}
for r in dq_rows:
    p = r.partner_name
    if p not in dq_summary:
        dq_summary[p] = {"checks_passed": 0, "checks_failed": 0, "quarantined": bool(r.quarantined)}
    if r.rows_failed == 0:
        dq_summary[p]["checks_passed"] += 1
    else:
        dq_summary[p]["checks_failed"] += 1

status = "PARTIAL" if partners_fallback else "SUCCESS"

# COMMAND ----------
# Ensure delta.logRetentionDuration is set on all key tables (set once, idempotent)
for tbl in [BRONZE_RAW, SILVER_NORMALIZED, GOLD_PARTNER]:
    try:
        spark.sql(f"""
        ALTER TABLE {tbl} SET TBLPROPERTIES (
          'delta.logRetentionDuration' = 'interval 2555 days',
          'delta.deletedFileRetentionDuration' = 'interval 2555 days'
        )""")
    except Exception:
        pass   # table may not exist yet on very first run

# COMMAND ----------
# Write audit snapshot row
snapshot_row = [(
    str(uuid.uuid4()),
    str(last_monday),
    current_week,
    current_year,
    bronze_ver,
    silver_ver,
    gold_ver,
    json.dumps(partners_received),
    json.dumps(partners_fallback),
    json.dumps(dq_summary),
    pipeline_start,
    str(date.today()),
    status,
)]

from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                                LongType, DateType, TimestampType)
snap_schema = StructType([
    StructField("snapshot_id",          StringType()),
    StructField("run_date",             StringType()),
    StructField("week_number",          IntegerType()),
    StructField("year",                 IntegerType()),
    StructField("bronze_delta_version", LongType()),
    StructField("silver_delta_version", LongType()),
    StructField("gold_delta_version",   LongType()),
    StructField("partners_received",    StringType()),
    StructField("partners_fallback",    StringType()),
    StructField("dq_summary",           StringType()),
    StructField("pipeline_start_ts",    StringType()),
    StructField("pipeline_end_ts",      StringType()),
    StructField("status",               StringType()),
])

df_snap = spark.createDataFrame(snapshot_row, snap_schema) \
    .withColumn("run_date",          F.to_date("run_date")) \
    .withColumn("pipeline_start_ts", F.to_timestamp("pipeline_start_ts")) \
    .withColumn("pipeline_end_ts",   F.to_timestamp("pipeline_end_ts"))

df_snap.write.format("delta").mode("append").saveAsTable(AUDIT_SNAPSHOT)

print(f"\nDone. Snapshot ID written — status: {status}")
print(f"Finance teams can reproduce this Monday's view with:")
print(f"  SELECT * FROM {GOLD_PARTNER} VERSION AS OF {gold_ver}")
