# Databricks notebook source
# ============================================================
# 01_ingest_bronze — File discovery, deduplication, raw load
# Reads CSVs from landing Volume, picks latest version per
# partner/week, writes to bronze Delta table, archives files,
# and logs every file to the audit file_ingestion_log.
# ============================================================

# COMMAND ----------
# Imports and config
import sys, re, uuid
from datetime import date, timedelta
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, LongType

CATALOG          = "cowboys"
SCHEMA_BRONZE    = "bronze"
SCHEMA_AUDIT     = "audit"
LANDING_VOLUME   = f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/landing"
ARCHIVE_VOLUME   = f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/archive"
BRONZE_RAW       = f"{CATALOG}.{SCHEMA_BRONZE}.raw_sellout"
FILE_LOG         = f"{CATALOG}.{SCHEMA_AUDIT}.file_ingestion_log"
FILE_PATTERN     = r"^(?P<partner>[a-z0-9_]+)_week(?P<week>\d+)_(?P<year>\d{4})_v(?P<version>\d+)\.csv$"

# COMMAND ----------
# Determine current processing week (can be overridden via widget for backfill)
dbutils.widgets.text("current_week", "")
dbutils.widgets.text("current_year", "")

today       = date.today()
last_monday = today - timedelta(days=today.weekday())
_default_week = str(last_monday.isocalendar()[1])
_default_year = str(last_monday.year)

current_week = int(dbutils.widgets.get("current_week") or _default_week)
current_year = int(dbutils.widgets.get("current_year") or _default_year)
print(f"Processing week: {current_week}, year: {current_year}")

# COMMAND ----------
# CREATE bronze tables if not exist
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA_BRONZE}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA_AUDIT}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE_RAW} (
  ingestion_id     STRING  COMMENT 'UUID per row',
  partner_name     STRING  COMMENT 'Partner key (lowercase)',
  file_name        STRING  COMMENT 'Source filename',
  file_version     INT     COMMENT 'Version number extracted from filename',
  week_number      INT     COMMENT 'ISO week number',
  year             INT     COMMENT 'ISO year',
  raw_store_id     STRING  COMMENT 'Store identifier as delivered (pre-mapping)',
  raw_category     STRING,
  raw_sku          STRING,
  raw_units        STRING,
  raw_revenue      STRING  COMMENT 'Revenue in local currency (raw string)',
  raw_week_date    STRING,
  raw_row          STRING  COMMENT 'Full CSV row serialised as JSON for audit',
  ingested_at      TIMESTAMP
) USING DELTA
PARTITIONED BY (year, week_number)
TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 2555 days',
  'delta.deletedFileRetentionDuration' = 'interval 2555 days'
)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {FILE_LOG} (
  log_id           STRING,
  partner_name     STRING,
  file_name        STRING,
  file_version     INT,
  week_number      INT,
  year             INT,
  row_count        INT,
  ingested_at      TIMESTAMP,
  status           STRING  COMMENT 'SUCCESS | SKIPPED_DUPLICATE | ERROR'
) USING DELTA
PARTITIONED BY (year)
TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 2555 days',
  'delta.deletedFileRetentionDuration' = 'interval 2555 days'
)
""")
print("Bronze tables ready.")

# COMMAND ----------
# List all files in landing Volume and parse names
landing_files = dbutils.fs.ls(LANDING_VOLUME)
parsed = []
for f in landing_files:
    m = re.match(FILE_PATTERN, f.name)
    if m:
        parsed.append({
            "file_path":    f.path,
            "file_name":    f.name,
            "file_size":    f.size,
            "partner_name": m.group("partner"),
            "week_number":  int(m.group("week")),
            "year":         int(m.group("year")),
            "version":      int(m.group("version")),
        })
    else:
        print(f"  SKIP (no match): {f.name}")

print(f"Files found: {len(parsed)}")

# COMMAND ----------
# Deduplicate — keep highest version per partner/week
# Two partners historically send v1 then v2; we always use the latest.
# All versions are logged; superseded ones get status=SKIPPED_DUPLICATE.
dedup = {}
for row in parsed:
    key = (row["partner_name"], row["week_number"], row["year"])
    if key not in dedup or row["version"] > dedup[key]["version"]:
        dedup[key] = row

selected   = {k: v for k, v in dedup.items()}
superseded = [
    r for r in parsed
    if (r["partner_name"], r["week_number"], r["year"]) in selected
    and r["version"] < selected[(r["partner_name"], r["week_number"], r["year"])]["version"]
]

print(f"Files to ingest: {len(selected)}  |  Duplicates skipped: {len(superseded)}")
for s in superseded:
    print(f"  SKIPPED_DUPLICATE: {s['file_name']} (superseded by v{selected[(s['partner_name'],s['week_number'],s['year'])]['version']})")

# COMMAND ----------
# Column mapping: convention index → {canonical: source_col_name}
COLUMN_MAP = {
    1: {"store_id":"store_id",    "revenue_local":"revenue",  "week_ending":"week_end",    "sku_id":"sku",      "category":"category", "units":"units"},
    2: {"store_id":"outlet_code", "revenue_local":"sales",    "week_ending":"period_end",  "sku_id":"sku_code", "category":"category", "units":"units_sold"},
    3: {"store_id":"location",    "revenue_local":"net_sales","week_ending":"report_date", "sku_id":"item_sku", "category":"product_category","units":"qty"},
}
PARTNER_META = {
    "walmart":{"col_conv":1}, "kroger":{"col_conv":1}, "costco_na":{"col_conv":2},
    "target":{"col_conv":1},  "walgreens":{"col_conv":3}, "cvs":{"col_conv":2},
    "7eleven_na":{"col_conv":1}, "loblaw":{"col_conv":2}, "circle_k_na":{"col_conv":3},
    "tesco":{"col_conv":2},   "carrefour":{"col_conv":3}, "aldi_eu":{"col_conv":1},
    "lidl":{"col_conv":2},    "rewe":{"col_conv":3}, "ahold":{"col_conv":1},
    "metro_cross":{"col_conv":2}, "circle_k_cross":{"col_conv":3}, "costco_cross":{"col_conv":1},
}

# COMMAND ----------
# Ingest selected files into bronze Delta table
ingest_log_rows = []

for key, meta in selected.items():
    partner = meta["partner_name"]
    fname   = meta["file_name"]
    fpath   = meta["file_path"]
    ver     = meta["version"]
    wk      = meta["week_number"]
    yr      = meta["year"]

    try:
        df_raw = spark.read.option("header","true").option("inferSchema","false").csv(fpath)
        col_conv = PARTNER_META.get(partner, {}).get("col_conv", 1)
        mapping  = COLUMN_MAP[col_conv]

        # Rename source columns to a consistent raw_* namespace
        store_col   = mapping["store_id"]
        rev_col     = mapping["revenue_local"]
        date_col    = mapping["week_ending"]
        sku_col     = mapping["sku_id"]
        cat_col     = mapping["category"]
        units_col   = mapping["units"]

        # Use getattr-safe column selection; fill missing columns with null
        def safe_col(df, c):
            return F.col(c) if c in df.columns else F.lit(None).cast("string")

        df_bronze = df_raw.select(
            F.lit(str(uuid.uuid4())).alias("ingestion_id"),
            F.lit(partner).alias("partner_name"),
            F.lit(fname).alias("file_name"),
            F.lit(ver).cast("int").alias("file_version"),
            F.lit(wk).cast("int").alias("week_number"),
            F.lit(yr).cast("int").alias("year"),
            safe_col(df_raw, store_col).alias("raw_store_id"),
            safe_col(df_raw, cat_col).alias("raw_category"),
            safe_col(df_raw, sku_col).alias("raw_sku"),
            safe_col(df_raw, units_col).alias("raw_units"),
            safe_col(df_raw, rev_col).alias("raw_revenue"),
            safe_col(df_raw, date_col).alias("raw_week_date"),
            F.to_json(F.struct(*[F.col(c) for c in df_raw.columns])).alias("raw_row"),
            F.current_timestamp().alias("ingested_at"),
        )

        row_count = df_bronze.count()
        df_bronze.write.format("delta").mode("append").partitionBy("year","week_number").saveAsTable(BRONZE_RAW)

        ingest_log_rows.append((str(uuid.uuid4()), partner, fname, ver, wk, yr, row_count, "SUCCESS"))
        print(f"  INGESTED: {fname}  ({row_count} rows)")

    except Exception as e:
        ingest_log_rows.append((str(uuid.uuid4()), partner, fname, ver, wk, yr, 0, f"ERROR: {str(e)[:200]}"))
        print(f"  ERROR: {fname} — {e}")

# Log superseded duplicates
for s in superseded:
    ingest_log_rows.append((str(uuid.uuid4()), s["partner_name"], s["file_name"], s["version"], s["week_number"], s["year"], 0, "SKIPPED_DUPLICATE"))

# COMMAND ----------
# Write file ingestion log
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

log_schema = StructType([
    StructField("log_id",        StringType()),
    StructField("partner_name",  StringType()),
    StructField("file_name",     StringType()),
    StructField("file_version",  IntegerType()),
    StructField("week_number",   IntegerType()),
    StructField("year",          IntegerType()),
    StructField("row_count",     IntegerType()),
    StructField("ingested_at",   StringType()),   # cast below
    StructField("status",        StringType()),
])

log_rows_with_ts = [(r[0],r[1],r[2],r[3],r[4],r[5],r[6],str(date.today()),r[7]) for r in ingest_log_rows]
df_log = spark.createDataFrame(log_rows_with_ts, log_schema) \
    .withColumn("ingested_at", F.to_timestamp("ingested_at"))

df_log.write.format("delta").mode("append").partitionBy("year").saveAsTable(FILE_LOG)
print(f"\nFile log written: {len(ingest_log_rows)} entries")

# COMMAND ----------
# Archive processed files (move from landing to archive)
for key, meta in selected.items():
    src = meta["file_path"]
    dst = src.replace(LANDING_VOLUME, ARCHIVE_VOLUME)
    try:
        dbutils.fs.mv(src, dst)
        print(f"  Archived: {meta['file_name']}")
    except Exception as e:
        print(f"  Archive failed (non-fatal): {meta['file_name']} — {e}")

# Archive superseded too
for s in superseded:
    src = s["file_path"]
    dst = src.replace(LANDING_VOLUME, ARCHIVE_VOLUME)
    try:
        dbutils.fs.mv(src, dst)
    except Exception:
        pass

# COMMAND ----------
print(f"\nDone. {BRONZE_RAW}: {spark.table(BRONZE_RAW).filter(f'week_number={current_week} AND year={current_year}').count()} rows ingested this week")
