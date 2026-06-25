# Databricks notebook source
# ============================================================
# 03_normalize_silver — Column harmonisation + FX conversion
# Reads non-quarantined bronze rows, renames columns per
# partner convention, casts types, converts revenue to USD,
# and MERGEs into silver.sellout_normalized idempotently.
# ============================================================

# COMMAND ----------
import uuid
from datetime import date
import pyspark.sql.functions as F
from delta.tables import DeltaTable

CATALOG           = "cowboys"
SCHEMA_BRONZE     = "bronze"
SCHEMA_SILVER     = "silver"
BRONZE_RAW        = f"{CATALOG}.{SCHEMA_BRONZE}.raw_sellout"
SILVER_DQ_RESULTS = f"{CATALOG}.{SCHEMA_SILVER}.dq_results"
SILVER_NORMALIZED = f"{CATALOG}.{SCHEMA_SILVER}.sellout_normalized"

dbutils.widgets.text("current_week", "")
dbutils.widgets.text("current_year", "")
today       = date.today()
last_monday = today - __import__("datetime").timedelta(days=today.weekday())
current_week = int(dbutils.widgets.get("current_week") or str(last_monday.isocalendar()[1]))
current_year = int(dbutils.widgets.get("current_year") or str(last_monday.year))
print(f"Normalising week {current_week} / {current_year}")

# COMMAND ----------
# Create silver normalized table if not exists
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA_SILVER}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_NORMALIZED} (
  record_id       STRING    COMMENT 'UUID per record',
  partner_name    STRING,
  region          STRING    COMMENT 'NA | EU | CROSS',
  store_id        STRING    COMMENT 'Harmonised store identifier',
  sku_id          STRING    COMMENT 'NULL for category-level partners',
  category        STRING,
  units           DECIMAL(18,2),
  revenue_local   DECIMAL(18,4) COMMENT 'Revenue in original currency',
  currency_code   STRING,
  fx_rate_to_usd  DECIMAL(10,6),
  revenue_usd     DECIMAL(18,4) COMMENT 'Revenue converted to USD',
  week_ending     DATE,
  week_number     INT,
  year            INT,
  granularity     STRING    COMMENT 'sku | category',
  is_fallback     BOOLEAN   COMMENT 'True if copied from prior week (file not received)',
  source_file     STRING,
  dq_passed       BOOLEAN,
  normalized_at   TIMESTAMP
) USING DELTA
PARTITIONED BY (year, week_number)
TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 2555 days',
  'delta.deletedFileRetentionDuration' = 'interval 2555 days'
)
""")
print("Silver table ready.")

# COMMAND ----------
# Partner metadata for normalization
PARTNER_META = {
    "walmart":       {"region":"NA",    "currency":"USD","col_conv":1,"granularity":"sku"},
    "kroger":        {"region":"NA",    "currency":"USD","col_conv":1,"granularity":"sku"},
    "costco_na":     {"region":"NA",    "currency":"USD","col_conv":2,"granularity":"sku"},
    "target":        {"region":"NA",    "currency":"USD","col_conv":1,"granularity":"sku"},
    "walgreens":     {"region":"NA",    "currency":"USD","col_conv":3,"granularity":"category"},
    "cvs":           {"region":"NA",    "currency":"USD","col_conv":2,"granularity":"category"},
    "7eleven_na":    {"region":"NA",    "currency":"USD","col_conv":1,"granularity":"sku"},
    "loblaw":        {"region":"NA",    "currency":"CAD","col_conv":2,"granularity":"sku"},
    "circle_k_na":   {"region":"NA",    "currency":"USD","col_conv":3,"granularity":"sku"},
    "tesco":         {"region":"EU",    "currency":"EUR","col_conv":2,"granularity":"sku"},
    "carrefour":     {"region":"EU",    "currency":"EUR","col_conv":3,"granularity":"sku"},
    "aldi_eu":       {"region":"EU",    "currency":"EUR","col_conv":1,"granularity":"category"},
    "lidl":          {"region":"EU",    "currency":"EUR","col_conv":2,"granularity":"sku"},
    "rewe":          {"region":"EU",    "currency":"EUR","col_conv":3,"granularity":"sku"},
    "ahold":         {"region":"EU",    "currency":"EUR","col_conv":1,"granularity":"sku"},
    "metro_cross":   {"region":"CROSS", "currency":"EUR","col_conv":2,"granularity":"sku"},
    "circle_k_cross":{"region":"CROSS", "currency":"USD","col_conv":3,"granularity":"sku"},
    "costco_cross":  {"region":"CROSS", "currency":"USD","col_conv":1,"granularity":"sku"},
}

FX_RATES = {"USD":1.0, "EUR":1.08, "CAD":0.74}

# COMMAND ----------
# Identify quarantined partners this week — exclude them from silver
quarantined_partners = [
    r.partner_name for r in
    spark.table(SILVER_DQ_RESULTS)
         .filter((F.col("week_number") == current_week) &
                 (F.col("year") == current_year) &
                 (F.col("quarantined") == True))
         .select("partner_name").distinct().collect()
]
print(f"Quarantined partners (excluded from silver): {quarantined_partners}")

# COMMAND ----------
# Load bronze rows for this week, excluding quarantined partners
df_bronze = spark.table(BRONZE_RAW).filter(
    (F.col("week_number") == current_week) &
    (F.col("year") == current_year)
)
if quarantined_partners:
    df_bronze = df_bronze.filter(~F.col("partner_name").isin(quarantined_partners))

partners = [r.partner_name for r in df_bronze.select("partner_name").distinct().collect()]
print(f"Partners to normalise: {partners}")

# COMMAND ----------
# Process each partner — PySpark required here because column names vary per partner
all_normalized = []

for partner in partners:
    meta      = PARTNER_META.get(partner, {"region":"NA","currency":"USD","col_conv":1,"granularity":"sku"})
    region    = meta["region"]
    currency  = meta["currency"]
    gran      = meta["granularity"]
    fx_rate   = FX_RATES.get(currency, 1.0)

    df_p = df_bronze.filter(F.col("partner_name") == partner)

    df_norm = df_p.select(
        F.expr("uuid()").alias("record_id"),
        F.col("partner_name"),
        F.lit(region).alias("region"),
        F.trim(F.col("raw_store_id")).alias("store_id"),
        F.when(F.col("raw_sku").isNotNull() & (F.trim(F.col("raw_sku")) != ""),
               F.trim(F.col("raw_sku"))).otherwise(F.lit(None)).alias("sku_id"),
        F.trim(F.col("raw_category")).alias("category"),
        F.coalesce(F.col("raw_units").cast("decimal(18,2)"), F.lit(0)).alias("units"),
        F.coalesce(F.col("raw_revenue").cast("decimal(18,4)"), F.lit(0)).alias("revenue_local"),
        F.lit(currency).alias("currency_code"),
        F.lit(fx_rate).cast("decimal(10,6)").alias("fx_rate_to_usd"),
        (F.coalesce(F.col("raw_revenue").cast("decimal(18,4)"), F.lit(0)) *
         F.lit(fx_rate)).cast("decimal(18,4)").alias("revenue_usd"),
        F.coalesce(
            F.to_date(F.col("raw_week_date"), "yyyy-MM-dd"),
            F.to_date(F.col("raw_week_date"), "MM/dd/yyyy"),
            F.to_date(F.col("raw_week_date"), "dd-MM-yyyy")
        ).alias("week_ending"),
        F.col("week_number"),
        F.col("year"),
        F.lit(gran).alias("granularity"),
        F.lit(False).alias("is_fallback"),
        F.col("file_name").alias("source_file"),
        F.lit(True).alias("dq_passed"),
        F.current_timestamp().alias("normalized_at"),
    ).filter(F.col("store_id").isNotNull() & (F.col("store_id") != ""))   # drop rows that failed null_store_id

    all_normalized.append(df_norm)
    print(f"  {partner}: {df_norm.count()} rows normalised")

# COMMAND ----------
# Union all partners and MERGE into silver (idempotent re-run safe)
if not all_normalized:
    print("No rows to normalise this week.")
    dbutils.notebook.exit("Nothing to normalize")

from functools import reduce
df_all = reduce(lambda a, b: a.union(b), all_normalized)

# MERGE into silver — deduplicate on natural key
dt_silver = DeltaTable.forName(spark, SILVER_NORMALIZED)

dt_silver.alias("t").merge(
    df_all.alias("s"),
    """t.partner_name = s.partner_name
    AND t.store_id = s.store_id
    AND t.week_number = s.week_number
    AND t.year = s.year
    AND COALESCE(t.sku_id,'__NULL__') = COALESCE(s.sku_id,'__NULL__')
    AND t.is_fallback = false"""
).whenMatchedUpdateAll(
).whenNotMatchedInsertAll(
).execute()

print(f"\nDone. {SILVER_NORMALIZED}: {spark.table(SILVER_NORMALIZED).filter(f'week_number={current_week} AND year={current_year}').count()} rows this week")
