# Databricks notebook source
# ============================================================
# 05_build_gold — Build gold aggregation tables
# Aggregates silver to partner/category/sku summaries.
# Uses INSERT OVERWRITE for current week partition — idempotent.
# ============================================================

# COMMAND ----------
import pyspark.sql.functions as F
from datetime import date

CATALOG              = "cowboys"
SCHEMA_SILVER        = "silver"
SCHEMA_GOLD          = "gold"
SILVER_NORMALIZED    = f"{CATALOG}.{SCHEMA_SILVER}.sellout_normalized"
GOLD_PARTNER_WEEKLY  = f"{CATALOG}.{SCHEMA_GOLD}.partner_weekly_summary"
GOLD_CATEGORY_WEEKLY = f"{CATALOG}.{SCHEMA_GOLD}.category_weekly_summary"
GOLD_SKU_DETAIL      = f"{CATALOG}.{SCHEMA_GOLD}.sku_detail"

dbutils.widgets.text("current_week", "")
dbutils.widgets.text("current_year", "")
today       = date.today()
last_monday = today - __import__("datetime").timedelta(days=today.weekday())
current_week = int(dbutils.widgets.get("current_week") or str(last_monday.isocalendar()[1]))
current_year = int(dbutils.widgets.get("current_year") or str(last_monday.year))
print(f"Building gold for week {current_week} / {current_year}")

# COMMAND ----------
# Create gold schema and tables if not exist
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA_GOLD}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD_PARTNER_WEEKLY} (
  partner_name       STRING,
  region             STRING,
  week_ending        DATE,
  week_number        INT,
  year               INT,
  total_revenue_usd  DECIMAL(18,4),
  total_units        DECIMAL(18,2),
  store_count        INT,
  sku_count          INT,
  is_fallback        BOOLEAN  COMMENT 'True if any row is fallback data',
  has_dq_issues      BOOLEAN  COMMENT 'True if any DQ failure exists for partner/week',
  granularity        STRING,
  refreshed_at       TIMESTAMP
) USING DELTA
PARTITIONED BY (year)
TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 2555 days',
  'delta.deletedFileRetentionDuration' = 'interval 2555 days'
)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD_CATEGORY_WEEKLY} (
  category           STRING,
  region             STRING,
  week_ending        DATE,
  week_number        INT,
  year               INT,
  total_revenue_usd  DECIMAL(18,4),
  total_units        DECIMAL(18,2),
  partner_count      INT,
  is_any_fallback    BOOLEAN,
  refreshed_at       TIMESTAMP
) USING DELTA
PARTITIONED BY (year)
TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 2555 days',
  'delta.deletedFileRetentionDuration' = 'interval 2555 days'
)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD_SKU_DETAIL} (
  partner_name  STRING,
  store_id      STRING,
  sku_id        STRING,
  category      STRING,
  region        STRING,
  week_ending   DATE,
  week_number   INT,
  year          INT,
  units         DECIMAL(18,2),
  revenue_usd   DECIMAL(18,4),
  is_fallback   BOOLEAN,
  refreshed_at  TIMESTAMP
) USING DELTA
PARTITIONED BY (year, week_number)
TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 2555 days',
  'delta.deletedFileRetentionDuration' = 'interval 2555 days'
)
""")
print("Gold tables ready.")

# COMMAND ----------
# Register silver as a temp view filtered to current week
spark.table(SILVER_NORMALIZED).filter(
    (F.col("week_number") == current_week) & (F.col("year") == current_year)
).createOrReplaceTempView("silver_current_week")

# COMMAND ----------
# Gold 1: Partner weekly summary
spark.sql(f"""
INSERT INTO {GOLD_PARTNER_WEEKLY}
REPLACE WHERE week_number = {current_week} AND year = {current_year}
SELECT
    partner_name,
    region,
    MAX(week_ending)                          AS week_ending,
    week_number,
    year,
    CAST(SUM(revenue_usd)  AS DECIMAL(18,4))  AS total_revenue_usd,
    CAST(SUM(units)        AS DECIMAL(18,2))  AS total_units,
    COUNT(DISTINCT store_id)                  AS store_count,
    COUNT(DISTINCT sku_id)                    AS sku_count,
    BOOL_OR(is_fallback)                      AS is_fallback,
    BOOL_OR(NOT dq_passed)                    AS has_dq_issues,
    CASE
        WHEN COUNT(DISTINCT granularity) > 1 THEN 'mixed'
        ELSE FIRST(granularity)
    END                                       AS granularity,
    current_timestamp()                       AS refreshed_at
FROM silver_current_week
GROUP BY partner_name, region, week_number, year
""")
print(f"Done. {GOLD_PARTNER_WEEKLY}: {spark.table(GOLD_PARTNER_WEEKLY).filter(f'week_number={current_week} AND year={current_year}').count()} rows")

# COMMAND ----------
# Gold 2: Category weekly summary
spark.sql(f"""
INSERT INTO {GOLD_CATEGORY_WEEKLY}
REPLACE WHERE week_number = {current_week} AND year = {current_year}
SELECT
    category,
    region,
    MAX(week_ending)                          AS week_ending,
    week_number,
    year,
    CAST(SUM(revenue_usd)  AS DECIMAL(18,4))  AS total_revenue_usd,
    CAST(SUM(units)        AS DECIMAL(18,2))  AS total_units,
    COUNT(DISTINCT partner_name)              AS partner_count,
    BOOL_OR(is_fallback)                      AS is_any_fallback,
    current_timestamp()                       AS refreshed_at
FROM silver_current_week
GROUP BY category, region, week_number, year
""")
print(f"Done. {GOLD_CATEGORY_WEEKLY}: {spark.table(GOLD_CATEGORY_WEEKLY).filter(f'week_number={current_week} AND year={current_year}').count()} rows")

# COMMAND ----------
# Gold 3: SKU detail (sku-level partners only)
spark.sql(f"""
INSERT INTO {GOLD_SKU_DETAIL}
REPLACE WHERE week_number = {current_week} AND year = {current_year}
SELECT
    partner_name,
    store_id,
    sku_id,
    category,
    region,
    week_ending,
    week_number,
    year,
    CAST(units       AS DECIMAL(18,2)) AS units,
    CAST(revenue_usd AS DECIMAL(18,4)) AS revenue_usd,
    is_fallback,
    current_timestamp() AS refreshed_at
FROM silver_current_week
WHERE granularity = 'sku'
""")
print(f"Done. {GOLD_SKU_DETAIL}: {spark.table(GOLD_SKU_DETAIL).filter(f'week_number={current_week} AND year={current_year}').count()} rows")
