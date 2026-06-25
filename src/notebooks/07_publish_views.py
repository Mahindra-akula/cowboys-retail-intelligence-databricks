# Databricks notebook source
# ============================================================
# 07_publish_views — Create/refresh SQL views for consumers
# Power BI: v_sellout_current, v_fallback_flags, v_sku_detail
# Monitoring: v_pipeline_health (Databricks AI/BI)
# GDPR: sellout_na.v_sellout_na, sellout_eu.v_sellout_eu
# Finance: audit.v_snapshot_reproduction
# ============================================================

# COMMAND ----------
import pyspark.sql.functions as F

CATALOG              = "cowboys"
GOLD_PARTNER_WEEKLY  = f"{CATALOG}.gold.partner_weekly_summary"
GOLD_CATEGORY_WEEKLY = f"{CATALOG}.gold.category_weekly_summary"
GOLD_SKU_DETAIL      = f"{CATALOG}.gold.sku_detail"
SILVER_DQ_RESULTS    = f"{CATALOG}.silver.dq_results"
AUDIT_SNAPSHOT       = f"{CATALOG}.audit.weekly_snapshot_log"
FILE_LOG             = f"{CATALOG}.audit.file_ingestion_log"

# Ensure GDPR schemas exist
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.sellout_na")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.sellout_eu")
print("GDPR view schemas ready.")

# COMMAND ----------
# Power BI View 1: Current week unified partner view (all regions)
# This is the primary connection point for the Monday 9am dashboard.
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.gold.v_sellout_current AS
SELECT
    partner_name,
    region,
    week_ending,
    week_number,
    year,
    total_revenue_usd,
    total_units,
    store_count,
    sku_count,
    is_fallback,
    has_dq_issues,
    granularity,
    refreshed_at
FROM {GOLD_PARTNER_WEEKLY}
WHERE year  = YEAR(current_date())
  AND week_number = WEEKOFYEAR(DATE_SUB(current_date(), DAYOFWEEK(current_date()) - 2))
""")
print("View created: cowboys.gold.v_sellout_current")

# COMMAND ----------
# Power BI View 2: Fallback banner flags
# Power BI uses this for conditional formatting — red background when is_fallback=true.
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.gold.v_fallback_flags AS
SELECT
    partner_name,
    region,
    week_number,
    year,
    week_ending,
    is_fallback,
    CASE
        WHEN is_fallback THEN CONCAT('DATA FROM PRIOR WEEK — FILE NOT RECEIVED (week ending ', CAST(DATE_SUB(week_ending,7) AS STRING), ')')
        ELSE 'CURRENT DATA'
    END AS data_status_banner
FROM {GOLD_PARTNER_WEEKLY}
""")
print("View created: cowboys.gold.v_fallback_flags")

# COMMAND ----------
# Power BI View 3: Category summary for drill-through
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.gold.v_category_current AS
SELECT
    category,
    region,
    week_ending,
    week_number,
    year,
    total_revenue_usd,
    total_units,
    partner_count,
    is_any_fallback,
    refreshed_at
FROM {GOLD_CATEGORY_WEEKLY}
WHERE year = YEAR(current_date())
  AND week_number = WEEKOFYEAR(DATE_SUB(current_date(), DAYOFWEEK(current_date()) - 2))
""")
print("View created: cowboys.gold.v_category_current")

# COMMAND ----------
# Power BI View 4: SKU detail (current week, drill-through from partner summary)
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.gold.v_sku_detail_current AS
SELECT
    partner_name,
    store_id,
    sku_id,
    category,
    region,
    week_ending,
    week_number,
    year,
    units,
    revenue_usd,
    is_fallback,
    refreshed_at
FROM {GOLD_SKU_DETAIL}
WHERE year = YEAR(current_date())
  AND week_number = WEEKOFYEAR(DATE_SUB(current_date(), DAYOFWEEK(current_date()) - 2))
""")
print("View created: cowboys.gold.v_sku_detail_current")

# COMMAND ----------
# GDPR View — NA partners only (cowboys.sellout_na schema)
# In prod: this schema is accessible only to NA workspace / NA analysts
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.sellout_na.v_sellout_na AS
SELECT *
FROM {GOLD_PARTNER_WEEKLY}
WHERE region IN ('NA')
""")
print("View created: cowboys.sellout_na.v_sellout_na")

# COMMAND ----------
# GDPR View — EU partners only (cowboys.sellout_eu schema)
# In prod: this schema is accessible only to EU workspace / EU analysts (West Europe region)
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.sellout_eu.v_sellout_eu AS
SELECT *
FROM {GOLD_PARTNER_WEEKLY}
WHERE region IN ('EU')
""")
print("View created: cowboys.sellout_eu.v_sellout_eu")

# COMMAND ----------
# CROSS-regional view: shown in both but query routes per workspace in prod
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.gold.v_sellout_cross AS
SELECT *
FROM {GOLD_PARTNER_WEEKLY}
WHERE region = 'CROSS'
""")
print("View created: cowboys.gold.v_sellout_cross")

# COMMAND ----------
# Finance audit reproduction view
# Finance uses this to find Delta versions, then runs:
#   SELECT * FROM cowboys.gold.partner_weekly_summary VERSION AS OF <gold_delta_version>
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.audit.v_snapshot_reproduction AS
SELECT
    snapshot_id,
    run_date,
    week_number,
    year,
    bronze_delta_version,
    silver_delta_version,
    gold_delta_version,
    partners_received,
    partners_fallback,
    dq_summary,
    pipeline_start_ts,
    pipeline_end_ts,
    status
FROM {AUDIT_SNAPSHOT}
ORDER BY run_date DESC
""")
print("View created: cowboys.audit.v_snapshot_reproduction")

# COMMAND ----------
# Databricks AI/BI monitoring view — pipeline health for data engineering team
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.audit.v_pipeline_health AS
SELECT
    s.run_date,
    s.week_number,
    s.year,
    s.status,
    SIZE(FROM_JSON(s.partners_received, 'ARRAY<STRING>'))  AS partners_received_count,
    SIZE(FROM_JSON(s.partners_fallback, 'ARRAY<STRING>'))  AS partners_fallback_count,
    18 - SIZE(FROM_JSON(s.partners_received, 'ARRAY<STRING>')) AS partners_missing_count,
    dq.total_checks,
    dq.failed_checks,
    dq.quarantined_partners,
    s.pipeline_start_ts,
    s.pipeline_end_ts,
    ROUND(
        (UNIX_TIMESTAMP(s.pipeline_end_ts) - UNIX_TIMESTAMP(s.pipeline_start_ts)) / 60.0,
        1
    ) AS pipeline_duration_minutes
FROM {AUDIT_SNAPSHOT} s
LEFT JOIN (
    SELECT
        week_number,
        year,
        COUNT(*)                           AS total_checks,
        SUM(CASE WHEN rows_failed > 0 THEN 1 ELSE 0 END) AS failed_checks,
        COUNT(DISTINCT CASE WHEN quarantined THEN partner_name END) AS quarantined_partners
    FROM {SILVER_DQ_RESULTS}
    GROUP BY week_number, year
) dq ON s.week_number = dq.week_number AND s.year = dq.year
ORDER BY s.run_date DESC
""")
print("View created: cowboys.audit.v_pipeline_health")

# COMMAND ----------
print("\n=== All views published ===")
print("Power BI connections (Direct Query or import):")
print("  cowboys.gold.v_sellout_current        — Partner weekly summary")
print("  cowboys.gold.v_fallback_flags          — Missing file banners")
print("  cowboys.gold.v_category_current        — Category breakdown")
print("  cowboys.gold.v_sku_detail_current      — SKU drill-through")
print("\nGDPR-isolated views:")
print("  cowboys.sellout_na.v_sellout_na        — NA partners only")
print("  cowboys.sellout_eu.v_sellout_eu        — EU partners only")
print("\nFinance audit:")
print("  cowboys.audit.v_snapshot_reproduction  — Delta versions per week")
print("\nDatabricks AI/BI monitoring:")
print("  cowboys.audit.v_pipeline_health        — Pipeline KPIs dashboard")
