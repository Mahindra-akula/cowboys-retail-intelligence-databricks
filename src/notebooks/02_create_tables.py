# Databricks notebook source
# ============================================================
# 02_create_tables — Create ALL Delta tables upfront
# Creates schemas (bronze, silver, gold, audit, sellout_na,
# sellout_eu) and every table used by the pipeline.
# Safe to re-run — all statements use IF NOT EXISTS.
# Run this ONCE before the first pipeline execution, or add
# as task_key "02_create_tables" (runs before 03_ingest_bronze).
# ============================================================

# COMMAND ----------
CATALOG = "cowboys"

# COMMAND ----------
# Create all schemas
for schema in ["bronze", "silver", "gold", "audit", "sellout_na", "sellout_eu"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
    print(f"Schema ready: {CATALOG}.{schema}")

# COMMAND ----------
# Create Unity Catalog Volumes (must exist as UC objects before any path access)
# CREATE VOLUME provisions the volume; the root path becomes available immediately.
for volume in ["landing", "archive", "quarantine"]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.{volume}")
    print(f"Volume ready: {CATALOG}.bronze.{volume}  →  /Volumes/{CATALOG}/bronze/{volume}/")

# COMMAND ----------
# BRONZE: raw_sellout
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.bronze.raw_sellout (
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
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days'
)
""")
print(f"Table ready: {CATALOG}.bronze.raw_sellout")

# COMMAND ----------
# AUDIT: file_ingestion_log
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.audit.file_ingestion_log (
  log_id        STRING,
  partner_name  STRING,
  file_name     STRING,
  file_version  INT,
  week_number   INT,
  year          INT,
  row_count     INT,
  ingested_at   TIMESTAMP,
  status        STRING  COMMENT 'SUCCESS | SKIPPED_DUPLICATE | ERROR'
) USING DELTA
PARTITIONED BY (year)
TBLPROPERTIES (
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days'
)
""")
print(f"Table ready: {CATALOG}.audit.file_ingestion_log")

# COMMAND ----------
# SILVER: sellout_normalized
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.silver.sellout_normalized (
  record_id       STRING        COMMENT 'UUID per record',
  partner_name    STRING,
  region          STRING        COMMENT 'NA | EU | CROSS',
  store_id        STRING        COMMENT 'Harmonised store identifier',
  sku_id          STRING        COMMENT 'NULL for category-level partners',
  category        STRING,
  units           DECIMAL(18,2),
  revenue_local   DECIMAL(18,4) COMMENT 'Revenue in original currency',
  currency_code   STRING,
  fx_rate_to_usd  DECIMAL(10,6),
  revenue_usd     DECIMAL(18,4) COMMENT 'Revenue converted to USD',
  week_ending     DATE,
  week_number     INT,
  year            INT,
  granularity     STRING        COMMENT 'sku | category',
  is_fallback     BOOLEAN       COMMENT 'True if copied from prior week',
  source_file     STRING,
  dq_passed       BOOLEAN,
  normalized_at   TIMESTAMP
) USING DELTA
PARTITIONED BY (year, week_number)
TBLPROPERTIES (
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days'
)
""")
print(f"Table ready: {CATALOG}.silver.sellout_normalized")

# COMMAND ----------
# SILVER: dq_results
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.silver.dq_results (
  dq_id          STRING,
  partner_name   STRING,
  file_name      STRING,
  week_number    INT,
  year           INT,
  check_name     STRING,
  severity       STRING        COMMENT 'HIGH | MEDIUM | LOW',
  rows_failed    INT,
  rows_total     INT,
  failure_pct    DECIMAL(5,2),
  sample_values  STRING        COMMENT 'JSON array of up to 5 failing examples',
  checked_at     TIMESTAMP,
  quarantined    BOOLEAN       COMMENT 'True if partner/week batch was quarantined'
) USING DELTA
PARTITIONED BY (year)
TBLPROPERTIES (
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days'
)
""")
print(f"Table ready: {CATALOG}.silver.dq_results")

# COMMAND ----------
# GOLD: partner_weekly_summary
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.gold.partner_weekly_summary (
  partner_name      STRING,
  region            STRING,
  week_ending       DATE,
  week_number       INT,
  year              INT,
  total_revenue_usd DECIMAL(18,4),
  total_units       DECIMAL(18,2),
  store_count       INT,
  sku_count         INT,
  is_fallback       BOOLEAN  COMMENT 'True if any row is fallback data',
  has_dq_issues     BOOLEAN  COMMENT 'True if any DQ failure for this partner/week',
  granularity       STRING,
  refreshed_at      TIMESTAMP
) USING DELTA
PARTITIONED BY (year)
TBLPROPERTIES (
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days'
)
""")
print(f"Table ready: {CATALOG}.gold.partner_weekly_summary")

# COMMAND ----------
# GOLD: category_weekly_summary
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.gold.category_weekly_summary (
  category          STRING,
  region            STRING,
  week_ending       DATE,
  week_number       INT,
  year              INT,
  total_revenue_usd DECIMAL(18,4),
  total_units       DECIMAL(18,2),
  partner_count     INT,
  is_any_fallback   BOOLEAN,
  refreshed_at      TIMESTAMP
) USING DELTA
PARTITIONED BY (year)
TBLPROPERTIES (
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days'
)
""")
print(f"Table ready: {CATALOG}.gold.category_weekly_summary")

# COMMAND ----------
# GOLD: sku_detail
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.gold.sku_detail (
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
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days'
)
""")
print(f"Table ready: {CATALOG}.gold.sku_detail")

# COMMAND ----------
# AUDIT: weekly_snapshot_log
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.audit.weekly_snapshot_log (
  snapshot_id           STRING   COMMENT 'UUID',
  run_date              DATE     COMMENT 'Monday date of this pipeline run',
  week_number           INT,
  year                  INT,
  bronze_delta_version  BIGINT   COMMENT 'Delta table version after bronze write',
  silver_delta_version  BIGINT   COMMENT 'Delta table version after silver write',
  gold_delta_version    BIGINT   COMMENT 'Delta table version after gold write',
  partners_received     STRING   COMMENT 'JSON array of partners with fresh files',
  partners_fallback     STRING   COMMENT 'JSON array of partners using fallback',
  dq_summary            STRING   COMMENT 'JSON: per-partner check counts',
  pipeline_start_ts     TIMESTAMP,
  pipeline_end_ts       TIMESTAMP,
  status                STRING   COMMENT 'SUCCESS | PARTIAL | FAILED'
) USING DELTA
TBLPROPERTIES (
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days'
)
""")
print(f"Table ready: {CATALOG}.audit.weekly_snapshot_log")

# COMMAND ----------
# Final summary
print("\n=== All tables created ===")
for schema in ["bronze", "silver", "gold", "audit"]:
    tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{schema}").collect()]
    print(f"  {CATALOG}.{schema}: {tables}")
