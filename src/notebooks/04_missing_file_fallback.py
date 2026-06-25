# Databricks notebook source
# ============================================================
# 04_missing_file_fallback — Detect missing partners, carry
# forward prior week data with is_fallback=True flag.
# Finance and commercial teams see a banner:
# "DATA FROM PRIOR WEEK — FILE NOT RECEIVED"
# ============================================================

# COMMAND ----------
import uuid
from datetime import date
import pyspark.sql.functions as F
from delta.tables import DeltaTable

CATALOG           = "cowboys"
SCHEMA_SILVER     = "silver"
SILVER_NORMALIZED = f"{CATALOG}.{SCHEMA_SILVER}.sellout_normalized"

dbutils.widgets.text("current_week", "")
dbutils.widgets.text("current_year", "")
today       = date.today()
last_monday = today - __import__("datetime").timedelta(days=today.weekday())
current_week = int(dbutils.widgets.get("current_week") or str(last_monday.isocalendar()[1]))
current_year = int(dbutils.widgets.get("current_year") or str(last_monday.year))

# Handle week rollover for prior week lookup
prior_week = current_week - 1 if current_week > 1 else 52
prior_year = current_year if current_week > 1 else current_year - 1
print(f"Current: week {current_week}/{current_year}  |  Prior: week {prior_week}/{prior_year}")

# COMMAND ----------
# Full set of expected partners
ALL_PARTNERS = [
    "walmart","kroger","costco_na","target","walgreens","cvs",
    "7eleven_na","loblaw","circle_k_na","tesco","carrefour",
    "aldi_eu","lidl","rewe","ahold",
    "metro_cross","circle_k_cross","costco_cross"
]

# COMMAND ----------
# Partners that actually delivered fresh data this week
received_partners = [
    r.partner_name for r in
    spark.table(SILVER_NORMALIZED)
         .filter((F.col("week_number") == current_week) &
                 (F.col("year") == current_year) &
                 (F.col("is_fallback") == False))
         .select("partner_name").distinct().collect()
]

missing_partners = [p for p in ALL_PARTNERS if p not in received_partners]

print(f"Partners received ({len(received_partners)}): {received_partners}")
print(f"Partners MISSING ({len(missing_partners)}): {missing_partners}")

if not missing_partners:
    print("All partners delivered — no fallback needed.")
    dbutils.notebook.exit("No fallback required")

# COMMAND ----------
# For each missing partner, copy prior week data with shifted week_ending and is_fallback=True
# MERGE ensures idempotency — re-running will not duplicate fallback rows

dt_silver = DeltaTable.forName(spark, SILVER_NORMALIZED)

for partner in missing_partners:
    # Check prior week has data for this partner
    prior_count = spark.table(SILVER_NORMALIZED).filter(
        (F.col("partner_name") == partner) &
        (F.col("week_number") == prior_week) &
        (F.col("year") == prior_year) &
        (F.col("is_fallback") == False)
    ).count()

    if prior_count == 0:
        print(f"  SKIP {partner}: no prior week data available")
        continue

    df_prior = spark.table(SILVER_NORMALIZED).filter(
        (F.col("partner_name") == partner) &
        (F.col("week_number") == prior_week) &
        (F.col("year") == prior_year) &
        (F.col("is_fallback") == False)
    )

    # Shift week_ending by 7 days to align with current week
    df_fallback = df_prior.select(
        F.expr("uuid()").alias("record_id"),
        F.col("partner_name"),
        F.col("region"),
        F.col("store_id"),
        F.col("sku_id"),
        F.col("category"),
        F.col("units"),
        F.col("revenue_local"),
        F.col("currency_code"),
        F.col("fx_rate_to_usd"),
        F.col("revenue_usd"),
        F.date_add(F.col("week_ending"), 7).alias("week_ending"),
        F.lit(current_week).alias("week_number"),
        F.lit(current_year).alias("year"),
        F.col("granularity"),
        F.lit(True).alias("is_fallback"),
        F.concat(F.col("source_file"), F.lit("_FALLBACK")).alias("source_file"),
        F.col("dq_passed"),
        F.current_timestamp().alias("normalized_at"),
    )

    dt_silver.alias("t").merge(
        df_fallback.alias("s"),
        """t.partner_name = s.partner_name
        AND t.store_id = s.store_id
        AND t.week_number = s.week_number
        AND t.year = s.year
        AND COALESCE(t.sku_id,'__NULL__') = COALESCE(s.sku_id,'__NULL__')
        AND t.is_fallback = true"""
    ).whenMatchedUpdateAll(
    ).whenNotMatchedInsertAll(
    ).execute()

    print(f"  FALLBACK inserted: {partner}  ({prior_count} rows, week {current_week}/{current_year})")

# COMMAND ----------
# Confirm fallback rows in silver
fallback_count = spark.table(SILVER_NORMALIZED).filter(
    (F.col("week_number") == current_week) &
    (F.col("year") == current_year) &
    (F.col("is_fallback") == True)
).count()

print(f"\nDone. Fallback rows in silver this week: {fallback_count}")
print(f"Missing partners: {missing_partners}")
