# Databricks notebook source
# ============================================================
# 00_seed_demo_data — One-time demo seeder
# Generates 18 synthetic partner CSV files into the landing Volume.
# Run this ONCE before the first pipeline execution.
# This notebook is NOT part of the weekly job DAG.
# ============================================================

# COMMAND ----------
# Imports and config
import sys, os, csv, io, re
import pyspark.sql.functions as F
from datetime import date, timedelta

sys.path.insert(0, "/Workspace/Repos")
CATALOG          = "cowboys"
SCHEMA_BRONZE    = "bronze"
LANDING_VOLUME   = f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/landing"
ARCHIVE_VOLUME   = f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/archive"
QUARANTINE_VOLUME= f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/quarantine"

# Target week: most recent Monday
today      = date.today()
last_monday= today - timedelta(days=today.weekday())
WEEK_NUM   = last_monday.isocalendar()[1]
YEAR       = last_monday.year
WEEK_LABEL = f"week{WEEK_NUM:02d}_{YEAR}"
print(f"Seeding for {WEEK_LABEL} (week ending: {last_monday + timedelta(days=6)})")

# COMMAND ----------
# Create schemas first, then Volumes (Volumes require their parent schema to exist)
for schema in [SCHEMA_BRONZE, "silver", "gold", "audit", "sellout_na", "sellout_eu"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
    print(f"Schema ready: {CATALOG}.{schema}")

# Create Unity Catalog Volumes — must be UC objects before any path access
for volume in ["landing", "archive", "quarantine"]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA_BRONZE}.{volume}")
    print(f"Volume ready: /Volumes/{CATALOG}/{SCHEMA_BRONZE}/{volume}/")

# COMMAND ----------
# Partner definitions: (name, region, currency, col_convention, granularity, has_duplicate)
# col_convention 1: store_id / revenue / week_end / sku / category / units
# col_convention 2: outlet_code / sales / period_end / sku_code / category / units_sold
# col_convention 3: location / net_sales / report_date / item_sku / product_category / qty

PARTNERS = [
    ("walmart",       "NA",    "USD", 1, "sku",      False),
    ("kroger",        "NA",    "USD", 1, "sku",      False),
    ("costco_na",     "NA",    "USD", 2, "sku",      False),
    ("target",        "NA",    "USD", 1, "sku",      False),
    ("walgreens",     "NA",    "USD", 3, "category", True),   # sends v1 + v2
    ("cvs",           "NA",    "USD", 2, "category", False),
    ("7eleven_na",    "NA",    "USD", 1, "sku",      False),
    ("loblaw",        "NA",    "CAD", 2, "sku",      True),   # sends v1 + v2
    ("circle_k_na",   "NA",    "USD", 3, "sku",      False),
    ("tesco",         "EU",    "EUR", 2, "sku",      False),
    ("carrefour",     "EU",    "EUR", 3, "sku",      False),
    ("aldi_eu",       "EU",    "EUR", 1, "category", False),
    # lidl intentionally SKIPPED — simulates missing file scenario
    ("rewe",          "EU",    "EUR", 3, "sku",      False),
    ("ahold",         "EU",    "EUR", 1, "sku",      False),
    ("metro_cross",   "CROSS", "EUR", 2, "sku",      False),
    ("circle_k_cross","CROSS", "USD", 3, "sku",      False),
    ("costco_cross",  "CROSS", "USD", 1, "sku",      False),
]

CATEGORIES = ["Beverages", "Snacks", "Dairy", "Confectionery"]
STORES     = ["S001","S002","S003","S004","S005"]

# Column headers per convention
HEADERS = {
    1: ["store_id",    "category", "sku",      "units", "revenue",  "week_end"],
    2: ["outlet_code", "category", "sku_code", "units_sold", "sales", "period_end"],
    3: ["location",    "product_category", "item_sku", "qty",  "net_sales", "report_date"],
}

# Revenue multipliers per currency to make numbers realistic
BASE_REVENUE = {"USD": 12500.0, "EUR": 11800.0, "CAD": 15500.0}

week_ending_str = str(last_monday + timedelta(days=6))

# COMMAND ----------
# Generate and write CSV files to landing Volume

import random
random.seed(42)

files_written = []

for (name, region, currency, col_conv, granularity, has_dup) in PARTNERS:
    headers = HEADERS[col_conv]
    rows = []

    for store in STORES:
        for cat in CATEGORIES:
            units = random.randint(50, 500)
            rev   = round(BASE_REVENUE[currency] * random.uniform(0.6, 1.4), 2)
            sku   = f"SKU-{name[:3].upper()}-{cat[:3].upper()}-{store}" if granularity == "sku" else ""

            if col_conv == 1:
                rows.append([store, cat, sku, units, rev, week_ending_str])
            elif col_conv == 2:
                rows.append([store, cat, sku, units, rev, week_ending_str])
            elif col_conv == 3:
                rows.append([store, cat, sku, units, rev, week_ending_str])

    # Write v1 file
    versions = [1, 2] if has_dup else [1]
    for ver in versions:
        fname = f"{name}_{WEEK_LABEL}_v{ver}.csv"
        fpath = f"{LANDING_VOLUME}/{fname}"
        buf   = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(headers)
        for row in rows:
            # For v2 of duplicate partners: slightly inflate revenue to distinguish
            if ver == 2:
                row = list(row)
                row[4] = round(float(row[4]) * 1.01, 2)   # +1% revenue correction in v2
            writer.writerow(row)
        dbutils.fs.put(fpath, buf.getvalue(), overwrite=True)
        files_written.append(fname)
        print(f"  Written: {fname} ({len(rows)} rows)")

print(f"\nTotal files written: {len(files_written)}")
print("Missing partner (simulated): lidl")
print(f"Duplicate files (simulated): walgreens v1+v2, loblaw v1+v2")

# COMMAND ----------
# Verify landing zone
landing_files = dbutils.fs.ls(LANDING_VOLUME)
print(f"\nFiles in landing zone: {len(landing_files)}")
for f in sorted(landing_files, key=lambda x: x.name):
    print(f"  {f.name}  ({f.size:,} bytes)")
