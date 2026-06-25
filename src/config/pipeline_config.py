# Databricks notebook source
# ============================================================
# Pipeline Configuration — CPG Sell-Out Medallion Architecture
# ============================================================

# ── CATALOG / SCHEMAS ───────────────────────────────────────
CATALOG = "cowboys"
SCHEMA_BRONZE  = "bronze"
SCHEMA_SILVER  = "silver"
SCHEMA_GOLD    = "gold"
SCHEMA_AUDIT   = "audit"
SCHEMA_NA      = "sellout_na"   # GDPR: NA-filtered views
SCHEMA_EU      = "sellout_eu"   # GDPR: EU-filtered views

# ── VOLUME PATHS (Unity Catalog Volumes only — no /tmp) ─────
LANDING_VOLUME    = f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/landing"
ARCHIVE_VOLUME    = f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/archive"
QUARANTINE_VOLUME = f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/quarantine"

# ── BRONZE TABLES ───────────────────────────────────────────
BRONZE_RAW      = f"{CATALOG}.{SCHEMA_BRONZE}.raw_sellout"
FILE_LOG        = f"{CATALOG}.{SCHEMA_AUDIT}.file_ingestion_log"

# ── SILVER TABLES ───────────────────────────────────────────
SILVER_NORMALIZED = f"{CATALOG}.{SCHEMA_SILVER}.sellout_normalized"
SILVER_DQ_RESULTS = f"{CATALOG}.{SCHEMA_SILVER}.dq_results"

# ── GOLD TABLES ─────────────────────────────────────────────
GOLD_PARTNER_WEEKLY  = f"{CATALOG}.{SCHEMA_GOLD}.partner_weekly_summary"
GOLD_CATEGORY_WEEKLY = f"{CATALOG}.{SCHEMA_GOLD}.category_weekly_summary"
GOLD_SKU_DETAIL      = f"{CATALOG}.{SCHEMA_GOLD}.sku_detail"

# ── AUDIT TABLES ────────────────────────────────────────────
AUDIT_SNAPSHOT = f"{CATALOG}.{SCHEMA_AUDIT}.weekly_snapshot_log"

# ── FX RATES (fixed — connect to live API in prod) ──────────
# demo only — use secrets in prod
FX_RATES = {
    "USD": 1.000000,
    "EUR": 1.080000,
    "CAD": 0.740000,
}

# ── PARTNER METADATA (18 partners) ─────────────────────────
# column_convention: index into COLUMN_MAP below
# granularity: "sku" or "category"
PARTNERS = {
    "walmart":      {"region": "NA",    "currency": "USD", "col_conv": 1, "granularity": "sku"},
    "kroger":       {"region": "NA",    "currency": "USD", "col_conv": 1, "granularity": "sku"},
    "costco_na":    {"region": "NA",    "currency": "USD", "col_conv": 2, "granularity": "sku"},
    "target":       {"region": "NA",    "currency": "USD", "col_conv": 1, "granularity": "sku"},
    "walgreens":    {"region": "NA",    "currency": "USD", "col_conv": 3, "granularity": "category"},
    "cvs":          {"region": "NA",    "currency": "USD", "col_conv": 2, "granularity": "category"},
    "7eleven_na":   {"region": "NA",    "currency": "USD", "col_conv": 1, "granularity": "sku"},
    "loblaw":       {"region": "NA",    "currency": "CAD", "col_conv": 2, "granularity": "sku"},
    "circle_k_na":  {"region": "NA",    "currency": "USD", "col_conv": 3, "granularity": "sku"},
    "tesco":        {"region": "EU",    "currency": "EUR", "col_conv": 2, "granularity": "sku"},
    "carrefour":    {"region": "EU",    "currency": "EUR", "col_conv": 3, "granularity": "sku"},
    "aldi_eu":      {"region": "EU",    "currency": "EUR", "col_conv": 1, "granularity": "category"},
    "lidl":         {"region": "EU",    "currency": "EUR", "col_conv": 2, "granularity": "sku"},
    "rewe":         {"region": "EU",    "currency": "EUR", "col_conv": 3, "granularity": "sku"},
    "ahold":        {"region": "EU",    "currency": "EUR", "col_conv": 1, "granularity": "sku"},
    "metro_cross":  {"region": "CROSS", "currency": "EUR", "col_conv": 2, "granularity": "sku"},
    "circle_k_cross":{"region":"CROSS", "currency": "USD", "col_conv": 3, "granularity": "sku"},
    "costco_cross": {"region": "CROSS", "currency": "USD", "col_conv": 1, "granularity": "sku"},
}

# ── COLUMN MAP: convention index → {canonical_col: source_col} ─
# Canonical columns: store_id, revenue_local, week_ending, sku_id, category, units
COLUMN_MAP = {
    1: {
        "store_id":      "store_id",
        "revenue_local": "revenue",
        "week_ending":   "week_end",
        "sku_id":        "sku",
        "category":      "category",
        "units":         "units",
    },
    2: {
        "store_id":      "outlet_code",
        "revenue_local": "sales",
        "week_ending":   "period_end",
        "sku_id":        "sku_code",
        "category":      "category",
        "units":         "units_sold",
    },
    3: {
        "store_id":      "location",
        "revenue_local": "net_sales",
        "week_ending":   "report_date",
        "sku_id":        "item_sku",
        "category":      "product_category",
        "units":         "qty",
    },
}

# ── FILE NAMING CONVENTION ─────────────────────────────────
# Expected: {partner_name}_week{WW}_{YYYY}_v{version}.csv
FILE_PATTERN = r"^(?P<partner>[a-z0-9_]+)_week(?P<week>\d+)_(?P<year>\d{4})_v(?P<version>\d+)\.csv$"

# ── RETENTION ──────────────────────────────────────────────
RETENTION_DAYS = 2555   # 7 years

# ── DQ SEVERITY THRESHOLDS ────────────────────────────────
DQ_HIGH_QUARANTINE_PCT = 20.0  # Quarantine partner/week if HIGH check fails > 20% rows

# ── PARTNERS THAT HISTORICALLY SEND DUPLICATE FILES ────────
DUPLICATE_PARTNERS = {"walgreens", "loblaw"}
