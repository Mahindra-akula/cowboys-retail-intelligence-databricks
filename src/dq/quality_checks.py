# ============================================================
# DQ Utilities — CPG Sell-Out Pipeline
# Imported via: %run ../dq/quality_checks
# ============================================================
# Principles:
#   1. Validate BEFORE transforming.
#   2. Write results to a separate Delta table.
#   3. Quarantine HIGH severity rows; do not silently drop.
#   4. Surface quality state in the final output.

# DQ check registry: (check_name, severity, fail_filter_sql_expr)
# fail_filter_sql_expr — SQL predicate selecting rows that FAIL the check.
DQ_CHECKS = [
    ("null_store_id",       "HIGH",   "raw_store_id IS NULL OR trim(raw_store_id) = ''"),
    ("null_revenue",        "HIGH",   "raw_revenue IS NULL OR trim(raw_revenue) = ''"),
    ("non_numeric_revenue", "HIGH",   "raw_revenue IS NOT NULL AND TRY_CAST(raw_revenue AS DOUBLE) IS NULL"),
    ("negative_revenue",    "MEDIUM", "TRY_CAST(raw_revenue AS DOUBLE) IS NOT NULL AND TRY_CAST(raw_revenue AS DOUBLE) < 0"),
    ("null_units",          "MEDIUM", "raw_units IS NULL OR trim(raw_units) = ''"),
    ("invalid_date",        "HIGH",   "raw_week_date IS NOT NULL AND TRY_CAST(raw_week_date AS DATE) IS NULL"),
    ("null_category",       "LOW",    "raw_category IS NULL OR trim(raw_category) = ''"),
]

# Quarantine entire partner/week batch when a HIGH check exceeds this failure %
DQ_HIGH_QUARANTINE_PCT = 20.0

# Severity rank for alerting priority
SEVERITY_RANK = {"HIGH": 3, "MEDIUM": 2, "LOW": 1}
