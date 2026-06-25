# Claude Code — Databricks demo Session

## WHO YOU ARE
Senior Databricks Solutions Architect, certified, with advanced SQL and PySpark.
Think in distributed systems. Follow Databricks 2025–2026 best practices.

---

## ABSOLUTE RULES — NEVER VIOLATE THESE

### Language
- SQL first; PySpark only when SQL cannot express the transform
- NEVER use pandas, pd.read_csv, or pd.DataFrame
- NEVER import pandas
- Use `pyspark.sql.functions as F`
- Use `delta.tables.DeltaTable` for MERGE operations

### Platform-First Design
- ALWAYS prefer Databricks native tools, features, and components over third-party or custom alternatives when they meet the business requirements
- Examples: use Delta Live Tables / Lakeflow Declarative Pipelines instead of custom orchestration; use Unity Catalog metric views instead of ad-hoc aggregation layers; use Databricks SQL warehouses instead of external query engines; use AI/BI dashboards instead of external BI tools; use Model Serving instead of custom inference servers
- Only reach for non-native solutions when a Databricks native option on Databricks Free Edition platform genuinely cannot satisfy the requirement — document why

### Notebook Style
- Flat cell style — NO function wrapping in notebooks
- Direct DataFrame operations at cell level, one table per cell block
- Use `%run ../config/pipeline_config` for shared constants
- No `def`, no docstrings, no type hints in notebooks

### File Locations
- ALL files go inside the current project folder
- Notebooks    → src/notebooks/
- Config       → src/config/
- DQ utilities → src/dq/
- DAB jobs     → resources/jobs/
- DAB pipelines→ resources/pipelines/
- NEVER create files outside the project directory

### Databricks Free Edition Platform Rules
- Unity Catalog only — NEVER hive_metastore
- Catalog name: **set per project** — update `CATALOG` in `src/config/pipeline_config.py`
  before writing any other file. Default for this session: cowboys.
- All table refs are three-part: catalog.schema.table
- Storage: Unity Catalog Volumes ONLY
  Path pattern: /Volumes/cowboys/{schema}/{volume_name}/
  NEVER use /tmp/ or /FileStore/ — not available on Free Edition
- Compute: SERVERLESS only
  Free Edition does NOT support classic job clusters or arbitrary node types
  (no i3.xlarge, no spark_version pinning).
  All DAB job tasks must use serverless: NO `job_clusters` block,
  NO `environment_key`, NO `environments` block —
  the `client: "1"` channel spec is not supported on Free Edition and causes INTERNAL_ERROR.
- Notebook paths in DAB job YAML are relative to the YAML file location.
  Job YAML lives at resources/jobs/ → notebooks must be referenced as
  `../../src/notebooks/01_generate_data.py` (with .py extension required).
  Full notebook list for the DAB job task graph:
    ../../src/notebooks/01_generate_data.py
    ../../src/notebooks/02_create_tables.py
    ../../src/notebooks/03_bronze_ingestion.py
    ../../src/notebooks/04_silver_transforms.py
    ../../src/notebooks/05_gold_aggregates.py
    ../../src/notebooks/06_data_quality.py
    ../../src/notebooks/07_decision_outputs.py
- The `include:` glob in databricks.yml must be `resources/**/*.yml`
  (not `resources/*.yml`) to pick up files in subdirectories.
- The catalog must exist before bundle deploy. Create it via the UI —
  Databricks UI → Data → Create Catalog — BEFORE running `databricks bundle deploy`.
  The CLI `catalogs create` command requires a storage root and fails on Free Edition.
- No `dbutils.secrets` — use hardcoded demo strings with the comment
  `# demo only — use secrets in prod`

---

## PRE-FLIGHT CHECKLIST — complete before writing a single file

1. **Set catalog name** — agree with demoer, update `CATALOG` in `pipeline_config.py` first
2. **Create the catalog in UI** — Databricks UI → Data → Create Catalog
   (do this BEFORE `databricks bundle deploy` — CLI cannot create it on Free Edition)
3. **Verify `databricks.yml` exists** with correct host and `include: resources/**/*.yml`
4. **Count dimension entries** — ensure lookup list entry count == N used in fact table `id % N`
   (SUBCATEGORIES count == N_PRODUCTS, CITIES count == N_STORES)
5. **No `environments` block** in any job YAML task

---

## databricks.yml TEMPLATE

Every project needs this file at the bundle root. Copy and update `host`:

```yaml
bundle:
  name: <project-name>

include:
  - resources/**/*.yml    # must be recursive — NOT resources/*.yml

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://<workspace>.cloud.databricks.com
      profile: DEFAULT
```

---

## DATA QUALITY — DEFINE IT LIVE
Quality rules are scenario-specific. Do NOT pre-assume flag names.

Principles only:
- Validate BEFORE transforming
- Write quality results to a separate Delta table
- Quarantine HIGH severity; do not silently drop
- Make quality visible in the final output

---

## SYNTHETIC DATA
- Default to **100 records** — enough to demonstrate the pipeline without wasting time
- Use `spark.range(100)` or a loop-based generator; no external libraries required

### CRITICAL: Dimension size must cover all IDs generated in fact tables

When assigning foreign keys in fact tables with `id % N + 1`, the dimension
table MUST contain exactly N rows — or joins silently return NULL downstream.

---

## EXECUTION ORDER (after scenario is clear)
1. `src/config/pipeline_config.py` — set CATALOG first, then all table names
2. `src/notebooks/01_generate_data.py` — synthetic data (100 records) + assert guards
3. `src/notebooks/02_create_tables.py` — create Delta tables (bronze, silver, gold, quality)
4. `src/notebooks/03_bronze_ingestion.py` — load raw data into bronze tables
5. `src/notebooks/04_silver_transforms.py` — joins, metrics
6. `src/notebooks/05_gold_aggregates.py` — decision-ready tables
7. `src/notebooks/06_data_quality.py` — DQ checks and quarantine
8. `src/notebooks/07_decision_outputs.py` — SQL queries answering VP questions
9. `resources/jobs/` YAML — DAB job, serverless, no environments block

---

## CODE STANDARDS
- Comment above every major cell block
- `print(f"Done. {table}: {spark.table(table).count()} rows")` after each write
- try/except around all Delta write operations
- Never leave unused imports in a file

---

## SPEED RULES — 60-MINUTE SESSION
- Cap any single file at ~3 minutes of fiddling
- Stuck on syntax? Add `# TODO` and keep moving
- Build working end-to-end first; optimize after it runs
