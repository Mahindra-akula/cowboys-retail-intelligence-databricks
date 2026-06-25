# cowboys

Databricks data pipeline project running on Databricks Free Edition.

## Layout
- `src/notebooks/`       — pipeline notebooks
- `src/config/`          — configuration (`pipeline_config.py`)
- `src/dq/`              — data quality utilities
- `resources/jobs/`      — DAB job definitions
- `resources/pipelines/` — DAB pipeline definitions
- `tests/`               — tests
- `databricks.yml`       — bundle root

## Platform constraints (Free Edition)
- Unity Catalog only (no hive_metastore)
- Unity Catalog Volumes only (no `/tmp`, no `/FileStore`)
- Serverless compute only (no classic job clusters)


