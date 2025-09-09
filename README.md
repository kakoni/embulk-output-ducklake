# embulk-output-ducklake (prototype)

Minimal Embulk output plugin that appends data to Ducklake via DuckDB.

Status: prototype — append-only. Upsert/merge and partitions in next iteration.

## How it works
- Opens an in-memory DuckDB connection and ATTACHes Ducklake catalog.
- Ensures target schema/table exists (creates if missing, adds missing columns).
- Buffers Embulk pages and writes Parquet files using parquet-avro.
- Loads batch with `INSERT INTO catalog.schema.table SELECT ... FROM '<file.parquet>'`.

## Config (prototype)
- `catalog_url` (string, required)
- `catalog_type` (string, default: `postgres`) — one of `postgres|sqlite|mysql|duckdb`
- `meta_schema` (string, optional)
- `data_path` (string, required) — storage path (GCS/S3/local)
- `storage_type` (string, default: `local`) — `GCS|S3|local`
- `target_schema` (string, optional) — target schema in Ducklake. Defaults by catalog_type: postgres→public, sqlite/duckdb→main.
- `target_table` (string, required) — target table in Ducklake
- `public_key`, `secret_key` (strings, optional) — for GCS/S3
- `region` (string, required for S3 when keys provided)
- `temp_file_dir` (string, default: `temp_files/`)
- `max_batch_size` (int, default: 10000)
- `ducklake_max_retry_count` (int, default: 100)

### Example: sqlite catalog

```yaml
out: {
  type: ducklake,
  catalog_type: sqlite,
  catalog_url: file:/path/to/ducklake_catalog.sqlite,
  data_path: file:/path/to/data/root,
  storage_type: local,
  # target_schema: main,  # optional for sqlite/duckdb (defaults to main)
  target_table: embulk_output,
  temp_file_dir: ./temp_files,
  max_batch_size: 10000
}
```

## Notes
- Ducklake extension install may require network; ensure extension is available or pre-installed.
- This module is scaffolded for local development and not yet published.
