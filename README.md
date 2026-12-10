# Real-World Streaming: Checkpoints, Late Data & Idempotent Writes

A hands-on Databricks notebook that walks through the parts of Structured Streaming that matter in production: incremental ingestion, data quality, late data and safe writes. It is designed as a **25-minute live demo**, runs entirely on **serverless compute** and generates its own synthetic data.

## What it demonstrates

| Topic | What you see |
|---|---|
| **Auto Loader & checkpoints** | Each file is processed exactly once. Re-running the pipeline picks up only new files. |
| **Medallion architecture** | `landing files → bronze → silver → gold` with Delta tables and a reporting view |
| **Data quality** | Invalid records go to a quarantine table with a rejection reason, instead of being silently dropped |
| **Watermarks & late data** | When a time window becomes final, and which late events are accepted or dropped |
| **`foreachBatch` + `MERGE`** | A "current state" table updated in place, made idempotent so a replayed batch changes nothing |

## Prerequisites

- A Databricks workspace with **Unity Catalog**
- **Serverless** notebook compute
- A catalog with **default storage** (Catalog → Create catalog → *Use default storage*), or any catalog/schema with a working managed storage location
- Permission to create schemas, volumes and tables in that catalog

No clusters, external storage accounts or message brokers are needed.

## Quick start

1. In Databricks: **Workspace → Import** and select the notebook `.py` file from this repo.
2. Attach it to **serverless** compute.
3. In the first code cell, set `CATALOG` (and optionally `SCHEMA`) to your catalog.
4. Run `reset_demo()` once, to start from a clean state.
5. Run the cells **in order**. Sections 5 and 8 have cells meant to be run 2–3 times to show incremental processing.

## Notebook structure

| Time | Section |
|---|---|
| 0–2' | Intro & architecture |
| 2–9' | 1–6: data generator, bronze (Auto Loader), silver, gold, incremental runs, checkpoint internals |
| 9–10' | Quarantine |
| 10–17' | 7: Watermarks & late data (3 steps with fixed timestamps) |
| 17–22' | 8: `foreachBatch` + `MERGE`, replay simulation |
| 22–25' | Wrap-up: from demo to production |

## Objects created

All objects live in `<CATALOG>.demo`:

- Volumes: `landing`, `late_landing`, `checkpoints`
- Tables: `bronze_events`, `silver_events`, `quarantine_events`, `windowed_events`, `device_state`
- View: `gold_device_stats`

## Notes & troubleshooting

- **Why `availableNow`?** Serverless supports only the `availableNow` trigger: the stream processes all new data and stops. In production, the same code would run on a schedule, with a file-arrival trigger, or continuously on classic compute.
- **`STATE_STORE_CHECKPOINT_LOCATION_NOT_EMPTY`:** a stateful query found leftover state, usually after a failed run or a change in query logic. Run `reset_demo()`, or delete that stream's checkpoint **and** its target table.
- **A watermark window is missing after a step:** run `run_windows(); show_windows()` once more. Windows are finalized in the micro-batch after the watermark moves.
- **`commit_time` is `null` in `cloud_files_state`:** files from the most recent run may not have a commit time recorded yet. Check that their rows are in `bronze_events`.
- **Managed storage errors when creating a volume:** the catalog's or metastore's storage location is not reachable. Use a catalog with default storage.

## Cleanup

Uncomment and run the last cell of the notebook:

```python
spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCHEMA} CASCADE")
```

## Author

Sofia Prosiliakou, Satori Analytics
