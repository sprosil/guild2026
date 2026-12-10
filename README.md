# Real-World Streaming: Checkpoints, Late Data & Idempotent Writes

A hands-on Databricks notebook that walks through the parts of Structured Streaming that matter in production: incremental ingestion, data quality, late data and safe writes. It is designed as a live demo, runs entirely on **serverless compute** and generates its own synthetic data.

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

## Objects created

All objects live in `<CATALOG>.demo`:

- Volumes: `landing`, `late_landing`, `checkpoints`
- Tables: `bronze_events`, `silver_events`, `quarantine_events`, `windowed_events`, `device_state`
- View: `gold_device_stats`

## Notes & troubleshooting

- **Why `availableNow`?** Serverless supports only the `availableNow` trigger: the stream processes all new data and stops. In production, the same code would run on a schedule, with a file-arrival trigger, or continuously on classic compute.
- **`commit_time` is `null` in `cloud_files_state`:** files from the most recent run may not have a commit time recorded yet. Check that their rows are in `bronze_events`.
- **Managed storage errors when creating a volume:** the catalog's or metastore's storage location is not reachable. Use a catalog with default storage.

## Cleanup

Uncomment and run the last cell of the notebook:

```python
spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCHEMA} CASCADE")
```

## Author
Sofia Prosiliakou

Sofia Prosiliakou, Satori Analytics
