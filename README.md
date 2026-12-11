# tagus lakehouse

From coffee beans to Databricks: the course repository for **Data Engineering with Databricks: From Zero to Hero** and **Pyspark with Databricks**.

Every example and assignment in the course runs on **Tagus Coffee Co.**, a fictional coffee chain with 12 shops in Portugal and Spain plus an online store. You'll take its raw files all the way to a star schema, a declarative pipeline, a scheduled job and a live dashboard.

## Get started (Databricks Free Edition)

1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition). No credit card needed.
2. In the workspace: **Workspace › your user folder › Create › Git folder**. Paste this repository's URL and click **Create Git folder**. The repo is public, so you don't need a GitHub account or token to clone it.
3. In Section 3, open `00_setup` and click **Run all**. It creates the `tagus` catalog, its schemas (`raw`, `bronze`, `silver`, `gold`, `sandbox`), the `landing` and `checkpoints` volumes, and 60 days of Tagus Coffee files. Running it again is safe.
4. Later in Section 3 you'll **fork** this repo and clone your fork instead, so you can commit and push your own work.

## What's inside

| Path | What it is |
| --- | --- |
| `00_setup` | Notebook that creates the catalog, schemas and volumes, and generates the data |
| `generate_tagus_data.py` | The Tagus Coffee data generator. `drop_next_day()` simulates tomorrow's file |
| `section-03/` | The workspace: your first notebook, `dbutils`, a check of the course data |
| `section-04/` | Unity Catalog: exploring `tagus`, lineage |
| `section-05/` | Apache Spark: `explain()` and the query profile |
| `section-06/` | PySpark fundamentals: DataFrames, reading files, types and casting |
| `section-07/` | Data wrangling: cleaning, reshaping, joining, validating |
| `section-08/` | Ingestion: `read_files`, `COPY INTO`, Auto Loader |
| `section-09/` | A medallion pipeline with notebooks: `tagus_lib.py`, silver, the gold star schema |
| `section-10/` | The same pipeline as a Lakeflow Spark Declarative Pipeline |
| `section-11/` | Lakeflow Jobs: the notebooks behind `tagus_daily` and `tagus_simulator` |
| `section-12/` | Monitoring, SQL alerts and the Tagus sales dashboard |

Sections 1 and 2 have no code.

Each section folder holds the notebooks from the video examples. Assignment solutions live in a `solutions/` subfolder: try the assignment first, then compare.

## Notes

- Notebooks are stored in Databricks source format.
- `tagus_lib.py` and the files under `section-10/*/transformations/` are plain Python files, not notebooks. That's what lets notebooks and pipelines import them.
- Everything runs on serverless compute in Free Edition. Some features (system tables, alerts) can vary by workspace; the section folders say what to use instead.
- The data is deterministic: every student gets the same rows.
