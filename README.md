# ECE Big Data 2026 - labs

My labs for the Big Data Framework course (ECE, fall 2026). The project started as a small dataset generator (users and orders) written in Python with [uv](https://docs.astral.sh/uv/). The datasets are then used as the bronze layer in all the following labs (S3, DuckDB, dbt, Spark, Iceberg, Polaris, Trino and Hop).

## Usage

```bash
uv sync
uv run dataset-users -h
#> usage: dataset-users [-h] [-c COUNT] [-o {csv,json,jsonline}]
uv run dataset-orders -h
#> usage: dataset-orders [-h] [-C COUNT_MIN] [-c COUNT_MAX] [-d DATE_FROM] [-o {csv,json,jsonline}] [-u COUNT_USERS]
uv run orders-report -h
```

`orders-report` reads `bronze/orders.csv` in the S3 bucket, so the `LAB_BUCKET_NAME` variable must be set.

## Project layout

| Path | Content |
| --- | --- |
| `src/ece_bigdata/` | dataset generator (`dataset-users`, `dataset-orders`) and the DuckDB orders report (`orders-report`) |
| `lab_medallion/` | dbt project: bronze sources, silver models and data tests |
| `warehouse/silver/` | metadata of the silver Iceberg tables (Spark and Polaris labs) |
| `lab_trino/gold/` | metadata of the gold Iceberg tables built with Trino |
| `lab_hop/hop-project/` | Hop project with the `silver-users` and `silver-orders` pipelines |
| `labs/lab-N/` | answers to the questions of each lab, and the scripts I ran |

## Labs

| Folder | Course module | Lab |
| --- | --- | --- |
| `src/` (no answers file) | 3. Object storage | Python project with uv |
| `labs/lab-2` | 3. Object storage | S3 |
| `labs/lab-3` | 4. SQL analytics | DuckDB and Parquet |
| `labs/lab-4` | 5. ETL/ELT and medallion | Bronze to silver with dbt |
| `labs/lab-5` | 6. Spark introduction | RDD API |
| `labs/lab-6` | 7. Spark SQL and DataFrames | Bronze to silver with PySpark |
| `labs/lab-7` | 8. Iceberg | Iceberg tables with Spark |
| `labs/lab-8` | 9. Polaris | Govern Iceberg tables with Polaris |
| `labs/lab-9` | 10. Trino | Silver layer and gold tables |
| `labs/lab-10` | 10. Trino | Gold layer as a star schema |
| `labs/lab-11` | 11. Apache Hop | Bronze to silver with Hop |

The generated data (CSV, Parquet, DuckDB files) is not committed: it is stored in the S3 bucket of the Onyxia service.
