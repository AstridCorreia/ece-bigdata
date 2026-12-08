# Lab 6 - Bronze to silver with Spark DataFrames

The code I ran is in `labs/lab-6/spark_silver.py` (run in the PySpark shell with `exec(open(...).read())`, because pasting the cells one by one in the browser terminal cut the long lines).

## SparkSession with S3 access

### The credentials are temporary. What happens to a running Spark job if the service is restarted mid-lab, and why?
The job is lost: Spark runs in `local[*]` mode inside the service, so the driver and the executors are killed with it. After the restart, Onyxia gives new credentials, so we have to start the session again and recompute everything (DataFrames are only plans in memory). And even without a restart, the credentials are read only once when the session starts: if they expire during a long job, the S3 accesses start failing with 403 errors.

### Why does a plain `SimpleAWSCredentialsProvider` fail here, while it worked in setups without a session token?
It only uses the access key and the secret key. Onyxia's credentials are temporary STS credentials, which are only valid with the session token. Without the token, S3 refuses the request (403). `TemporaryAWSCredentialsProvider` sends all three.

## Silver layer

Results: 2829 orders, 2832 after adding 3 duplicates, and 2829 after the deduplication with `row_number()`. The Spark SQL version gives the same result as the DataFrame version.

### Explain the result of the query by state
The query counts the users per state and how many have no city. The users are spread randomly over a lot of states (3 at most per state). The only ones with missing cities are AE (3 out of 3) and AP (2 out of 2): these are military addresses like "DPO AP 09617", which have no city, so the regex finds nothing and `city` is NULL.

### Compare the DataFrame and SQL cells above. Which one would you choose for a one-off exploration, and which for a model reused by several colleagues? Why?
For a quick exploration, I would pick Spark SQL: it's faster to write and everyone can read SQL. For a reused model, I would pick the DataFrame API: we can split the code into Python functions, test it, reuse it, and errors show up earlier in the editor. Anyway both give the same Catalyst plan, so it's not a question of performance.

### `regexp_extract()` returned an empty string instead of `NULL` on no match. Where else in this notebook could that same behavior silently produce a wrong result if left unhandled?
On `state` and `zip_code`, which are also extracted with `regexp_extract()` and that we didn't convert to NULL. If an address didn't match the format, we would get a state "" instead of NULL: it would show up as a separate group in a `groupBy("state")`, and a "not null" test would pass even though the value is missing.

## Write the silver layer as Parquet

### List the objects written under `silver/users.parquet/`. How many part-files are there, and why?
Only one `part-00000-...snappy.parquet` per table, plus a `_SUCCESS` file. Spark writes one file per partition, and the data is small: the CSV is read as a single partition (with `multiLine=True` the file can't be split), and after the shuffle of the deduplication, Spark (AQE) merges the small partitions into one.

### `coalesce(1)` before `.write` would produce a single file. What do you lose by doing that on a larger dataset?
Parallelism: a single task has to write all the data, so it's slow and can run out of memory, while the other cores do nothing. Readers also have a harder time reading the file in parallel.

## Write the silver layer as Iceberg tables

The `lab.silver.orders` table has 1 snapshot and 1 data file (2829 rows, 84 KB). Reading the Iceberg tables back gives 50 users and 2829 orders.

### Compare `silver/orders.parquet/` and `warehouse/silver/orders/`. Which files hold the data, and which ones describe the table?
`silver/spark/orders.parquet/` only contains the data file and `_SUCCESS`. In `warehouse/silver/orders/`, the data is in `data/` (Parquet files), and `metadata/` describes the table: `v1.metadata.json` (schema, partitioning, list of snapshots), `snap-....avro` (the manifest list of the snapshot), `...-m0.avro` (the manifest that lists the data files with their stats) and `version-hint.text` (the number of the current version).

### A second job overwrites the Parquet directory while a query is reading it. What does the reader see? What changes with an Iceberg table?
With Parquet, writing in overwrite mode deletes the old files then writes the new ones: the reader can see a mix of both, a half-empty folder, or crash on a missing file. With Iceberg, the new files are written next to the old ones, then the commit switches the pointer to the new metadata version in one go. The reader keeps reading the snapshot it had at the start, which stays complete and consistent.

### With this catalog, the pointer to the current version of a table is a file in the bucket. What can go wrong if two jobs commit at the same time, and what would a catalog service add?
Both jobs can write a new metadata version at the same time and update `version-hint.text`: S3 has no atomic rename, so one of the two commits can overwrite the other and its data is lost. A catalog service (REST, Nessie, Hive Metastore, Glue...) switches the pointer atomically (compare-and-swap): the second commit is refused and has to retry. It also lets several engines share the same table.

## Compare with the dbt lab

Both silver layers contain the same data: 2829 orders for 8615 units, and 50 users, with dbt and with Spark. My dbt exports are called `silver/dbt/orders.parquet` and `silver/dbt/users.parquet` (names from the dbt lab), so I adapted the paths of the DuckDB queries.

### What differs between the two schemas? Spark has no `UUID` type: what did you do about it, and what is the consequence for the consumers of the silver layer?
With dbt, `order_id` and `user_id` are `uuid` and `ordered_at` is `timestamp with time zone`. With Spark, the ids are `varchar` (we cast them to string) and `ordered_at` is a `timestamp` without time zone. So consumers need to know that the id is a 36-character string: it takes more space (the orders file is 139 KB with Spark against 72 KB with dbt) and it has to be cast to join with data in UUID.

### Compare the output layout: one object per model with dbt, one directory of part-files with Spark. Which one is easier for a consumer to read? Which one scales?
One file per model is easier to read. The directory of part-files scales better: each task writes its own file in parallel, and readers can also read the files in parallel. Most tools can read a directory with `*.parquet`.

### The dbt lab validates the silver layer with the `unique`, `not_null`, `accepted_values` and `relationships` tests. What did this lab use instead, and what would you need to write to get the same guarantees?
Here, we only have `assert`s on the row count and the columns, and a `groupBy` to check there are no duplicates left. To get the same guarantees, we would have to write a check for each test ourselves: `groupBy().count() > 1` for unique, a filter on `isNull()` for not_null, `isin()` for accepted_values and a `left_anti` join to the users for relationships, and run them on every execution.

### `ref()` and `source()` give dbt the dependency graph of the models. What plays this role in the notebook?
The Python variables and the order the code runs in: `stg_users` is built from `users_typed`, which comes from `users_bronze`. But there is no explicit graph: it's up to us to run the cells in the right order, and nothing checks the dependencies.

### Compare the time to build the silver layer with `dbt build` and with the cells of this lab. Why are these numbers not directly comparable?
dbt only creates views and runs the tests, while Spark really computes the data and writes it as Parquet and Iceberg on S3. Also, Spark has to start a JVM and load the Iceberg package, and with so little data the time is mostly startup time, not computation.

### For each of these cases, would you choose dbt with DuckDB or Spark: a daily batch of 10 GB, a daily batch of 10 TB, a team of analysts who only know SQL?
10 GB: dbt with DuckDB, one machine is enough and it's simpler. 10 TB: Spark on a cluster, because it doesn't fit on one machine anymore. Analysts who only know SQL: dbt, with its models, tests and documentation in SQL (with DuckDB, or with the dbt-spark adapter if the data is big).

## Note
With 2 CPUs and 2 GB of memory, the PySpark shell crashed during the computation. I recreated the vscode-pyspark service with the resources asked in the lab (limits: 4000m CPU, 4000Mi memory) and everything worked.
