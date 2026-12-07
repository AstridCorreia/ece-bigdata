# Lab 11 - Bronze to silver with Hop

Hop Web 2.19.0 runs in Docker on my laptop (container `hop-web`), with the project `hop-project` and the environment `hop-project-development`. The two pipelines are in `lab_hop/hop-project/pipelines/` and read and write under `DATA_ROOT = ${PROJECT_HOME}/data`. The bronze CSVs were downloaded from `s3://<bucket>/bronze/`, and the Parquet output was uploaded to `silver/hop/` in the bucket to check it with DuckDB from the VSCode PySpark service.

## Users pipeline

`silver-users.hpl`: Text file input → String operations → Select values → Regex evaluation → Filter rows → Parquet file output (TRUE) / Text file output to `quarantine/users` (FALSE).

Run: 50 rows read, 50 written to `silver/hop/users`, 0 rows in the quarantine (so no quarantine file is created).

DuckDB check: 50 users, 44 with a city. The 6 others have a military address (`APO`, `FPO`, `DPO`) without a city. Same numbers as the Spark lab.

## Orders pipeline

`silver-orders.hpl` (provided), run with `DATA_ROOT` set to `${PROJECT_HOME}/data` in the run dialog.

Run: 2829 orders read, 50 users loaded in the lookup branch, 0 orders from an unknown user, 2829 orders written to `silver/hop/orders`.

DuckDB check: 2829 orders and 8615 units, the same as the Spark and dbt silver layers. My bronze dataset is not the one of the instructions, so I don't get 5000 orders.

## Questions

### Why does `Unique rows` need a `Sort rows` before it? What does Spark do instead?
`Unique rows` works in streaming: it only compares each row with the previous one, and removes it if the key is the same. So it only detects duplicates that are next to each other. The sort puts all the rows of the same `order_id` together, and sorting `ordered_at` descending makes the most recent row come first, so it's the one that is kept. The advantage is that it uses almost no memory, but the sort needs all the rows before sending the first one.

Spark doesn't sort the whole dataset. In the Spark lab I used a window `partitionBy("order_id").orderBy(desc("ordered_at"))` with `row_number() == 1`: Spark shuffles the rows by `order_id` so that each key ends up in a single partition, then only sorts inside each partition, in parallel on the executors. (Hop also has `Unique rows (HashSet)`, which doesn't need a sort, but it keeps the first row that arrives and not the most recent one.)

### Compare the users pipeline with the `stg_users` DataFrame of the Spark lab.
The rules are the same: trim of `username` and `name`, `sex` in upper case, `mail` trimmed, in lower case and renamed to `email`, `uuid` renamed to `user_id`, `birthdate` as a date, and `address` split into `street`, `city`, `state`, `zip_code`. Both give 50 users and 44 cities.

The differences:
- in Spark it's code, a single `select` with functions, executed lazily and distributed by Catalyst. In Hop each step is a transform in a visual pipeline, all transforms run at the same time and rows flow between them one by one
- schema: Spark infers it (`inferSchema` on a sample), while in Hop the fields are declared once with Get Fields and saved in the pipeline, so they don't change from one run to another
- address: in Spark I split on `\n` then used two `regexp_extract` on the second line, plus a `when` to turn the empty city into `NULL`. In Hop one regex with 4 capture groups does everything, and the optional city group directly gives `NULL` for military addresses
- the Hop pipeline adds a `Filter rows` (`user_id` not null and `email` contains `@`) with a quarantine file for the rejected rows. In the Spark lab nothing was filtered, we only checked with an `assert` that the silver count equals the bronze count

## Commit
The Hop project (`project-config.json`, `hop-project-env.json`, `metadata/` and the two pipelines) is committed in `lab_hop/hop-project/`. The `data/` folder (bronze CSVs and output Parquet files) is not committed.
