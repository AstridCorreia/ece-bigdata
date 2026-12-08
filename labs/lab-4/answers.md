# Lab 4 - Bronze to silver with dbt and DuckDB

## Bronze layer

### The bronze CSV files are left untouched. What is the benefit when a bug is found in a transformation, six months later?
We still have the original raw data. We just fix the model and run dbt again to rebuild the silver layer, without having to get the data from the source a second time.

### The source reads the whole file on every query. Which other format and layout would you choose if the orders were ingested every hour for years?
Parquet partitioned by date (for example one folder per day or per month). We only read the useful columns, the files are compressed, and with a filter on the date we only read the matching partitions. We could also use an incremental dbt model to only process the new data.

## Build

### The silver models are views. What happens when a view is queried, and when is it preferable to a table?
A view doesn't store the data, only the query. Every time it's queried, DuckDB reads the CSVs on S3 again and redoes the whole transformation. It's fine when the data is small, changes often or is rarely queried, because we always get the latest version and nothing is stored twice. A table is better when it's queried often or when the transformation is heavy.

### `UUID` values are stored in 16 bytes. How many bytes does the `VARCHAR` representation use?
36 bytes: 32 hexadecimal characters and 4 dashes, 1 byte per character. That's more than twice the `UUID` type.

## Data tests

### Results
The 14 generic tests and the `assert_orders_have_users` test pass: every order points to an existing user, so there was no failure to analyse with `--store-failures`.
The `assert_orders_after_user_birth` test fails with 288 rows: the orders are from 2020, but Faker generates the birthdates relative to today's date, so some users are "born" after their first order. With `severity='warn'`, the test becomes a warning: PASS=14, WARN=1, ERROR=0.

### Which strategy would you choose for a dashboard displaying the age of the customers? For a dashboard displaying the sales per region?
For the age, I would replace the invalid birthdates with NULL (or exclude these customers), otherwise we show wrong ages, even negative ones. For the sales per region, the birthdate is not used, so we keep all the orders and leave the test as a warning to keep an eye on the problem.

### The addresses associate states with random zip codes, `KY 01352` for example. Which test would detect it, and which reference data would it require?
A singular test that checks that the zip code matches the state. It needs a reference table that gives, for each state, the valid zip code ranges or prefixes (for example the first 3 digits, published by the USPS). The test returns the users whose zip code prefix is not in the range of their state.

### Note
The `silver.yml` of the instructions refers to `ref('states')`, which didn't exist in the project. I first tried to create it as a seed, but loading the seed crashed with dbt-duckdb. So I created it as a SQL model in `models/reference/states.sql`, with the list of the state codes, DC, the territories and the military regions (AA, AE, AP).

## Silver layer export to Parquet

`stg_users` and `stg_orders` were exported to S3 in `silver/dbt/users.parquet` (7 KB) and `silver/dbt/orders.parquet` (72 KB). We can query them directly with `read_parquet`, for example 30 women and 20 men in `users.parquet`.

### Exercise: compare `orders.parquet` with `main_silver.stg_orders`
Both have 2829 rows, and an `EXCEPT` in both directions returns 0 rows: the Parquet file contains exactly the same data as the view.
The difference is that the view redoes the transformation from the bronze CSV on every query (logical materialization), while the Parquet stores the result once and for all (physical materialization). If the bronze CSV changes, the view sees it right away, but the Parquet stays on the old version until we export it again.

## Exercises

### 1. `username_normalized` column
I added `lower(trim(username)) as username_normalized` in `stg_users`. The column is documented in `silver.yml` with two tests, `not_null` and `unique`: every user must have a normalized username, and two users must not have the same one once the capital letters and spaces are removed. Both tests pass.

### 2. Order validation
Two of the three checks already existed with generic tests: `accepted_values` on `product` checks that the product is in the expected list, and `relationships` on `user_id` checks that each user exists in `stg_users` (plus the singular test `assert_orders_have_users`).
To check that `quantity` is positive, there is no built-in generic test in dbt, so I wrote a singular test `assert_orders_quantity_positive` that returns the orders with `quantity <= 0`. It passes.

### 3. Invalid birthdates
In `stg_users`, I added a `first_orders` CTE that computes the date of the first order of each user from `ref('stg_orders')`. If the birthdate is after this first order, `birthdate` is replaced with NULL and `birthdate_is_valid` is false, otherwise we keep the date and the column is true. The new column has `not_null` and `accepted_values` (true/false) tests.
Result: 5 users out of 50 have an invalid birthdate. Since their dates are now NULL, `assert_orders_after_user_birth` doesn't find any order before the birth anymore: so I removed the `severity='warn'` and the test passes again as a real blocking test.
