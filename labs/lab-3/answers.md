# Lab 3 - DuckDB and Parquet

## 1. SQL queries

### 1.1 Averages

The average number of orders per user is **56.58**. The average quantity per order is about **3.045 products**.

### 1.2 First and last order

For each user, we get the date of their first order and of their last order. Then we compute the number of days between the two dates.

From the results, the difference is never more than 5 days.

### 1.3 Quantities by hour

The hour with the highest ordered quantity is **6 am**, with 385 units for 118 orders. The second one is 3 pm, with 382 units.

### 1.4 Sales evolution with LAG

The `LAG` function compares the quantities sold with the ones of the previous month.

| Product | January | February | March | April |
|---|---:|---:|---:|---:|
| bread | 315 | 362 (+14.92 %) | 411 (+13.54 %) | 332 (-19.22 %) |
| brioche | 431 | 350 (-18.79 %) | 333 (-4.86 %) | 310 (-6.91 %) |
| cookie | 376 | 371 (-1.33 %) | 340 (-8.36 %) | 278 (-18.24 %) |
| croissant | 360 | 392 (+8.89 %) | 385 (-1.79 %) | 386 (+0.26 %) |
| donut | 438 | 314 (-28.31 %) | 321 (+2.23 %) | 317 (-1.25 %) |
| drink | 377 | 365 (-3.18 %) | 402 (+10.14 %) | 349 (-13.18 %) |

Bread sales go up until March, then go down in April. Cookie sales go down every month after January. Croissants stay quite stable.

### 1.5 Users who ordered every product

**45 users out of 50** ordered the six products, so 90 % of the users.

## 2. Parquet export and partitioning

I exported the orders as Parquet on S3, with one folder per product.

When we look for one product, DuckDB can read only the matching file instead of the six files. The test with `EXPLAIN ANALYZE` confirmed that only 1 file out of 6 was read.

Partitioning by UUID would be a bad idea, because almost every order has a different UUID. It would create way too many small files.

For orders that keep growing every day, I would rather choose the date, for example one partition per month. It makes it easier to find the orders of a given period.

## 3. CSV and Parquet at scale

### 3.1 Number of orders

The file generated with 5,000 users contains **252,416 orders**. The lab gives an example with 999,490 orders, but the results below are the ones of the file I got.

### 3.2 File size

| Format | Size |
|---|---:|
| CSV | 29,574,123 bytes (about 29.6 MB) |
| Parquet | 11,532,863 bytes (about 11.5 MB) |

The Parquet file is about **61 % smaller** than the CSV, so it takes less space on S3.

### 3.3 Read time

| Query | Data read | Time |
|---|---:|---:|
| CSV aggregation | 28.2 MiB | 1.18 s |
| Parquet aggregation | 203.5 KiB | 0.345 s |
| Date filter on Parquet | 16.0 KiB | 0.299 s |

In my tests, the aggregation on Parquet is about **3.4 times faster** than on CSV.

With the CSV, DuckDB has to download and parse the text of the whole file. With Parquet, it can read only the useful columns and the data is compressed. This reduces the network transfer and the processing time. But measuring only the total time doesn't let us separate these two effects precisely.

### 3.4 Metadata and date filter

The Parquet file contains three row groups. The dates go from about 2020 to 2048.

The filter `date >= '2100-01-01'` returns **0 rows**, because all the dates in the file are before 2100. DuckDB can use the min and max dates stored in the metadata to skip the row groups that don't match the filter.

If the orders were shuffled randomly, the dates would be spread over more row groups. DuckDB would then have a harder time skipping groups and the filter could be less efficient.

## 4. Questions on data and security

### 4.1 S3 secret

The secret file contains information that gives access to S3. If someone can read this file, they can try to use it to access the data.

On Onyxia, the risk is limited by the isolation of the environments and by the temporary credentials. But another process running as the same user can also access the file.

For a Kubernetes Job, I would only give the S3 rights needed for the task. I would use an identity mechanism or a Kubernetes secret with limited access, without putting the credentials in the code or in Git.

### 4.2 Approximation and column types

`approx_unique` gives an estimate of the number of distinct values, so the result is not always exact: for example it shows 40 users instead of 50, and 3167 UUIDs instead of 2829.

DuckDB detects the column types by reading a sample of the CSV. If the first rows don't represent the rest of the file well, some values can be misread or cause errors. In that case we can define the column types manually.

### 4.3 Parquet compression

UUIDs are almost all different and hard to compress. On the other hand, a column with few distinct values, like the product, compresses better.

Some columns can be a bit bigger after compression, because the format also has to store extra information. On small columns, this cost can be higher than what the compression saves.

## 5. Python

I wrote a Python script that produces a monthly report and can filter the results by product.

It works with the partitioned Parquet data and returns a DataFrame. The lab asks instead to read `bronze/orders.csv` and print the month, the number of orders and the total quantity, so my script is a slightly different version from the one asked.

## Conclusion

In this lab I ran SQL queries with DuckDB, stored the data as Parquet on S3 and compared the performance with CSV.

In my tests, Parquet takes about 61 % less space and the aggregation is about 3.4 times faster. Partitioning also avoids reading files that are not needed.
