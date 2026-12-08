# Lab 5 - Introduction to the Spark RDD API

## RDD creation and partitions

### What decides the number of partitions `textFile()` picks by default, for a file this size?
I get 2 partitions for `users.csv` and for `orders.csv`. `textFile()` splits the file according to the block size (128 MB by default), but it also uses a minimum number of partitions, `minPartitions = min(defaultParallelism, 2)`. Our files are smaller than 1 MB, so it's this minimum of 2 that applies.

### `repartition()` and `coalesce()` both change the partition count. Which one shuffles data, and which one doesn't?
`repartition()` always shuffles: the data is redistributed over all the new partitions (here from 2 to 8). `coalesce()` doesn't shuffle by default: it can only reduce the number of partitions by merging neighbouring partitions, so it's cheaper.

## Lazy evaluation and lineage

`toDebugString()` only shows the lineage (`HadoopRDD` -> `MapPartitionsRDD` -> `PythonRDD`, 2 partitions): nothing is read yet as long as no action is run. The `count()` gives 2829 orders.

### Call `orders_data.count()` a second time. Does the Spark UI show a new stage? Why?
Yes. Each `count()` creates a new job with its own stage, and in the Spark UI both stages read 417.9 KiB of input. Spark doesn't keep the results of the transformations: on each action, it replays the whole lineage from the file (read + filter).

### At which point in this notebook would `.cache()` change that answer?
If we put `.cache()` on `orders_data` before the first `count()`. The first `count()` computes the partitions and keeps them in memory, and the second one reads the cache directly instead of reading and filtering the CSV file again.

## The cost of no schema: the multiline address

`textFile()` reads 101 lines in `users.csv` while there are only 50 users: 1 header line + 2 lines per user, because each address contains a line break. After the filter on the UUID at the start of the line, we get 50 users.

### Why does `spark.read.csv(multiLine=True)` not have this problem, while `sc.textFile()` does?
The CSV reader understands the format: it knows that a quoted field can contain a line break, so it reads records and not lines. `textFile()` just cuts at each `\n`, without knowing anything about CSV or quotes.

### In general terms, what has to be true of a file format for a line-oriented reader like `textFile()` to be safe to use on it?
One record has to be exactly one line, with no line break inside the values. That's the case for JSON Lines, for example, or for a CSV without multiline fields.

## Manual parsing of orders

### What would happen to this cell if one line in `orders.csv` had an extra comma inside `product`?
`line.split(",")` would return 6 values instead of 5, and the line `order_id, user_id, date, quantity, product = ...` would raise `ValueError: too many values to unpack`. The error wouldn't show up when reading but at the first action that touches this line, and the whole job would crash.

### Where does the DataFrame API perform the equivalent check, and when?
In the CSV reader, when the data is read while an action runs. It handles quotes, so a comma inside a quoted value is not a problem, and it converts the columns according to the schema. Depending on the `mode` option, an invalid row becomes NULL (`PERMISSIVE`, the default), is dropped (`DROPMALFORMED`) or makes the job fail (`FAILFAST`). Also, column or type errors in the query are detected before execution, when Spark analyses the plan.

## Key-value RDDs: total quantity per user

`reduceByKey` and `groupByKey` give the same totals per user. In the Spark UI, the `reduceByKey` stage writes 2.5 KiB of shuffle, against 6.1 KiB for `groupByKey`, so about 2.4 times more.

### `reduceByKey` combines values on each partition before shuffling. What does `groupByKey` shuffle instead, and why is that more expensive?
`groupByKey` sends all the (user_id, quantity) pairs one by one through the shuffle, so the 2829 quantities, and only computes the sum at the end. `reduceByKey` already does a partial sum in each partition and only sends one total per user and per partition. Less data goes through the network and the disk, so it's faster and uses less memory.

### For which aggregations would `groupByKey` be unavoidable, `reduceByKey` not being able to express them?
When we need all the values of a key at the same time and can't combine them step by step: for example computing a median, sorting all the orders of a user, or keeping the full list of their orders.

## Manual deduplication

Before and after the deduplication, there are 2829 orders: the generator doesn't create duplicates.

### `partitionBy()` in the window function is described as a wide transformation, shuffling rows so every row of a given `order_id` lands on the same partition. What plays that role here?
The `reduceByKey` on the `order_id` key: it does a shuffle that sends all the orders with the same `order_id` to the same partition, then applies `most_recent` to keep only one.

### Which version states the intent more directly: the window function, or the `reduceByKey` with a custom combiner?
The window function. `row_number() over (partition by order_id order by ordered_at desc) = 1` clearly says "keep the most recent order for each order_id". With `reduceByKey`, we have to write a separate function and understand that it compares the elements two by two.

## Joining orders with users

The join gives 2829 orders enriched with the username of the user.

### `join()` is a wide transformation on both RDDs. What would need to be true of how `orders_kv` and `users_kv` are partitioned for Spark to skip the shuffle?
Both RDDs would need to be already partitioned the same way on the `user_id` key, with the same partitioner and the same number of partitions (for example with `partitionBy()` on both before the join). Rows with the same key would already be in the same partition, and Spark could join partition by partition.

### Replace `join()` with `leftOuterJoin()`. What changes in the result if a `user_id` in `orders` has no matching user?
With `join()`, the order disappears from the result. With `leftOuterJoin()`, it's kept and the username is `None`. Here, I counted the orders with `None` after the `leftOuterJoin()` and I get 0: every order has a user.

### `enriched` is not yet filtered or aggregated. What is the risk of calling `.collect()` on it directly, on a dataset much larger than this one?
`collect()` brings all the data back to the driver. On a big dataset, it doesn't fit in memory and the driver crashes (OutOfMemoryError). It's better to filter or aggregate first, use `take()`, or write the result to S3.

## Note
The Spark UI goes through the VS Code proxy on Onyxia: PySpark has to be started with `--conf spark.ui.proxyBase=/proxy/4040` and opened at `<service url>/proxy/4040/`, otherwise we get a "Not found" page.
