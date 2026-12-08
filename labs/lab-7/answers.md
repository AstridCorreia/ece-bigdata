# Lab 7 - Exploring Iceberg tables with Spark

The code I ran is in `labs/lab-7/iceberg.py` (run in the PySpark shell with `exec(open(...).read())`). The `lab.silver.orders` table is the one created at the end of the Spark silver lab: its first snapshot has the `overwrite` operation because it was created with `createOrReplace()`.

## Inspect the files

### Which files contain the actual rows?
The Parquet files in the `warehouse/silver/orders/data/` folder. At the start there is only one (2829 rows, 84 KB), then each write adds a new one.

### Which files describe the table?
The ones in the `metadata/` folder: the `vN.metadata.json` files (schema, partitioning, list of snapshots and current snapshot), the `snap-....avro` files (the manifest list of each snapshot), the `...-m0.avro` files (the manifests, which list the data files with their statistics) and `version-hint.text` (the number of the current version).

### Why does an Iceberg table need more than the Parquet files?
The Parquet files alone don't say which files are part of the table at a given time, or what the table schema or its history is. The metadata tells exactly which files to read for a version, allows atomic commits, keeps snapshots (time travel) and lets the schema evolve. It also avoids listing the whole folder on S3, and the statistics let us skip files.

## Explore Iceberg metadata

### How many snapshots does the table currently have?
Only one, created by the `createOrReplace()` of the previous lab.

### How many data files belong to the current table?
One Parquet file, with 2829 rows and 84,055 bytes.

### What information does the `snapshots` table contain that the Parquet files do not?
The snapshot id, the id of its parent, the commit date, the type of operation (overwrite, append...), the path of the manifest list and a summary: number of added rows and files, total rows and files of the table, application and engine that wrote it (Spark 4.1.1, Iceberg 1.11.0). A Parquet file only contains its own data and schema, nothing about the history of the table.

## Create a second snapshot

After adding 3 orders with `append()`, the table has 2832 rows.

### How many snapshots are there now?
Two: the first one (`overwrite`) and a new `append`.

### Did the original Parquet files disappear?
No. The `files` table now shows two files: the old one with 2829 rows, still there, and a new one with the 3 new rows. The new snapshot references both.

### Why does Iceberg create a new snapshot instead of simply replacing the table?
Files are never modified, we only add new ones. The new snapshot is a new version of the table that reuses the old files and adds the new one. This way the write is atomic, a running query keeps reading a complete and consistent version, we keep the history for time travel or a rollback, and it's much cheaper than rewriting everything.

## Time travel

`VERSION AS OF` on the first snapshot returns 2829 rows, and the current table 2832.

### What does time travel read?
It reads the metadata of the requested snapshot: its manifest list, then its manifests, so only the data files that were part of the table at that time. Here, only the original file with 2829 rows.

### Why can Iceberg access an older version without making a complete copy of the table?
Because the snapshots share the data files. A new snapshot only adds the new files and small metadata files, the old files stay in place and are still referenced by the old snapshot.

### What would happen if the old snapshot's metadata and data files were physically deleted?
We couldn't time travel to this snapshot anymore: the query would crash on a missing file. The current snapshot could also be broken if we deleted a file it still uses (here the 2829-row file is used by both snapshots). That's why cleaning has to go through Iceberg (`expire_snapshots`): it only deletes the files that are not used by any snapshot we keep.

## Schema evolution

After `ALTER TABLE ... ADD COLUMN source STRING` and the `INSERT`, the table has 2833 rows: 2832 with `source` as NULL and 1 with `spark`. There is a 3rd `append` snapshot.

### Did the existing Parquet files have to be rewritten?
No. The old files don't have the `source` column, and Iceberg just returns NULL for this column when reading them: that's why 2832 rows have `source` as NULL. Only the new row is written in a new file with the column.

### Where is the new schema recorded?
In a new `vN.metadata.json` file: it contains the list of schemas with their id, and `current-schema-id` points to the new one. Each column has an id (field id), which is how the link with the old files is made.

### Why is schema evolution a table-level operation rather than simply changing a Parquet file?
A table is made of many files written at different times, and Parquet files are never modified. So the schema has to be defined once for the whole table, in the metadata, so that all the files (old and new) are read the same way and all the engines see the same schema. Since Iceberg tracks columns by id and not by name, we can add, rename or drop a column without rewriting the data.

## Compare Iceberg with Parquet

### Which one is simply a collection of Parquet files?
`silver/spark/orders.parquet/`: one `part-00000-...snappy.parquet` file and one `_SUCCESS` file, with no version information.

### Which one has table metadata and snapshots?
`warehouse/silver/orders/`, with its `metadata/` folder.

### How would you safely replace a Parquet directory while another query is reading it?
Don't write in the folder that is being read. We write the new data in a new folder (for example `orders_v2/`), then point the readers to this new folder (a view, a path in a config), and delete the old one later, when nobody reads it anymore. On S3 there is no atomic folder rename, so we can't just swap the two.

### How does Iceberg make the table state visible atomically?
It first writes the new data files and the new metadata files, without touching the old ones. Then the commit switches the pointer to the new `metadata.json` in a single operation (here `version-hint.text`, otherwise the catalog). Before the switch readers see the old version, after it they see the new one, never a half-written state.

### Why is a catalog needed once several engines need to share the same Iceberg table?
All the engines need to know where the current version of each table is, and two engines can try to commit at the same time. A catalog (REST, Nessie, Hive Metastore, Glue...) gives each table a unique name, keeps the pointer to its metadata and switches versions atomically, refusing a commit if someone else committed in between. With the `hadoop` catalog of this lab, the pointer is just a file in the bucket, which is not safe with several writers.
