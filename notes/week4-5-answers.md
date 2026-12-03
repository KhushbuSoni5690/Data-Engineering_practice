# Weeks 4–5: Learning notes

## Session 1: Comparing file formats


Format	Folder size (MB)	Write time (seconds)	Files
CSV	112.70	8.71	3
JSON	263.47	4.21	3
Parquet Snappy	19.98	3.36	3
Parquet Gzip	14.49	3.17	3
Parquet Zstd	13.52	2.66	3

JSON used the most disk space at 263.47 MB, while CSV took the longest to write at 8.71 seconds. Parquet Zstd was smallest and fastest in this run, at 13.52 MB and 2.66 seconds.
Parquet’s size decreased from 19.98 MB with Snappy to 14.49 MB with Gzip and 13.52 MB with Zstd.
One run cannot prove Zstd is always fastest because execution order, caching and computer workload can affect timings.

### My takeaway

JSON used the most storage, while CSV took the longest to write in my experiment. Parquet seems the most convenient option for storing and analysing this data because it used much less space, and Zstd produced the smallest files. I was surprised that the same data could take up such different amounts of storage.


## Session 2: Comparing reading speeds

Both CSV and Parquet showed only amount in ReadSchema.

CSV still needs to scan the text rows to find the amount values.
Parquet stores values by column, so Spark can read the amount
column without reading the other columns’ values.

This helps explain why Parquet summed amount faster in my experiment.

I used five runs and excluded the first as warm-up, then calculated
the median of the remaining four runs.

| Format | Count median (seconds) | Sum median (seconds) |
|---|---:|---:|
| CSV | 0.526 | 0.889 |
| JSON | 1.192 | 1.387 |
| Parquet Snappy | 0.112 | 0.153 |
| Parquet Gzip | 0.097 | 0.130 |
| Parquet Zstd | 0.103 | 0.141 |

These measurements use amount as double across all five formats.
Timings can vary with execution order, caching and computer workload.

### My takeaway

Parquet stores data by column, so Spark can read just the amount column when calculating its sum. This made the sum faster than CSV in my experiment because CSV still needs to scan the text rows. I was really surprised by the speed difference between CSV, JSON and Parquet.

## Session 3: Schemas and schema changes

Batch1 has the original six columns. Batch2 adds coupon_code.

Without schema merging, my combined read did not include coupon_code.
With mergeSchema=True, Spark included the new column and filled it
with null for batch1 rows because those files never had that column.

Order 10 showed null, while order 1010 showed SAVE10.

Changing amount from double to string in batch3 caused
CANNOT_MERGE_SCHEMAS. Schema merging can include an added column,
but it cannot automatically resolve this conflicting type.

A real pipeline should validate incoming types and convert valid
values to the agreed type, while flagging or rejecting invalid values.

### CSV: inferred versus explicit schema

Both methods returned 2,000,000 rows.

| Method | Read + count time (seconds) |
|---|---:|
| Inferred schema | 2.684 |
| Explicit schema | 0.591 |

Inference selected integer for the IDs and timestamp for order_date.
My explicit schema used long for the IDs and timestamp_ntz for
order_date, matching the original Parquet schema.

Providing a schema avoids the extra work of discovering column types
and keeps the expected types consistent.

The explicit read was faster in this run, but this was a single
comparison and execution order and caching could affect the timings.

### My takeaway

I learned that mergeSchema=True can combine batches with an added column, showing NULL for rows from batches where that column did not exist. Changing amount from double to string caused a CANNOT_MERGE_SCHEMAS error because those types were incompatible. I was surprised by how much schema and data-type changes can affect a pipeline.S

## Session 4: Inside a Parquet file

I inspected a Snappy Parquet part file containing 1,048,576 rows
in one row group. All six columns used Snappy compression.

The amount statistics in the first row group were:
- Minimum: 0.06
- Maximum: 981.36

These statistics are stored in the file’s metadata, so we can inspect
them without reading every order.

For a filter such as amount > 1000, Spark can use the maximum to
skip this row group because none of its values can match.
For amount > 500, the group might contain matches and needs checking.

This is row-group skipping using statistics, enabled by pushing
the filter down to the Parquet reader.

### My takeaway

I learned that row-group metadata, such as minimum and maximum values, helps Spark skip whole row groups that cannot match a filter. This can reduce how much data Spark needs to read and make the query faster. I was surprised that Spark could use this information to avoid unnecessary work.

## S5: In-memory partitions

### Verified earlier results (original local[*] run)

Read: 5 partitions. repartition(4): 4. repartition(20): 20.
coalesce(2) from 20: 2. repartition(6, "category"): 6, of which
three were nonempty: partition 0 held 999,900 rows (Beauty, Books,
Home), partition 3 held 333,785 (Clothing), and partition 5 held
666,315 (Electronics, Sport). Other buckets were empty. Hashing keeps
equal keys together but different keys can collide; even category
counts do not guarantee balanced partition sizes.

| Pipeline + write | Observed seconds | UI task counts by stage |
|---|---:|---|
| coalesce(1) | 20.636 | 5, then 1 |
| repartition(1) | 14.110 | 5, then 9, then 1 |

Use repartition to increase partitions, redistribute uneven work or
place matching keys together; it adds a shuffle. Use coalesce to
reduce partitions without adding a new shuffle when the remaining
work is small enough and the distribution is acceptable. Coalescing
too far can restrict upstream narrow processing and leave slots idle.
In this experiment, repartition allowed more preparation work in
parallel before a single writer. A single ordered timing comparison
is not proof that repartition always wins. Both timers included lazy
pipeline execution and writing, not just the partition operation.

### A1 follow-up: parallelismFirst and nine files

AQE and adaptive coalescing were true; parallelismFirst was true;
default parallelism was 8; advisory size was 64 MiB. With
parallelismFirst=true, AQE prioritises parallelism rather than simply
using the advisory size as its coalescing target. Actual shuffle
partition sizes and minimum-size rules influence the result. Eight
available task slots do not require exactly eight tasks or files.

This is a plausible contributor to the earlier nine output files,
not proof of their exact cause. The nine-task stage in the later
repartition experiment is not evidence for that original write.
The original write's final plan and output-task metrics would be
needed for a definitive attribution. No need to recreate old evidence
or claim that true means nine files.

### My takeaway

I learned that repartition reshuffles data to increase or decrease the number of partitions. Coalesce reduces partitions without adding a shuffle, but it can leave fewer helpers working and uneven workloads. I was surprised that three of the six category partitions were empty because different categories landed in the same partitions.

## S6: Writing partitioned data

Previous full-input observations: 2,000,000 rows, 10,000 customers,
200 rows/customer on average. Baseline had 8 files; category had
6 folders/48 files; month had 24 folders/192 files. These are historical
counts, not measurements of the revised script. The earlier customer
write was interrupted and removed; no final count or time was measured.

Folder examples are category=Books and order_month=2024-01-01. The
month is represented by its first day. Customer folders use customer_id=... .
partitionBy controls folders, while writing tasks control how many files
can be contributed to each folder. Repartitioning by customer before
writing prevents all tasks from writing separate files for every customer;
it still creates 10,000 folders and can remain expensive.

Month is a useful choice for our date-oriented order queries; category
can help category-only queries. Customer ID is poor here because it
creates many folders with very little data. Small tables or broad scans
may be better left unpartitioned. Query patterns and bytes per folder
matter, not just the number of distinct values.

The revised script writes all four layouts and automatically fills the
comparison below. Directory MB includes support files, measured by
common.storage_utils.dir_size_mb (decimal MB). Write time includes the
write action and any upstream shuffle, excluding later file counting.
Data is not cached; sequential write times are observations, not a fair
benchmark ranking. Source path, file sizes and modification times are
stored in hidden receipts so completed matching writes can be reused.

<!-- S6-unpartitioned-RESULTS-START -->
| Layout | Folders | Parquet files | Total directory MB | Write seconds |
| --- | --- | --- | --- | --- |
| unpartitioned | 0 | 2 | 21.424162 | 5.584 |
<!-- S6-unpartitioned-RESULTS-END -->
<!-- S6-by_category-RESULTS-START -->
| Layout | Folders | Parquet files | Total directory MB | Write seconds |
| --- | --- | --- | --- | --- |
| by_category | 6 | 12 | 22.743946 | 4.575 |
<!-- S6-by_category-RESULTS-END -->
<!-- S6-by_month-RESULTS-START -->
| Layout | Folders | Parquet files | Total directory MB | Write seconds |
| --- | --- | --- | --- | --- |
| by_month | 24 | 48 | 26.006755 | 4.125 |
<!-- S6-by_month-RESULTS-END -->
<!-- S6-by_customer-RESULTS-START -->
| Layout | Folders | Parquet files | Total directory MB | Write seconds |
| --- | --- | --- | --- | --- |
| by_customer | 10000 | 10000 | 62.110234 | 81.165 |
<!-- S6-by_customer-RESULTS-END -->

### My takeaway

I learned that partitioning by month is a good choice for our orders because we often query by month. Customer ID is a poor choice here because it creates thousands of folders with tiny files, adding overhead when reading and writing. I was surprised that the month layout created only 24 folders and took about 4.1 seconds to write, compared with about 81 seconds for the customer layout.

## S7: Partition pruning

The same order_month equality filter is applied to baseline and
month-partitioned data. Both queries aggregate count and sum(amount),
so the timing is not merely a count that can avoid reading data columns.
Each layout has one untimed warm-up followed by five measured actions;
execution order alternates and the median of the five is reported.
No cache/persist is used. OS caching is not cleared: these are warm-run
query timings, excluding Spark startup and initial DataFrame construction.

The partitioned plan's PartitionFilters selects order_month=2024-01-01;
the baseline has no folder filter and can push the month condition to
Parquet. Status alone is not a partition column in this layout, so its
PartitionFilters is empty. Parquet may still use status statistics; lack
of folder pruning does not imply every row must be decoded.

The earlier January queries all returned 84,738 rows; earlier Books
queries returned 332,974. Those were checks, not benchmark results.
Filtering order_date alone did not infer the stored order_month relation.
PartitionFilters and PushedFilters can both appear when we add both
month and date conditions. Pushdown alone does not prove row groups
were actually skipped.

SQL scan numFiles measures selected scan files. filesSize is their
combined file size, not physical disk I/O or decoded bytes. The scripts
extract SQL metrics when the installed Spark internals support it;
otherwise they report unavailable. Spark UI inspection remains required:
SQL/DataFrame tab, completed baseline and partitioned aggregations,
final Scan parquet nodes, number/size of files read. Do not confuse
48/192 files on disk or DataFrame.inputFiles() with a filtered scan.

<!-- S7-RESULTS-START -->
Month: 2024-01-01; master: local[2]. One warm-up each, 5 measured runs each, alternating order.

| Query | Rows | Median seconds | SQL scan files | SQL selected file bytes |
| --- | --- | --- | --- | --- |
| S7-baseline | 84738 | 0.3644 | 2 | 21256526 |
| S7-partitioned | 84738 | 0.2321 | 2 | 1090141 |

Raw measurements:
```json
{
  "S7-baseline": {
    "runs_seconds": [
      0.4611868920000006,
      0.4637910260000808,
      0.3644170310000163,
      0.33450694900000144,
      0.2723994709999715
    ],
    "median_seconds": 0.3644170310000163,
    "rows": 84738,
    "amount": "9974693.899999976",
    "scan_metrics": {
      "numFiles": 2,
      "filesSize": 21256526
    }
  },
  "S7-partitioned": {
    "runs_seconds": [
      0.3354338789999929,
      0.2321196159999772,
      0.23687871599997834,
      0.19671330899996065,
      0.20034734600005777
    ],
    "median_seconds": 0.2321196159999772,
    "rows": 84738,
    "amount": "9974693.899999976",
    "scan_metrics": {
      "numFiles": 2,
      "filesSize": 1090141,
      "numPartitions": 1
    }
  }
}
```
Status-only SQL scan metrics: `{"numFiles": 48, "filesSize": 25803118, "numPartitions": 24}`.
SQL selected file bytes are file sizes, not physical bytes actually read. Confirm scan nodes in Spark UI.
UI review completed; observations are recorded below.
<!-- S7-RESULTS-END -->
<!-- S7-UI-RESULTS-START -->
Spark UI confirmed: baseline selected 2 files (20.3 MiB), scan output 2,000,000 rows; January partition filter selected 2 files (1064.6 KiB) from 1 month folder, scan output 84,738 rows; status-only filter selected 48 files (24.6 MiB) across all 24 month folders, scan output 2,000,000 rows. Month filtering pruned folders; status-only filtering did not. File-size metrics are not physical bytes actually read.
<!-- S7-UI-RESULTS-END -->

### My takeaway

I learned that filtering for January lets Spark select the January folder and skip the other month folders. Filtering only for status="done" cannot skip month folders because done orders could be in every folder. I was surprised that PartitionFilters and PushedFilters can appear together when we filter by both month and date.

## S8: Small files and compaction

The earlier Books exercise reduced 8 files to 2 with 332,974 rows
preserved, including duplicates. It was a preliminary exercise, not the
full month-compaction experiment required here.

The corrected experiment writes the entire cleaned input after
repartition(200), partitioned by order_month. With 24 months represented
in every writing task, this can create 4,800 files. The actual count is
measured. It then reads that output and writes it using target-files
(default 8) tasks, preserving month folders. This targets up to eight
nonempty files per month, not eight files for the whole dataset. Empty
combinations can produce fewer files. No artificial sample is substituted.

A January count-and-amount-sum query is timed on both layouts with the
same warm-up, five-run median and alternating-order method as S7.
Two-way exceptAll validates all rows including duplicates, with columns
aligned by name before comparison. Original input remains unchanged.
Fewer files can reduce opening/listing overhead but do not guarantee
smaller storage or faster queries on every machine.

<!-- S8-RESULTS-START -->
Full input: /mnt/c/Monash/My Practice projects/Data Engineer Learning/Data-Engineering_practice/data/orders_clean_spark; master: local[2]. Rows preserved including duplicates.

| Layout | Month folders | Parquet files | Directory MB | Write seconds |
| --- | --- | --- | --- | --- |
| Small (200 tasks) | 24 | 4800 | 43.485525 | 61.325 |
| Compacted (8 tasks) | 24 | 192 | 31.831376 | 13.906 |

Query: month=2024-01-01; count and amount sum. One warm-up each, 5 measured runs, alternating order; no Spark cache.
| Query | Median seconds | Rows |
| --- | --- | --- |
| S8-small | 0.3219 | 84738 |
| S8-compacted | 0.1364 | 84738 |

```json
{
  "S8-small": {
    "runs_seconds": [
      0.32185639399995125,
      0.32999057600000015,
      0.33948636900004203,
      0.277699481000127,
      0.2866298519998054
    ],
    "median_seconds": 0.32185639399995125,
    "rows": 84738,
    "amount": "9974693.900000012",
    "scan_metrics": {
      "numFiles": 200,
      "filesSize": 1818403,
      "numPartitions": 1
    }
  },
  "S8-compacted": {
    "runs_seconds": [
      0.14362235099997633,
      0.13635117500007254,
      0.16509610499997507,
      0.12827190200005134,
      0.11612963500010665
    ],
    "median_seconds": 0.13635117500007254,
    "rows": 84738,
    "amount": "9974693.89999998",
    "scan_metrics": {
      "numFiles": 8,
      "filesSize": 1304361,
      "numPartitions": 1
    }
  }
}
```
Timings are warm-run observations, not guaranteed speedups.
<!-- S8-RESULTS-END -->

Required tiny tmp_path tests are in tests/test_partitioning.py:
partitionBy creates exactly the expected month folders; compaction
reduces files and preserves rows including duplicates. Design answers
are in notes/partitioning-decisions.md. A passing local test run and the
full-input measurements above are required before marking S8 complete.

### My takeaway

I learned that fewer files can reduce the time spent opening files and make queries faster. In my experiment, the January query became faster after compaction. I was surprised that we reduced 4,800 files to 192 while keeping all the rows unchanged, including duplicates.

Reference explanations: https://spark.apache.org/docs/latest/sql-performance-tuning.html
and https://spark.apache.org/docs/latest/web-ui.html .

## Check yourself

### 1. Why is Parquet better than CSV for analytics?

Parquet stores data column-wise, so queries can read only the columns they need. It supports compression and usually uses less storage than CSV. This can reduce the amount of data read and make analytical queries faster.

### 2. What is the difference between repartition and partitionBy?

Repartition reshuffles data to increase or decrease the number of partitions used for processing. PartitionBy organises the data into folders when writing it, based on values such as category or month. Each folder can contain multiple files.

### 3. Why is partitioning by customer_id usually a bad idea?

With many customers and only a few orders per customer, partitioning by customer_id creates thousands of folders containing tiny files. Managing these folders and opening the files adds overhead for Spark. Our data created 10,000 customer folders with only about 200 rows per customer on average.

### 4. What is the small-files problem, and how do you fix it?

Having many small files adds time because Spark has to find and open each file before processing the data. We can use compaction to combine them into fewer, larger files, like putting many small envelopes into bigger ones. This can make queries faster while keeping the rows unchanged.

### 5. When does partition pruning help, and when doesn’t it?

Partition pruning helps when a filter identifies which partition folders are needed. Filtering for January using order_month lets Spark select the January folder and skip the other months. Filtering only for status="done" cannot skip month folders because done orders could be in every month.

## Test explanation

```python
def test_clean_orders_removes_duplicates(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            (1, "done", 100.0),
            (1, "done", 100.0),
            (2, "pending", 50.0),
        ],
        ["order_id", "status", "amount"]
    )

    result = clean_orders(df)

    assert result.count() == 2
    assert result.select("order_id").distinct().count() == 2
```

I created a small DataFrame with three rows, deliberately repeating order ID 1. I passed it to `clean_orders()` to check whether the function removes the duplicate.

### Line-by-line explanation

- `def test_clean_orders_removes_duplicates(...)` defines the test function. Its name starts with `test_` so pytest recognises it as a test.
- `spark` supplies the Spark session used to create and process the test data. `SparkSession` is a type hint describing it.
- `-> None` means the test function is not intended to return a value.
- `df = spark.createDataFrame(...)` creates a tiny Spark table and names it `df`.
- The three tuples supply the rows. The first two rows are identical, so the input deliberately contains a duplicate.
- `["order_id", "status", "amount"]` gives the table its column names.
- `result = clean_orders(df)` passes the input table to the cleaning function and stores the returned DataFrame as `result`.
- `assert result.count() == 2` checks that exactly two rows remain after cleaning. If the number is different, the test fails.
- `result.select("order_id")` selects only the order ID column.
- `.distinct().count()` counts how many different order IDs remain.
- The final assertion checks that there are two different order IDs. Keeping two copies of order ID 1 would pass the row-count check but fail this check.

I expect two rows because the input contains two different orders: order 1 and order 2. Cleaning should remove the extra copy of order 1 while keeping one row for each order.
