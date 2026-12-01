# Partitioning decisions

## Events: one billion rows per year, queried by date

Partition by event_date (day). Roughly 2.7 million rows per day makes
this a reasonable starting point and supports date pruning directly.
Choose file sizes based on measured bytes, compact small ingestion files,
and avoid adding high-cardinality IDs to the folder keys. If daily data
is unexpectedly tiny in bytes, consider month partitions instead.

## Customers: 10,000 rows

Do not directory-partition this small table. Keep it in one or a few
Parquet files; a folder per customer adds metadata and file-opening cost
without enough data to justify it. It may also be small enough for a
broadcast join, depending on actual byte size and available memory.

## Logs: five million distinct user IDs, mostly queried by user ID

Do not partition folders directly by user ID: millions of sparse folders
would be expensive. Prefer a table format/storage engine with clustering,
sorting or indexing on user_id for these lookups. In plain Parquet, sorted
or clustered files may improve statistics-based skipping; fixed hash
buckets are another option only if queries also derive the bucket filter.
Date partitioning is useful only when retention or queries also constrain
date; it does not by itself accelerate user-only searches.

## Orders: mostly queried by month, sometimes by category

Start with order_month folders. They match the common filter and produce
only 24 folders for the current two years. Avoid a customer_id directory
layout with just 200 rows per customer on average. Adding category as a
second folder level would create up to 144 month/category folders and
more small files, so require measured query benefits before doing that.
Within month folders, category clustering can be evaluated as an
alternative. Compact files and compare actual scan metrics and timings.
