"""S6: measure all four disk layouts, with resumable writes."""
import argparse
import sys
from pathlib import Path
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.spark_session import get_spark
from week5.experiment_utils import stats, table, update_notes, write_once


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", default="data/orders_clean_spark")
    p.add_argument("--output-dir", default="data/partitioned")
    p.add_argument("--layouts", nargs="+", choices=["unpartitioned", "by_category", "by_month", "by_customer"],
                   default=["unpartitioned", "by_category", "by_month", "by_customer"])
    p.add_argument("--rebuild", action="store_true", help="Replace selected existing layouts and measure their writes")
    p.add_argument("--notes", default="notes/week4-5-answers.md")
    p.add_argument("--master", default="local[2]")
    args = p.parse_args()
    if not Path(args.input).exists():
        p.error("Cleaned input is missing: run week3/orders_pipeline.py first")
    spark = get_spark("S6DiskLayouts", master=args.master)
    try:
        orders = spark.read.parquet(args.input)
        columns = {"unpartitioned": None, "by_category": "category", "by_month": "order_month", "by_customer": "customer_id"}
        for name in args.layouts:
            column = columns[name]
            # One shuffle bucket per key ensures a customer is written by one task.
            # This is still full-data customer partitioning, not sampling.
            frame = orders.repartition(8, "customer_id") if name == "by_customer" else orders
            destination = Path(args.output_dir) / name
            elapsed = write_once(frame, destination, args.input, column, args.rebuild,
                                 "customer hash repartition 8" if name == "by_customer" else "original read partitions")
            m = stats(destination)
            body = table(["Layout", "Folders", "Parquet files", "Total directory MB", "Write seconds"],
                         [[name, m["folders"], m["files"], m["size_mb"], f"{elapsed:.3f}"]])
            print(body, flush=True)
            update_notes(args.notes, "S6-" + name, body)
            print("Folder examples:", [x.name for x in sorted(destination.iterdir()) if x.is_dir()][:5])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
