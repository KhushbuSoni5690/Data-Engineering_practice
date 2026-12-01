"""S7: five-run month comparison, plans, SQL metrics and non-partition filter."""
import argparse
import json
import sys
from pathlib import Path
from datetime import date
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from common.spark_session import get_spark
from week5.experiment_utils import benchmark_pair, scan_metrics, table, update_notes


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--partitioned-dir", default="data/partitioned/by_month")
    p.add_argument("--baseline-dir", default="data/partitioned/unpartitioned")
    p.add_argument("--month", type=date.fromisoformat, default=date(2024, 1, 1))
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--status", default="done")
    p.add_argument("--pause-ui", action="store_true")
    p.add_argument("--notes", default="notes/week4-5-answers.md")
    p.add_argument("--master", default="local[2]")
    args = p.parse_args()
    if args.runs < 1 or args.month.day != 1:
        p.error("Use positive runs and a first-of-month date")
    spark = get_spark("S7PartitionPruning", master=args.master)
    try:
        baseline = spark.read.parquet(args.baseline_dir)
        partitioned = spark.read.parquet(args.partitioned_dir)
        condition = F.col("order_month") == F.lit(args.month)
        frames = {"S7-baseline": baseline.filter(condition), "S7-partitioned": partitioned.filter(condition)}
        for label, frame in frames.items():
            print(f"\n{label}: month filter")
            frame.explain("formatted")
        results = benchmark_pair(spark, frames, args.runs)
        non_partition = partitioned.filter(F.col("status") == args.status)
        print("\nStatus-only filter: look for empty PartitionFilters")
        non_partition.explain("formatted")
        spark.sparkContext.setJobGroup("S7-status-only", "S7 status-only: no month pruning")
        query = non_partition.agg(F.count("*").alias("rows"), F.sum("amount").alias("amount"))
        query.collect()
        status_metrics = scan_metrics(query)
        rows = [[name, value["rows"], f'{value["median_seconds"]:.4f}',
                 value["scan_metrics"].get("numFiles", "unavailable"),
                 value["scan_metrics"].get("filesSize", "unavailable")]
                for name, value in results.items()]
        body = f"Month: {args.month}; master: {args.master}. One warm-up each, {args.runs} measured runs each, alternating order.\n\n"
        body += table(["Query", "Rows", "Median seconds", "SQL scan files", "SQL selected file bytes"], rows)
        body += "\n\nRaw measurements:\n```json\n" + json.dumps(results, indent=2) + "\n```\n"
        body += "Status-only SQL scan metrics: `" + json.dumps(status_metrics) + "`.\n"
        body += "SQL selected file bytes are file sizes, not physical bytes actually read. Confirm scan nodes in Spark UI.\n"
        body += "UI review: pending unless confirmed below."
        update_notes(args.notes, "S7", body)
        print(body)
        print(f"Spark UI: {spark.sparkContext.uiWebUrl}")
        if args.pause_ui:
            review = input("SQL tab: compare final FileScan nodes for baseline/partitioned/status jobs. Enter files or size observations, then Enter: ")
            if review.strip():
                update_notes(args.notes, "S7-UI", review.strip())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
