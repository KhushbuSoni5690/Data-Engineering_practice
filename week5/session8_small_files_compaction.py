"""S8: deliberately small month files, compaction, fair timings and validation."""
import argparse
import json
import sys
from pathlib import Path
from datetime import date
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from common.spark_session import get_spark
from week5.experiment_utils import benchmark_pair, same_rows, separate_paths, stats, table, update_notes, write_once


def compact_frame(frame, target_files):
    if target_files < 1:
        raise ValueError("target_files must be positive")
    return frame.repartition(target_files)


def compact_months(spark, source, destination, target_files=8):
    """Write at most target_files nonempty files per month; keep month folders."""
    if target_files < 1:
        raise ValueError("target_files must be positive")
    separate_paths(source, destination)
    frame = spark.read.parquet(str(source))
    # Round-robin repartitioning: every task may write one file per month.
    compact_frame(frame, target_files).write.mode("errorifexists").partitionBy("order_month").parquet(str(destination))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", default="data/orders_clean_spark")
    p.add_argument("--output-dir", default="data/partitioned")
    p.add_argument("--target-files", type=int, default=8)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--month", type=date.fromisoformat, default=date(2024, 1, 1))
    p.add_argument("--rebuild", action="store_true")
    p.add_argument("--notes", default="notes/week4-5-answers.md")
    p.add_argument("--master", default="local[2]")
    args = p.parse_args()
    if args.target_files < 1 or args.target_files >= 200 or args.runs < 1:
        p.error("target-files must be 1..199; runs must be positive")
    bad = Path(args.output_dir) / "s8_small_files"
    good = Path(args.output_dir) / "s8_compacted"
    spark = get_spark("S8SmallFiles", master=args.master)
    try:
        orders = spark.read.parquet(args.input)
        bad_seconds = write_once(orders.repartition(200), bad, args.input, "order_month", args.rebuild, "repartition 200")
        original = spark.read.parquet(str(bad))
        good_seconds = write_once(compact_frame(original, args.target_files), good, bad, "order_month", args.rebuild,
                                  f"repartition {args.target_files}")
        compacted = spark.read.parquet(str(good))
        same_rows(original, compacted)
        before, after = stats(bad), stats(good)
        if after["files"] >= before["files"]:
            raise AssertionError("Compaction did not reduce file count; inspect input size and target")
        condition = F.col("order_month") == F.lit(args.month)
        results = benchmark_pair(spark, {"S8-small": original.filter(condition), "S8-compacted": compacted.filter(condition)}, args.runs)
        body = f"Full input: {Path(args.input).resolve()}; master: {args.master}. Rows preserved including duplicates.\n\n"
        body += table(["Layout", "Month folders", "Parquet files", "Directory MB", "Write seconds"],
                      [["Small (200 tasks)", before["folders"], before["files"], before["size_mb"], f"{bad_seconds:.3f}"],
                       [f"Compacted ({args.target_files} tasks)", after["folders"], after["files"], after["size_mb"], f"{good_seconds:.3f}"]])
        body += f"\n\nQuery: month={args.month}; count and amount sum. One warm-up each, {args.runs} measured runs, alternating order; no Spark cache.\n"
        body += table(["Query", "Median seconds", "Rows"], [[k, f'{v["median_seconds"]:.4f}', v["rows"]] for k,v in results.items()])
        body += "\n\n```json\n" + json.dumps(results, indent=2) + "\n```\nTimings are warm-run observations, not guaranteed speedups."
        update_notes(args.notes, "S8", body)
        print(body)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
