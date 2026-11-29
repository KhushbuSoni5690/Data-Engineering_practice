import argparse
from pathlib import Path

from pyspark.sql import functions as F

from common.spark_session import get_spark


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Explore partition pruning"
    )
    parser.add_argument(
        "--input-dir",
        default="data/partitioned"
    )
    args = parser.parse_args()

    input_dir = Path(args.input_dir)
    spark = get_spark("PartitionPruning")

    try:
        baseline = spark.read.parquet(
            str(input_dir / "unpartitioned")
        )
        by_category = spark.read.parquet(
            str(input_dir / "by_category")
        )

        baseline_books = baseline.filter(
            F.col("category") == "Books"
        )
        partitioned_books = by_category.filter(
            F.col("category") == "Books"
        )

        print("\nUnpartitioned layout = Books filter:")
        baseline_books.explain()

        print("\nCategory layout = Books filter:")
        partitioned_books.explain()

        baseline_count = baseline_books.count()
        partitioned_count = partitioned_books.count()

        print(f"\nUnpartitioned Books rows: {baseline_count:,}")
        print(f"Partitioned Books rows: {partitioned_count:,}")

        assert baseline_count == partitioned_count, (
            "Books row counts differ between layouts"
        )
        print("Books row counts match.")
        expensive_books = by_category.filter(
            (F.col("category") == "Books")
            & (F.col("amount") > 500)
        )

        print("\nBooks orders with amount above 500:")
        expensive_books.explain()

        by_month = spark.read.parquet(
            str(input_dir / "by_month")
        )

        january_orders = by_month.filter(
            F.col("order_month")
            == F.lit("2024-01-01").cast("date")
        )

        print("\nJanuary 2024 = month partition filter:")
        january_orders.explain()

        january_by_date = by_month.filter(
            (F.col("order_date") >= F.lit("2024-01-01").cast("timestamp_ntz"))
            & (F.col("order_date") < F.lit("2024-02-01").cast("timestamp_ntz"))
        )

        print("\nJanuary 2024 = order_date filter:")
        january_by_date.explain()

        january_combined = january_by_date.filter(
            F.col("order_month")
            == F.lit("2024-01-01").cast("date")
        )

        print("\nJanuary 2024 = month and date filters:")
        january_combined.explain()

        month_count = january_orders.count()
        date_count = january_by_date.count()
        combined_count = january_combined.count()

        print(f"\nJanuary - month filter: {month_count:,}")
        print(f"January - date filter: {date_count:,}")
        print(f"January - both filters: {combined_count:,}")

        assert month_count == date_count == combined_count, (
            "January row counts differ between filters"
        )
        print("January row counts match.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()