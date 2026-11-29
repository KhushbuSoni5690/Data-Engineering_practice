import argparse
from pathlib import Path

from common.spark_session import get_spark
from common.storage_utils import count_files


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Compact the Books Parquet files"
    )
    parser.add_argument(
        "--input-dir",
        default="data/partitioned/by_category"
    )

    parser.add_argument(
        "--output-dir",
        default="data/compacted/session8_books"
    )
    args = parser.parse_args()

    input_dir = Path(args.input_dir)
    books_path = input_dir / "category=Books"

    spark = get_spark("SmallFileCompaction")

    try:
        books = (
            spark.read
            .option("basePath", str(input_dir))
            .parquet(str(books_path))
        )

        print(f"Input folder: {books_path}")
        print(f"Input Parquet files: {count_files(books_path, '.parquet')}")
        books.printSchema()

        input_count = books.count()
        print(f"Input rows: {input_count:,}")

        output_dir = Path(args.output_dir)

        (
            books.repartition(2)
            .write
            .mode("overwrite")
            .parquet(str(output_dir))
        )

        print(f"Compacted output: {output_dir}")
        print(
            "Output Parquet files: "
            f"{count_files(output_dir, '.parquet')}"
        )

        compacted = spark.read.parquet(str(output_dir))
        output_count = compacted.count()

        print(f"Output rows: {output_count:,}")

        assert input_count == output_count, (
            "Row count changed during compaction"
        )
        print("Input and output row counts match.")

        compacted_aligned = compacted.select(*books.columns)

        missing_rows = (
            books.exceptAll(compacted_aligned)
            .limit(1)
            .count()
        )
        extra_rows = (
            compacted_aligned.exceptAll(books)
            .limit(1)
            .count()
        )

        assert missing_rows == 0 and extra_rows == 0, (
            "Row contents changed during compaction"
        )
        print("Input and output row contents match, including duplicates.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()