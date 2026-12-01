"""Required S8 tests: tiny data only; no production paths."""
from collections import Counter
from datetime import date
from common.storage_utils import count_files
from week5.session8_small_files_compaction import compact_months


def tiny_orders(spark):
    rows = [(i, date(2024, month, 1), float(i)) for month in (1, 2) for i in range(40)]
    rows += [rows[0], rows[0]]  # Compaction must preserve duplicate multiplicity.
    return spark.createDataFrame(rows, "order_id long, order_month date, amount double")


def test_partition_by_creates_expected_folders(spark, tmp_path):
    target = tmp_path / "partitioned"
    tiny_orders(spark).write.partitionBy("order_month").parquet(str(target))
    assert {p.name for p in target.iterdir() if p.is_dir()} == {
        "order_month=2024-01-01", "order_month=2024-02-01"}
    assert all(count_files(p, ".parquet") > 0 for p in target.iterdir() if p.is_dir())


def test_compaction_reduces_files_without_losing_rows(spark, tmp_path):
    source, output = tmp_path / "small", tmp_path / "compact"
    data = tiny_orders(spark)
    data.repartition(8).write.partitionBy("order_month").parquet(str(source))
    compact_months(spark, source, output, target_files=1)
    assert count_files(output, ".parquet") < count_files(source, ".parquet")
    assert {p.name for p in output.iterdir() if p.is_dir()} == {
        "order_month=2024-01-01", "order_month=2024-02-01"}
    actual = spark.read.parquet(str(output)).select(*data.columns)
    assert Counter(map(tuple, actual.collect())) == Counter(map(tuple, data.collect()))
