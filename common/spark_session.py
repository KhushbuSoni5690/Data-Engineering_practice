import os
import sys

from pyspark.sql import SparkSession


def get_spark(app_name: str, master: str = "local[*]") -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable

    return (
        SparkSession.builder
        .master(master)
        .appName(app_name)
        .getOrCreate()
    )
