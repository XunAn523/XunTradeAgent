"""Spark validation job for a materialised immutable market snapshot.

The job emits a small JSON result to stdout and exits non-zero on a broken
canonical OHLCV contract, making it usable by the Factor/Backtest worker
before a revision is published.
"""

from __future__ import annotations

import argparse
import json


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Parquet path visible to Spark executors")
    parser.add_argument("--min-bars", type=int, default=40)
    args = parser.parse_args()

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.appName("xuntradeagent-snapshot-validation-v1").getOrCreate()
    try:
        frame = spark.read.parquet(args.input)
        required = {"open_time", "open", "high", "low", "close", "volume", "is_closed", "revision"}
        missing = sorted(required - set(frame.columns))
        if missing:
            raise ValueError(f"snapshot missing canonical columns: {', '.join(missing)}")
        values = frame.select(
            F.count("*").alias("rows"),
            F.countDistinct("open_time").alias("unique_open_times"),
            F.sum(F.when(F.col("is_closed") != F.lit(True), 1).otherwise(0)).alias("open_rows"),
            F.sum(F.when(F.col("open").cast("double").isNull() | F.col("close").cast("double").isNull(), 1).otherwise(0)).alias("null_prices"),
            F.sum(F.when(F.col("high").cast("double") < F.greatest(F.col("open").cast("double"), F.col("close").cast("double"), F.col("low").cast("double")), 1).otherwise(0)).alias("bad_high"),
            F.sum(F.when(F.col("low").cast("double") > F.least(F.col("open").cast("double"), F.col("close").cast("double"), F.col("high").cast("double")), 1).otherwise(0)).alias("bad_low"),
        ).first().asDict()
        failures = [key for key in ("open_rows", "null_prices", "bad_high", "bad_low") if int(values[key] or 0) != 0]
        if int(values["rows"]) < args.min_bars:
            failures.append("minimum_bar_count")
        if int(values["rows"]) != int(values["unique_open_times"]):
            failures.append("duplicate_open_time")
        result = {"validator": "spark_snapshot_v1", **{key: int(value or 0) for key, value in values.items()}, "passed": not failures, "failures": failures}
        print(json.dumps(result, separators=(",", ":")))
        if failures:
            raise RuntimeError("snapshot validation failed: " + ", ".join(failures))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
