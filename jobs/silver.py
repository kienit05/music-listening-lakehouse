"""Bronze -> Silver for one batch (version 1: flatten only).

Usage: python jobs/silver.py --date 2026-11-26
"""
import argparse
import sys
import time

sys.path.insert(0, ".")
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas.listen_schema import LISTEN_SCHEMA
from transforms.flatten import flatten_listens

BRONZE = "data/bronze/listens"
SILVER = "data/silver/listens"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    batch_id = parser.parse_args().date

    spark = (SparkSession.builder
             .master("local[3]")  # at most 4 tasks at once: fits in Docker RAM
             .appName(f"silver-{batch_id}")
             .config("spark.sql.session.timeZone", "UTC")
             # smaller Parquet buffer per task (default 128 MB)
             .config("spark.hadoop.parquet.block.size", 64 * 1024 * 1024)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()

    # read: no basePath, so Spark does not guess batch_id; we set it ourselves as a string
    raw = (spark.read.schema(LISTEN_SCHEMA)
           .option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt")
           .json(f"{BRONZE}/batch_id={batch_id}"))

    # transform
    silver = flatten_listens(raw).withColumn("batch_id", F.lit(batch_id))

    # write: dynamic = overwrite only this batch's folder, keep the others
    (silver.write.mode("overwrite")
     .option("partitionOverwriteMode", "dynamic")
     .partitionBy("batch_id")
     .parquet(SILVER))

    rows = spark.read.parquet(f"{SILVER}/batch_id={batch_id}").count()
    print(f"OK silver batch {batch_id}: {rows:,} rows, {time.time() - started:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()