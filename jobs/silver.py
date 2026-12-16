"""Bronze -> Silver for one batch (version 2: flatten + data-quality split).

Usage: python jobs/silver.py --date 2026-11-26
"""
import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, ".")
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas.listen_schema import LISTEN_SCHEMA
from transforms.dq import add_dq_reason
from transforms.flatten import flatten_listens
from transforms.checks import check_equal, enforce

from transforms.dedup import add_listen_id



BRONZE = "data/bronze/listens"
SILVER = "data/silver/listens"
QUARANTINE = "data/silver/quarantine"
METRICS = Path("data/_metrics")


def write_batch(df, path):
    # dynamic = overwrite only this batch's folder, keep the others
    (df.write.mode("overwrite")
     .option("partitionOverwriteMode", "dynamic")
     .partitionBy("batch_id")
     .parquet(path))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    batch_id = parser.parse_args().date

    # batch info written by split_bronze.py: input row count + dump end time
    info = json.loads(Path(f"{BRONZE}/batch_id={batch_id}/_batch.json").read_text())
    dump_end_ts = datetime.fromisoformat(info["end_timestamp"])

    spark = (SparkSession.builder
             .master("local[3]")  # 3 tasks at once: fits in 5 GB Docker RAM
             .appName(f"silver-{batch_id}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.hadoop.parquet.block.size", 64 * 1024 * 1024)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()

    # read
    raw = (spark.read.schema(LISTEN_SCHEMA)
           .option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt")
           .json(f"{BRONZE}/batch_id={batch_id}"))

    # transform
    tagged = (add_dq_reason(flatten_listens(raw), dump_end_ts)
              .withColumn("batch_id", F.lit(batch_id)))

    # write: valid rows to Silver (with listen_id), broken rows to quarantine
    valid_df = (tagged.filter(F.col("dq_reason").isNull())
                .drop("dq_reason", "_corrupt"))
    write_batch(add_listen_id(valid_df), SILVER)
    write_batch(tagged.filter(F.col("dq_reason").isNotNull()), QUARANTINE)

    # metrics: read back what was written (small, fast Parquet reads)
    written = spark.read.parquet(f"{SILVER}/batch_id={batch_id}")
    valid = written.count()
    dup_in_batch = valid - written.select("listen_id").distinct().count()
    by_reason = {r["dq_reason"]: r["count"] for r in
                 spark.read.parquet(f"{QUARANTINE}/batch_id={batch_id}")
                 .groupBy("dq_reason").count().collect()}
    quarantined = sum(by_reason.values())

    metrics = {
        "batch_id": batch_id,
        "input": info["listens"],
        "valid": valid,
        "quarantined": quarantined,
        "by_reason": by_reason,
        "reconciled": info["listens"] == valid + quarantined,
        "seconds": round(time.time() - started, 1),
        "dup_in_batch": dup_in_batch,
    }
    METRICS.mkdir(parents=True, exist_ok=True)
    (METRICS / f"silver_{batch_id}.json").write_text(json.dumps(metrics, indent=2))
    print(json.dumps(metrics, indent=2))
    spark.stop()

    # metrics đã được ghi ở trên, nên nếu sai thì vẫn còn bằng chứng để xem
    enforce(
        [check_equal(f"[{batch_id}] input = valid + quarantined", info["listens"], valid + quarantined)],
        label="silver",
    )

if __name__ == "__main__":
    main()