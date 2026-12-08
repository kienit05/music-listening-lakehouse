"""Gold: fact_listens, mỗi lượt một batch. Dòng trùng giữa các batch: batch sớm nhất thắng.

Usage: python jobs/gold_fact_listens.py [--date YYYY-MM-DD]
"""
import argparse
import os
import sys
import time

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

SILVER = "data/silver/listens"
GOLD = "data/gold"
ID = "lastfm_artist_mbid"
BACKFILL_DAYS = 7


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", help="chỉ chạy một batch, dạng YYYY-MM-DD")
    args = parser.parse_args()

    salt = os.environ.get("USER_SALT")
    if not salt:
        raise SystemExit("Thiếu USER_SALT trong môi trường (.env)")

    spark = (
        SparkSession.builder.master("local[3]")
        .appName("gold-fact-listens")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    all_silver = spark.read.parquet(SILVER).withColumn(
        "batch_id", F.col("batch_id").cast("string")
    )
    batches = sorted(r[0] for r in all_silver.select("batch_id").distinct().collect())
    if args.date:
        batches = [args.date]

    # listen_id nằm ở nhiều batch -> chỉ batch sớm nhất (keep_batch) được giữ
    dups = (
        all_silver.select("listen_id", "batch_id")
        .groupBy("listen_id")
        .agg(F.count("*").alias("n"), F.min("batch_id").alias("keep_batch"))
        .filter("n > 1")
        .select("listen_id", "keep_batch")
        .cache()
    )
    print(f"listen_id nằm ở nhiều batch: {dups.count():,}")

    tmap = spark.read.parquet(f"{GOLD}/track_map").select(
        F.col("artist_name").alias("t_artist"),
        F.col(ID).alias("t_id"),
        F.col("track_name").alias("t_track"),
        "artist_key",
        "track_key",
    )
    rmap = spark.read.parquet(f"{GOLD}/release_map").select(
        F.col("artist_name").alias("r_artist"),
        F.col(ID).alias("r_id"),
        F.col("release_name").alias("r_release"),
        "release_key",
    )

    for b in batches:
        t0 = time.time()
        silver = (
            spark.read.option("basePath", SILVER)
            .parquet(f"{SILVER}/batch_id={b}")
            .withColumn("batch_id", F.lit(b))
        )
        drop_ids = dups.filter(F.col("keep_batch") != b).select("listen_id")
        silver_rows = silver.count()
        dropped = silver.join(F.broadcast(drop_ids), "listen_id", "left_semi").count()
        kept = silver.join(F.broadcast(drop_ids), "listen_id", "left_anti")

        j1 = kept.join(
            tmap,
            (kept["artist_name"] == tmap["t_artist"])
            & kept[ID].eqNullSafe(tmap["t_id"])
            & kept["track_name"].eqNullSafe(tmap["t_track"]),
            "left",
        )
        j2 = j1.join(
            rmap,
            (j1["artist_name"] == rmap["r_artist"])
            & j1[ID].eqNullSafe(rmap["r_id"])
            & j1["release_name"].eqNullSafe(rmap["r_release"]),
            "left",
        )

        lag = F.datediff(F.to_date(F.lit(b)), F.col("listened_date"))
        client_key = F.sha2(
            F.concat_ws(
                "|",
                F.coalesce("submission_client", F.lit("")),
                F.coalesce("media_player", F.lit("")),
                F.coalesce("music_service", F.lit("")),
            ),
            256,
        )
        fact = j2.select(
            "listen_id",
            "batch_id",
            "listened_ts",
            "listened_date",
            "listened_hour",
            F.date_format("listened_date", "yyyyMMdd").cast("int").alias("date_key"),
            F.sha2(F.concat_ws("|", F.col("user_name"), F.lit(salt)), 256).alias("user_key"),
            client_key.alias("client_key"),
            "artist_key",
            "track_key",
            "release_key",
            lag.alias("arrival_lag_days"),
            (lag > BACKFILL_DAYS).alias("is_backfill"),
        )
        fact.write.mode("overwrite").partitionBy("batch_id").parquet(f"{GOLD}/fact_listens")

        w = spark.read.option("basePath", f"{GOLD}/fact_listens").parquet(
            f"{GOLD}/fact_listens/batch_id={b}"
        )
        stats = w.agg(
            F.count("*").alias("rows"),
            F.sum(F.col("artist_key").isNull().cast("int")).alias("no_artist"),
            F.sum(F.col("track_key").isNull().cast("int")).alias("no_track"),
            F.sum(F.col("release_key").isNull().cast("int")).alias("no_release"),
            F.sum(F.col("is_backfill").cast("int")).alias("backfill"),
        ).collect()[0]
        ok = stats["rows"] == silver_rows - dropped
        print(
            f"[{b}] silver={silver_rows:,} bỏ trùng={dropped:,} fact={stats['rows']:,} "
            f"khớp={ok} | key null: artist={stats['no_artist']} track={stats['no_track']} "
            f"release={stats['no_release']} | backfill={stats['backfill']:,} | {time.time() - t0:.1f} s"
        )


if __name__ == "__main__":
    main()