"""Gold marts: mart_daily_listens và mart_top_artists.

Usage: python jobs/gold_marts.py
"""
import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

from transforms.checks import check_equal, enforce

GOLD = "data/gold"


def main():
    spark = (
        SparkSession.builder.master("local[3]")
        .appName("gold-marts")
        .config("spark.sql.shuffle.partitions", "24")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    fact = spark.read.parquet(f"{GOLD}/fact_listens")
    kind = spark.read.parquet(f"{GOLD}/dim_client").select("client_key", "client_kind")

    # --- mart 1: theo ngày và loại client ---
    per_user = (
        fact.join(F.broadcast(kind), "client_key")
        .groupBy("date_key", "client_kind", "user_key")
        .agg(
            F.count("*").alias("listens"),
            F.sum(F.col("is_backfill").cast("int")).alias("backfill_listens"),
        )
    )
    daily = per_user.groupBy("date_key", "client_kind").agg(
        F.sum("listens").alias("listens"),
        F.sum("backfill_listens").alias("backfill_listens"),
        F.count("*").alias("active_users"),
    )
    daily.write.mode("overwrite").parquet(f"{GOLD}/mart_daily_listens")

    # --- mart 2: top nghệ sĩ ---
    pairs = fact.groupBy("artist_key", "user_key").agg(F.count("*").alias("listens"))
    artists = pairs.groupBy("artist_key").agg(
        F.sum("listens").alias("listens"),
        F.count("*").alias("listeners"),
    )
    names = spark.read.parquet(f"{GOLD}/dim_artist").select(
        "artist_key", "artist_name", "key_source"
    )
    top = artists.join(names, "artist_key")
    top.write.mode("overwrite").parquet(f"{GOLD}/mart_top_artists")

    # --- kiểm tra ---
    # --- kiểm tra ---
    exp = fact.agg(
        F.count("*").alias("rows"),
        F.sum(F.col("is_backfill").cast("int")).alias("backfill"),
        F.countDistinct("artist_key").alias("artists"),
    ).collect()[0]

    d = spark.read.parquet(f"{GOLD}/mart_daily_listens")
    s = d.agg(F.sum("listens"), F.sum("backfill_listens"), F.count("*")).collect()[0]
    t = spark.read.parquet(f"{GOLD}/mart_top_artists")
    ts = t.agg(F.sum("listens"), F.count("*")).collect()[0]

    enforce(
        [
            check_equal("mart_daily: tổng listens = số dòng fact", s[0], exp["rows"]),
            check_equal("mart_daily: tổng backfill = backfill của fact", s[1], exp["backfill"]),
            check_equal("mart_top_artists: tổng listens = số dòng fact", ts[0], exp["rows"]),
            check_equal("mart_top_artists: số nghệ sĩ = số artist_key của fact", ts[1], exp["artists"]),
        ],
        label="gold_marts",
    )
    print(f"mart_daily_listens: {s[2]:,} dòng | mart_top_artists: {ts[1]:,} dòng")
    t.orderBy(F.desc("listeners")).select(
        "artist_name", "listeners", "listens", "key_source"
    ).show(10, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()