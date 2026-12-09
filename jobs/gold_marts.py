"""Gold marts: mart_daily_listens và mart_top_artists.

Usage: python jobs/gold_marts.py
"""
import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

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
    d = spark.read.parquet(f"{GOLD}/mart_daily_listens")
    s = d.agg(F.sum("listens"), F.sum("backfill_listens"), F.count("*")).collect()[0]
    print(f"mart_daily_listens: {s[2]:,} dòng")
    print(f"  tổng listens  = {s[0]:,}  (phải = 51,206,203)")
    print(f"  tổng backfill = {s[1]:,}  (phải = 45,972,904)")

    t = spark.read.parquet(f"{GOLD}/mart_top_artists")
    s = t.agg(F.sum("listens"), F.count("*")).collect()[0]
    print(f"mart_top_artists: {s[1]:,} dòng (phải = 1,097,304), tổng listens = {s[0]:,}")
    t.orderBy(F.desc("listeners")).select(
        "artist_name", "listeners", "listens", "key_source"
    ).show(10, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()