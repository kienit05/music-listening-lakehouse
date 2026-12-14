"""Gold: track_map và dim_track (khóa = artist_key + tên bài chuẩn hóa).

Usage: python jobs/gold_dim_track.py
"""
import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

from transforms.normalize import normalize_name

from transforms.checks import check_equal, enforce

SILVER = "data/silver/listens"
GOLD = "data/gold"
ID = "lastfm_artist_mbid"


def main():
    spark = (
        SparkSession.builder.master("local[3]")
        .appName("gold-dim-track")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "24")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    triples = (
        spark.read.parquet(SILVER)
        .select("artist_name", ID, "track_name")
        .groupBy("artist_name", ID, "track_name")
        .count()
        .withColumnRenamed("count", "listens")
    )
    amap = spark.read.parquet(f"{GOLD}/artist_map").select(
        F.col("artist_name").alias("m_name"),
        F.col(ID).alias("m_id"),
        "artist_key",
    )
    cond = (F.col("artist_name") == F.col("m_name")) & F.col(ID).eqNullSafe(F.col("m_id"))

    track_map = (
        triples.join(amap, cond, "left")
        .drop("m_name", "m_id")
        .withColumn("track_norm", normalize_name("track_name"))
        .withColumn(
            "track_key",
            F.sha2(F.concat_ws("|", F.col("artist_key"), F.col("track_norm")), 256),
        )
    )
    track_map.write.mode("overwrite").parquet(f"{GOLD}/track_map")

    tm = spark.read.parquet(f"{GOLD}/track_map")
    dim_track = tm.groupBy("track_key", "artist_key").agg(
        F.max_by("track_name", "listens").alias("track_name"),
        F.count("*").alias("n_name_variants"),
        F.sum("listens").alias("listens"),
    )
    dim_track.write.mode("overwrite").parquet(f"{GOLD}/dim_track")

    d = spark.read.parquet(f"{GOLD}/dim_track")
    n = d.count()
    n_silver = spark.read.parquet(SILVER).count()

    enforce(
        [
            check_equal("track_key duy nhất trong dim_track", d.select("track_key").distinct().count(), n),
            check_equal("tổng listens dim_track = số dòng Silver", d.agg(F.sum("listens")).collect()[0][0], n_silver),
            check_equal("tổng listens track_map = số dòng Silver", tm.agg(F.sum("listens")).collect()[0][0], n_silver),
            check_equal("track_key null trong track_map", tm.filter(F.col("track_key").isNull()).count(), 0),
        ],
        label="gold_dim_track",
    )
    print(f"dim_track rows : {n:,}  |  track_map rows : {tm.count():,}")


if __name__ == "__main__":
    main()