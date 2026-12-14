"""Gold: release_map và dim_release (khóa = artist_key + tên album chuẩn hóa).

Usage: python jobs/gold_dim_release.py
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
        .appName("gold-dim-release")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "24")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    triples = (
        spark.read.parquet(SILVER)
        .select("artist_name", ID, "release_name")
        .groupBy("artist_name", ID, "release_name")
        .count()
        .withColumnRenamed("count", "listens")
    )
    amap = spark.read.parquet(f"{GOLD}/artist_map").select(
        F.col("artist_name").alias("m_name"),
        F.col(ID).alias("m_id"),
        "artist_key",
    )
    cond = (F.col("artist_name") == F.col("m_name")) & F.col(ID).eqNullSafe(F.col("m_id"))

    release_norm = normalize_name("release_name")
    no_release = F.col("release_name").isNull() | (F.trim(F.col("release_name")) == "")
    release_map = (
        triples.join(amap, cond, "left")
        .drop("m_name", "m_id")
        .withColumn("release_norm", F.when(no_release, F.lit(None)).otherwise(release_norm))
        .withColumn(
            "release_key",
            F.when(F.col("release_norm").isNull(), F.sha2(F.lit("unknown_release"), 256))
            .otherwise(F.sha2(F.concat_ws("|", F.col("artist_key"), F.col("release_norm")), 256)),
        )
    )
    release_map.write.mode("overwrite").parquet(f"{GOLD}/release_map")

    rm = spark.read.parquet(f"{GOLD}/release_map")
    dim_release = rm.groupBy("release_key").agg(
        F.first("artist_key").alias("artist_key"),
        F.max_by("release_name", "listens").alias("release_name"),
        F.count("*").alias("n_name_variants"),
        F.sum("listens").alias("listens"),
    )
    dim_release.write.mode("overwrite").parquet(f"{GOLD}/dim_release")

    d = spark.read.parquet(f"{GOLD}/dim_release")
    n = d.count()
    n_silver = spark.read.parquet(SILVER).count()
    unknown = rm.filter(F.col("release_norm").isNull()).agg(F.sum("listens")).collect()[0][0]

    enforce(
        [
            check_equal("release_key duy nhất trong dim_release", d.select("release_key").distinct().count(), n),
            check_equal("tổng listens dim_release = số dòng Silver", d.agg(F.sum("listens")).collect()[0][0], n_silver),
            check_equal("tổng listens release_map = số dòng Silver", rm.agg(F.sum("listens")).collect()[0][0], n_silver),
            check_equal("release_key null trong release_map", rm.filter(F.col("release_key").isNull()).count(), 0),
        ],
        label="gold_dim_release",
    )
    print(f"dim_release rows : {n:,}  |  release_map rows : {rm.count():,}")
    print(f"listens không có album: {unknown:,}")


if __name__ == "__main__":
    main()