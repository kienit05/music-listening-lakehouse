"""Gold: artist_map và dim_artist, theo luật nhận diện nghệ sĩ của Phase 3.

Usage: python jobs/gold_dim_artist.py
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
        .appName("gold-dim-artist")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "24")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1) thu gọn: các cặp (tên, MBID) riêng biệt + số listen, rồi chuẩn hóa tên
    pairs = (
        spark.read.parquet(SILVER)
        .select("artist_name", ID)
        .groupBy("artist_name", ID)
        .count()
        .withColumnRenamed("count", "listens")
        .withColumn("artist_norm", normalize_name("artist_name"))
        .cache()
    )

    # 2) mỗi tên chuẩn hóa từng đi cùng bao nhiêu MBID khác nhau
    name_ids = (
        pairs.filter(F.col(ID).isNotNull())
        .groupBy("artist_norm")
        .agg(F.countDistinct(ID).alias("n_ids"), F.first(ID).alias("only_id"))
    )
    p = pairs.join(name_ids, "artist_norm", "left")

    # 3) luật nhận diện
    method = (
        F.when(F.col(ID).isNotNull(), "mbid")
        .when(F.col("n_ids") == 1, "borrowed_mbid")
        .when(F.col("n_ids") > 1, "ambiguous_name")
        .otherwise("name_only")
    )
    entity = (
        F.when(F.col(ID).isNotNull(), F.col(ID))
        .when(F.col("n_ids") == 1, F.col("only_id"))
        .otherwise(F.concat(F.lit("name:"), F.col("artist_norm")))
    )
    artist_map = (
        p.withColumn("resolution_method", method)
        .withColumn("artist_key", F.sha2(entity, 256))
        .select("artist_name", ID, "artist_norm", "artist_key",
                "resolution_method", "listens")
    )
    artist_map.write.mode("overwrite").parquet(f"{GOLD}/artist_map")

    # 4) dim_artist: một dòng cho mỗi artist_key
    m = spark.read.parquet(f"{GOLD}/artist_map")
    rank = (
        F.when(F.col("resolution_method") == "mbid", 1)
        .when(F.col("resolution_method") == "borrowed_mbid", 2)
        .when(F.col("resolution_method") == "ambiguous_name", 3)
        .otherwise(4)
    )
    dim = (
        m.withColumn("rank", rank)
        .groupBy("artist_key")
        .agg(
            F.max_by("artist_name", "listens").alias("artist_name"),
            F.max(ID).alias(ID),
            F.min("rank").alias("rank"),
            F.countDistinct("artist_name").alias("n_name_variants"),
        )
        .withColumn(
            "key_source",
            F.expr("element_at(array('mbid','borrowed_mbid','ambiguous_name','name_only'), rank)"),
        )
        .drop("rank")
    )
    dim.write.mode("overwrite").parquet(f"{GOLD}/dim_artist")

    # 5) kiểm tra
    total = m.agg(F.sum("listens")).collect()[0][0]
    print(f"tổng listen trong artist_map: {total}")
    (
        m.groupBy("resolution_method")
        .agg(F.sum("listens").alias("listens"))
        .withColumn("pct", F.round(100 * F.col("listens") / total, 2))
        .orderBy(F.desc("listens"))
        .show(truncate=False)
    )
    d = spark.read.parquet(f"{GOLD}/dim_artist")
    n = d.count()
    n_silver = spark.read.parquet(SILVER).count()
    enforce(
        [
            check_equal("tổng listens artist_map = số dòng Silver", total, n_silver),
            check_equal("artist_key duy nhất trong dim_artist", d.select("artist_key").distinct().count(), n),
            check_equal("artist_key null trong artist_map", m.filter(F.col("artist_key").isNull()).count(), 0),
        ],
        label="gold_dim_artist",
    )
    print(f"dim_artist: {n:,} dòng")
    d.groupBy("key_source").count().orderBy(F.desc("count")).show()
    spark.stop()


if __name__ == "__main__":
    main()