import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.master("local[3]")
    .appName("release_check")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

s = spark.read.parquet("data/silver/listens").select(
    "artist_name", "release_name", "release_mbid", "lastfm_release_mbid"
)

# gom lại rồi mới đếm, tránh quét 51 triệu dòng nhiều lần
c = (
    s.groupBy(
        F.col("release_name").isNull().alias("no_name"),
        F.col("release_mbid").isNull().alias("no_mbid"),
        F.col("lastfm_release_mbid").isNull().alias("no_lastfm_mbid"),
    )
    .count()
    .cache()
)
total = c.agg(F.sum("count")).collect()[0][0]
print(f"tổng dòng: {total:,}")
c.withColumn("pct", F.round(F.col("count") * 100 / total, 2)).orderBy(F.desc("count")).show(
    truncate=False
)

# mỗi release_mbid ứng với bao nhiêu tên album khác nhau, và ngược lại
pairs = (
    s.filter(F.col("release_mbid").isNotNull() & F.col("release_name").isNotNull())
    .select("release_mbid", "release_name")
    .distinct()
    .cache()
)
print(f"cặp (release_mbid, release_name) riêng biệt: {pairs.count():,}")
print(
    "release_mbid có >1 tên:",
    pairs.groupBy("release_mbid").count().filter("count > 1").count(),
)
print(
    "release_name có >1 release_mbid:",
    pairs.groupBy("release_name").count().filter("count > 1").count(),
)