import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

from transforms.normalize import normalize_name

spark = (
    SparkSession.builder.master("local[3]")
    .appName("artist_id_check")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)

df = spark.read.parquet("data/silver/listens").select(
    "artist_name", "lastfm_artist_mbid", "spotify_artist_ids"
)
# Spotify: chỉ tin ID khi mảng đúng 1 phần tử
# Spotify: chỉ tin ID khi mảng đúng 1 phần tử, và bóc ID 22 ký tự khỏi URL
sid = F.regexp_extract(F.col("spotify_artist_ids")[0], r"([A-Za-z0-9]{22})$", 1)
df = df.withColumn(
    "spotify_id",
    F.when((F.size("spotify_artist_ids") == 1) & (sid != ""), sid),
)


def analyze(df, id_col):
    print(f"\n===== {id_col} =====")
    pairs = (
        df.filter(F.col(id_col).isNotNull())
        .groupBy("artist_name", id_col)
        .count()
        .withColumnRenamed("count", "listens")
        .withColumn("artist_norm", normalize_name("artist_name"))
        .cache()
    )
    total = pairs.agg(F.sum("listens")).collect()[0][0]
    print(f"listens có ID: {total}")
    print(
        "distinct ids:", pairs.select(id_col).distinct().count(),
        "| raw names:", pairs.select("artist_name").distinct().count(),
        "| normalized names:", pairs.select("artist_norm").distinct().count(),
    )

    # A) cùng ID nhưng nhiều tên chuẩn hóa  -> chuẩn hóa còn thiếu
    by_id = (
        pairs.groupBy(id_col)
        .agg(
            F.countDistinct("artist_norm").alias("norms"),
            F.sum("listens").alias("listens"),
            F.slice(F.collect_set("artist_norm"), 1, 4).alias("examples"),
        )
        .filter("norms > 1")
    )
    a = by_id.agg(F.count("*"), F.sum("listens")).collect()[0]
    print(f"[A] ID có >1 tên chuẩn hóa: {a[0]} ID, {a[1]} listens")
    by_id.orderBy(F.desc("listens")).show(10, truncate=False)

    # B) cùng tên chuẩn hóa nhưng nhiều ID -> trùng tên hoặc ID nhiễu
    by_norm = (
        pairs.groupBy("artist_norm")
        .agg(
            F.countDistinct(id_col).alias("ids"),
            F.sum("listens").alias("listens"),
            F.slice(F.collect_set(id_col), 1, 3).alias("examples"),
        )
        .filter("ids > 1")
    )
    b = by_norm.agg(F.count("*"), F.sum("listens")).collect()[0]
    print(f"[B] tên chuẩn hóa có >1 ID: {b[0]} tên, {b[1]} listens")
    by_norm.orderBy(F.desc("listens")).show(10, truncate=False)
    pairs.unpersist()

analyze(df, "lastfm_artist_mbid")
analyze(df, "spotify_id")