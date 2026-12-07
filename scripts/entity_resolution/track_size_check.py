import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

from transforms.normalize import normalize_name

GOLD = "data/gold"
ID = "lastfm_artist_mbid"

spark = (
    SparkSession.builder.master("local[3]")
    .appName("track_size_check")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)

silver = spark.read.parquet("data/silver/listens").select("artist_name", ID, "track_name")
amap = (
    spark.read.parquet(f"{GOLD}/artist_map")
    .select("artist_name", ID, "artist_key")
    .withColumnRenamed("artist_name", "m_name")
    .withColumnRenamed(ID, "m_id")
)

# 1) bộ ba (tên nghệ sĩ, MBID, tên bài) riêng biệt + số listen
triples = (
    silver.groupBy("artist_name", ID, "track_name")
    .count()
    .withColumnRenamed("count", "listens")
)

# 2) gắn artist_key (so sánh MBID an toàn với NULL), chuẩn hóa tên bài
cond = (F.col("artist_name") == F.col("m_name")) & F.col(ID).eqNullSafe(F.col("m_id"))
j = (
    triples.join(amap, cond, "left")
    .drop("m_name", "m_id")
    .withColumn("track_norm", normalize_name("track_name"))
    .cache()
)

total = j.agg(F.sum("listens")).collect()[0][0]
no_key = j.filter(F.col("artist_key").isNull()).agg(F.sum("listens")).collect()[0][0] or 0
print(f"bộ ba riêng biệt: {j.count()}")
print(f"tổng listen sau join: {total}  (phải = 51522874) | thiếu artist_key: {no_key}")

raw_d = j.select("artist_key", "track_name").distinct().count()
norm_d = j.select("artist_key", "track_norm").distinct().count()
print(f"(artist_key, tên bài thô)      : {raw_d}")
print(f"(artist_key, tên bài chuẩn hóa): {norm_d}  (giảm {100 * (raw_d - norm_d) / raw_d:.2f}%)")

(
    j.groupBy("artist_key", "track_norm")
    .agg(
        F.count("*").alias("variants"),
        F.sum("listens").alias("listens"),
        F.slice(F.collect_list("track_name"), 1, 4).alias("examples"),
    )
    .filter("variants > 1")
    .orderBy(F.desc("variants"))
    .select("track_norm", "variants", "listens", "examples")
    .show(10, truncate=False)
)