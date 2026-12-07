import time
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("fact_join_cost")
    .master("local[3]")
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

silver = spark.read.parquet("data/silver/listens/batch_id=2026-11-26")
amap = spark.read.parquet("data/gold/artist_map")

print("artist_map columns:", amap.columns)
print("silver rows:", silver.count())

keys = ["artist_name", "lastfm_artist_mbid"]
n_map = amap.count()
n_uniq = amap.select(*keys).distinct().count()
print(f"artist_map rows={n_map:,} unique join keys={n_uniq:,}")

m = amap.select(
    F.col("artist_name").alias("m_name"),
    F.col("lastfm_artist_mbid").alias("m_mbid"),
    "artist_key",
)

t0 = time.time()
joined = silver.join(
    m,
    silver["artist_name"].eqNullSafe(m["m_name"])
    & silver["lastfm_artist_mbid"].eqNullSafe(m["m_mbid"]),
    "left",
)
rows = joined.count()
missing = joined.filter(F.col("artist_key").isNull()).count()
print(f"joined rows={rows:,} missing artist_key={missing:,}")
print(f"time: {time.time() - t0:.1f} s")