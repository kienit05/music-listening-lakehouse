import time

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.master("local[3]")
    .appName("fact_two_joins")
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ID = "lastfm_artist_mbid"
GOLD = "data/gold"

silver = spark.read.parquet("data/silver/listens/batch_id=2026-11-26").select(
    "listen_id", "artist_name", ID, "track_name", "release_name"
)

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

t0 = time.time()
j1 = silver.join(
    tmap,
    (silver["artist_name"] == tmap["t_artist"])
    & silver[ID].eqNullSafe(tmap["t_id"])
    & silver["track_name"].eqNullSafe(tmap["t_track"]),
    "left",
)
j2 = j1.join(
    rmap,
    (j1["artist_name"] == rmap["r_artist"])
    & j1[ID].eqNullSafe(rmap["r_id"])
    & j1["release_name"].eqNullSafe(rmap["r_release"]),
    "left",
)

row = j2.agg(
    F.count("*").alias("rows"),
    F.sum(F.col("artist_key").isNull().cast("int")).alias("no_artist_key"),
    F.sum(F.col("track_key").isNull().cast("int")).alias("no_track_key"),
    F.sum(F.col("release_key").isNull().cast("int")).alias("no_release_key"),
).collect()[0]

print(f"rows={row['rows']:,}  (phải = 11,010,244)")
print(f"thiếu artist_key={row['no_artist_key']:,} track_key={row['no_track_key']:,} release_key={row['no_release_key']:,}")
print(f"time: {time.time() - t0:.1f} s (một lượt quét)")