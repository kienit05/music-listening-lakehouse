"""Read one Bronze batch with the explicit schema and print basic checks.

Usage: python scripts/profiling/explore_bronze.py 2026-11-26
"""
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, ".")  # so we can import schemas/ from /app
from schemas.listen_schema import LISTEN_SCHEMA

batch_id = sys.argv[1]
spark = (SparkSession.builder
         .master("local[*]")
         .appName("explore-bronze")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

started = time.time()
df = (spark.read
      .schema(LISTEN_SCHEMA)
      .option("mode", "PERMISSIVE")
      .option("columnNameOfCorruptRecord", "_corrupt")
      .option("basePath", "data/bronze/listens")  # keeps batch_id as a column
      .json(f"data/bronze/listens/batch_id={batch_id}"))

df.printSchema()

# one pass over the data: all numbers in a single aggregation
stats = df.agg(
    F.count("*").alias("rows"),
    F.sum(F.col("_corrupt").isNotNull().cast("int")).alias("corrupt"),
    F.sum(F.col("user_name").isNull().cast("int")).alias("no_user"),
    F.sum(F.col("track_metadata.artist_name").isNull().cast("int")).alias("no_artist"),
    F.sum(F.col("track_metadata.track_name").isNull().cast("int")).alias("no_track"),
    F.min(F.timestamp_seconds("timestamp")).alias("first_listen"),
    F.max(F.timestamp_seconds("timestamp")).alias("last_listen"),
).collect()[0]

for key, value in stats.asDict().items():
    print(f"{key:>14}: {value}")
print(f"{'seconds':>14}: {time.time() - started:.1f}")

df.select(
    "user_name",
    F.timestamp_seconds("timestamp").alias("listened_ts"),
    "track_metadata.artist_name",
    "track_metadata.track_name",
    "track_metadata.additional_info.music_service",
    "batch_id",
).show(5, truncate=40)

spark.stop()