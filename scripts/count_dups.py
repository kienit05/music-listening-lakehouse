from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.master("local[3]")
    .appName("count_dups")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)

OUT = "data/_metrics/dups_cross_batch"

df = spark.read.parquet("data/silver/listens").select(
    "batch_id", "user_name", "listened_at", "recording_msid"
)
df = df.withColumn(
    "listen_id",
    F.sha2(F.concat_ws("|", "user_name", "listened_at", "recording_msid"), 256),
)

dups = (
    df.groupBy("listen_id")
    .agg(
        F.count("*").alias("n"),
        F.min("batch_id").alias("first_batch"),
        F.max("batch_id").alias("last_batch"),
        F.min("listened_at").alias("ts_min"),
        F.max("listened_at").alias("ts_max"),
    )
    .filter("n > 1")
)
dups.write.mode("overwrite").parquet(OUT)

d = spark.read.parquet(OUT)
print("--- số lần xuất hiện (n) ---")
d.groupBy("n").count().orderBy("n").show()

print("--- theo cặp batch ---")
(
    d.groupBy("first_batch", "last_batch")
    .agg(
        F.count("*").alias("dups"),
        F.from_unixtime(F.min("ts_min")).alias("earliest_listen"),
        F.from_unixtime(F.max("ts_max")).alias("latest_listen"),
    )
    .orderBy("first_batch", "last_batch")
    .show(truncate=False)
)