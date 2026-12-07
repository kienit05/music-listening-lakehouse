from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.master("local[3]")
    .appName("diagnose_dups")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)

# 316k khóa trùng của cặp 25 -> 26
keys = (
    spark.read.parquet("data/_metrics/dups_cross_batch")
    .filter("first_batch = '2026-11-25' AND last_batch = '2026-11-26'")
    .select("listen_id")
)

s = spark.read.parquet("data/silver/listens").filter("batch_id = '2026-11-26'")
s = s.withColumn(
    "listen_id",
    F.sha2(F.concat_ws("|", "user_name", "listened_at", "recording_msid"), 256),
)

j = s.join(F.broadcast(keys), "listen_id").cache()
print("rows:", j.count())

print("--- top user ---")
j.groupBy("user_name").count().orderBy(F.desc("count")).show(10, truncate=False)

print("--- top client ---")
j.groupBy("submission_client").count().orderBy(F.desc("count")).show(10, truncate=False)

print("--- theo năm listen ---")
j.groupBy(F.year("listened_ts").alias("year")).count().orderBy("year").show(30)

print("--- listen trong 24h trước ngày 25/11 ---")
j.filter("listened_ts >= timestamp'2026-11-24 00:00:00'").agg(F.count("*")).show()