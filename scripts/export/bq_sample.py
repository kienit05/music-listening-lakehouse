from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[3]")
         .config("spark.driver.memory", "2g")
         .config("spark.sql.shuffle.partitions", "24")
         .getOrCreate())
G = "data/gold"
OUT = "data/export"

# 1) Kiểm tra trùng số khi đổi track_key sang INT64
t = spark.read.parquet(f"{G}/dim_track").select("track_key")
n = t.count()
d = t.select(F.xxhash64("track_key").alias("h")).distinct().count()
print(f"dim_track: {n:,} dòng, {d:,} số khác nhau, trùng={n - d:,}")

# 2) Mẫu fact: 500k dòng của 1 batch, khóa đổi sang INT64, bỏ listen_id và date_key
fact = spark.read.parquet(f"{G}/fact_listens")
b = fact.select("batch_id").limit(1).collect()[0][0]
sample = (fact.filter(F.col("batch_id") == b).limit(500_000)
    .select("batch_id", "listened_ts", "listened_date", "listened_hour",
            *[F.xxhash64(c).alias(c) for c in
              ["user_key", "client_key", "artist_key", "track_key", "release_key"]],
            "arrival_lag_days", "is_backfill"))
sample.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/fact_sample")

# 3) dim_client nhỏ, cùng cách đổi khóa
(spark.read.parquet(f"{G}/dim_client")
    .withColumn("client_key", F.xxhash64("client_key"))
    .coalesce(1).write.mode("overwrite").parquet(f"{OUT}/dim_client"))
print("batch mẫu:", b)