from pyspark.sql import SparkSession, functions as F

GOLD = "data/gold"

spark = (
    SparkSession.builder.master("local[3]")
    .appName("client_kinds")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

fact = spark.read.parquet(f"{GOLD}/fact_listens")
dim = spark.read.parquet(f"{GOLD}/dim_client").select(
    "client_key", F.coalesce("submission_client", F.lit("(null)")).alias("client")
)

per_key = fact.groupBy("client_key").agg(
    F.count("*").alias("listens"),
    F.sum(F.col("is_backfill").cast("int")).alias("backfill"),
)
by_client = (
    per_key.join(dim, "client_key")
    .groupBy("client")
    .agg(F.sum("listens").alias("listens"), F.sum("backfill").alias("backfill"))
    .cache()
)

total = by_client.agg(F.sum("listens")).collect()[0][0]
print(f"client riêng biệt: {by_client.count():,} | tổng lượt nghe: {total:,}")

top = (
    by_client.withColumn("pct_of_total", F.round(100 * F.col("listens") / total, 2))
    .withColumn("pct_backfill", F.round(100 * F.col("backfill") / F.col("listens"), 1))
    .orderBy(F.desc("listens"))
    .select("client", "listens", "pct_of_total", "pct_backfill")
)
top.show(40, truncate=False)

top40 = top.limit(40).agg(F.sum("pct_of_total")).collect()[0][0]
print(f"40 client lớn nhất chiếm {top40:.2f}% tổng lượt nghe")