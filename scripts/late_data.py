from pyspark.sql import SparkSession, Window, functions as F

spark = (
    SparkSession.builder.master("local[3]")
    .appName("late_data")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

df = spark.read.parquet("data/silver/listens").select(
    "batch_id", "listened_ts", "submission_client"
)

# tuổi của listen so với ngày dump (ngày)
df = df.withColumn(
    "age_days", F.datediff(F.to_date("batch_id"), F.to_date("listened_ts"))
)

# importer = client import lịch sử (Last.fm importer, Archive Importer, script lastfm2listenbrainz)
df = df.withColumn(
    "source",
    F.when(
        F.lower(F.coalesce("submission_client", F.lit(""))).rlike("import|lastfm2listenbrainz"),
        "importer",
    ).otherwise("normal"),
)

df = df.withColumn(
    "bucket",
    F.when(F.col("age_days") <= 1, "1_<=1d")
    .when(F.col("age_days") <= 7, "2_2-7d")
    .when(F.col("age_days") <= 30, "3_8-30d")
    .when(F.col("age_days") <= 365, "4_31-365d")
    .otherwise("5_>365d"),
)

print("--- theo nguồn và độ tuổi ---")
t = df.groupBy("source", "bucket").count()
w = Window.partitionBy("source")
(
    t.withColumn("pct", F.round(100 * F.col("count") / F.sum("count").over(w), 3))
    .orderBy("source", "bucket")
    .show(20, truncate=False)
)

print("--- listen thường (không phải importer) cũ hơn 7 ngày, theo batch ---")
(
    df.filter("source = 'normal'")
    .groupBy("batch_id")
    .agg(
        F.count("*").alias("rows"),
        F.round(100 * F.avg((F.col("age_days") > 7).cast("int")), 3).alias("pct_older_7d"),
        F.min("listened_ts").alias("oldest_listen"),
    )
    .orderBy("batch_id")
    .show(truncate=False)
)