from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.master("local[3]")
    .appName("clients_check")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

df = spark.read.parquet("data/silver/listens").select(
    "batch_id", "listened_ts", "submission_client"
)
df = df.withColumn(
    "age_days", F.datediff(F.to_date("batch_id"), F.to_date("listened_ts"))
)
df = df.withColumn("client", F.coalesce("submission_client", F.lit("(null)")))
df = df.withColumn(
    "matched_as_importer",
    F.lower("client").rlike("import|lastfm2listenbrainz"),
)

(
    df.groupBy("client", "matched_as_importer")
    .agg(
        F.count("*").alias("rows"),
        F.round(100 * F.avg((F.col("age_days") > 365).cast("int")), 1).alias("pct_older_1y"),
    )
    .orderBy(F.desc("rows"))
    .show(25, truncate=False)
)