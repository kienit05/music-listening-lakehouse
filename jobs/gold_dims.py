"""Gold: dim_user, dim_client, dim_date.

Usage: python jobs/gold_dims.py
"""
import os
import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

SILVER = "data/silver/listens"
GOLD = "data/gold"


def check(spark, name, key):
    d = spark.read.parquet(f"{GOLD}/{name}")
    n = d.count()
    k = d.select(key).distinct().count()
    print(f"{name}: {n} dòng, {k} khóa riêng biệt, khóa duy nhất: {n == k}")


def main():
    salt = os.environ["USER_SALT"]  # thiếu biến -> báo lỗi ngay, không chạy tiếp
    spark = (
        SparkSession.builder.master("local[3]")
        .appName("gold-dims")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "24")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    silver = spark.read.parquet(SILVER)

    # --- dim_user: chỉ lưu khóa băm, không lưu user_name / user_id ---
    n_users_raw = silver.select("user_name").distinct().count()
    users = (
        silver.groupBy("user_name")
        .agg(
            F.min("listened_ts").alias("first_listen_ts"),
            F.max("listened_ts").alias("last_listen_ts"),
        )
        .withColumn(
            "user_key",
            F.sha2(F.concat_ws("|", F.col("user_name"), F.lit(salt)), 256),
        )
        .select("user_key", "first_listen_ts", "last_listen_ts")
    )
    users.write.mode("overwrite").parquet(f"{GOLD}/dim_user")

    # --- dim_client: mỗi tổ hợp client / media_player / music_service ---
    clients = (
        silver.select("submission_client", "media_player", "music_service")
        .distinct()
        .withColumn(
            "client_key",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.coalesce("submission_client", F.lit("")),
                    F.coalesce("media_player", F.lit("")),
                    F.coalesce("music_service", F.lit("")),
                ),
                256,
            ),
        )
    )
    seed = (
        spark.read.option("header", True)
        .csv("seeds/client_kind.csv")
        .withColumnRenamed("submission_client", "seed_client")
    )
    clients = (
        clients.withColumn("_client", F.coalesce("submission_client", F.lit("(null)")))
        .join(seed, F.col("_client") == F.col("seed_client"), "left")
        .withColumn("client_kind", F.coalesce("client_kind", F.lit("unclassified")))
        .drop("_client", "seed_client")
    )
    clients.write.mode("overwrite").parquet(f"{GOLD}/dim_client")

    # --- dim_date: lịch 2000-01-01 .. 2030-12-31 ---
    dates = (
        spark.sql(
            "SELECT explode(sequence(DATE'2000-01-01', DATE'2030-12-31', INTERVAL 1 DAY)) AS date"
        )
        .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("month", F.month("date"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn("day_of_week", F.dayofweek("date"))  # 1 = Chủ nhật ... 7 = Thứ bảy
        .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
    )
    dates.write.mode("overwrite").parquet(f"{GOLD}/dim_date")

    # --- kiểm tra ---
    print(f"số user_name riêng biệt trong Silver: {n_users_raw}")
    check(spark, "dim_user", "user_key")
    check(spark, "dim_client", "client_key")
    check(spark, "dim_date", "date_key")
    missing = (
        silver.select(F.col("listened_date").alias("date")).distinct()
        .join(dates.select("date"), "date", "left_anti")
        .count()
    )
    print(f"ngày trong Silver không có trong dim_date: {missing}")
    spark.stop()


if __name__ == "__main__":
    main()