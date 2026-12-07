import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

from transforms.normalize import normalize_name

spark = (
    SparkSession.builder.master("local[3]")
    .appName("artist_dictionary")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)

# 1) mỗi tên riêng biệt + số lượt nghe của nó (gộp toàn bộ 3 batch)
names = (
    spark.read.parquet("data/silver/listens")
    .select("artist_name")
    .groupBy("artist_name")
    .count()
    .withColumnRenamed("count", "listens")
)

# 2) chuẩn hóa trên danh sách riêng biệt (nhỏ), rồi lưu lại
names = names.withColumn("artist_norm", normalize_name("artist_name"))
names.write.mode("overwrite").parquet("data/silver/artist_dict")

d = spark.read.parquet("data/silver/artist_dict")
raw_d = d.count()
norm_d = d.select("artist_norm").distinct().count()
print(f"distinct raw names        : {raw_d}")
print(f"distinct normalized names : {norm_d}  (giảm {100 * (raw_d - norm_d) / raw_d:.2f}%)")

# 3) những tên chuẩn hóa có nhiều cách viết nhất
variants = (
    d.groupBy("artist_norm")
    .agg(
        F.count("*").alias("variants"),
        F.sum("listens").alias("listens"),
        F.slice(F.collect_list("artist_name"), 1, 5).alias("examples"),
    )
    .filter("variants > 1")
)
agg = variants.agg(F.count("*"), F.sum("listens")).collect()[0]
print(f"normalized names with >1 variant: {agg[0]}, covering {agg[1]} listens")
variants.orderBy(F.desc("variants")).show(15, truncate=False)
