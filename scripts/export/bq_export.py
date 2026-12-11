import os
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[3]")
         .config("spark.driver.memory", "2g")
         .config("spark.sql.shuffle.partitions", "24")
         .getOrCreate())
G, OUT = "data/gold", "data/export/full"
SKIP = {"artist_map", "track_map", "release_map", "fact_listens"}


def int_keys(df):
    """Đổi mọi cột *_key kiểu chuỗi sang INT64 bằng xxhash64."""
    for f in df.schema.fields:
        if f.name.endswith("_key") and f.dataType.simpleString() == "string":
            df = df.withColumn(f.name, F.xxhash64(f.name))
    return df


# 1) Dim và mart
for name in sorted(os.listdir(G)):
    if name in SKIP or not name.startswith(("dim_", "mart_")):
        continue
    df = spark.read.parquet(f"{G}/{name}")
    if "user_name" in df.columns:          # không đưa tên người dùng thô lên đám mây
        df = df.drop("user_name")
    n = df.count()
    print(f"\n== {name}: {n:,} dòng | cột: {df.columns}")
    pk = name.replace("dim_", "") + "_key"
    if name.startswith("dim_") and pk in df.columns \
            and dict(df.dtypes)[pk] == "string":
        d = df.select(F.xxhash64(pk)).distinct().count()
        print(f"   kiểm tra trùng số của {pk}: {n:,} khóa, {d:,} số khác nhau, trùng={n - d:,}")
    int_keys(df).coalesce(1).write.mode("overwrite").parquet(f"{OUT}/{name}")

# 2) Fact: mỗi batch một file, bỏ listen_id và date_key
base = f"{G}/fact_listens"
for part in sorted(p for p in os.listdir(base) if p.startswith("batch_id=")):
    b = part.split("=", 1)[1]
    df = (spark.read.option("basePath", base).parquet(f"{base}/{part}")
          .drop("listen_id", "date_key"))
    n = df.count()
    print(f"\n== fact batch {b}: {n:,} dòng")
    int_keys(df).coalesce(1).write.mode("overwrite").parquet(f"{OUT}/fact_{b}")