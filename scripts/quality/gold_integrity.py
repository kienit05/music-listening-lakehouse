import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

GOLD = "data/gold"

spark = (
    SparkSession.builder.master("local[3]")
    .appName("gold_integrity")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

fact = spark.read.parquet(f"{GOLD}/fact_listens")
fks = [
    ("user_key", "dim_user"),
    ("client_key", "dim_client"),
    ("artist_key", "dim_artist"),
    ("track_key", "dim_track"),
    ("release_key", "dim_release"),
    ("date_key", "dim_date"),
]

# 1) số dòng và số khóa null, gom vào một lượt quét
agg = [F.count("*").alias("rows")] + [
    F.sum(F.col(fk).isNull().cast("int")).alias(fk) for fk, _ in fks
]
r = fact.agg(*agg).collect()[0]
print(f"fact rows: {r['rows']:,}  (kỳ vọng 51,206,203)")
print("key null :", {fk: r[fk] for fk, _ in fks}, " (phải toàn 0)")

# 2) khóa không khớp: khóa có trong fact nhưng không có trong dim
for fk, dim in fks:
    keys = fact.select(fk).distinct()
    d = spark.read.parquet(f"{GOLD}/{dim}").select(F.col(fk).alias("_pk"))
    orphan = keys.join(d, keys[fk] == d["_pk"], "left_anti").count()
    print(f"{fk:12s} khóa riêng biệt={keys.count():>9,}  khóa không khớp={orphan}")

# 3) listen_id không được trùng trong toàn bộ fact (có thể mất vài phút)
dup = fact.groupBy("listen_id").count().filter("count > 1").count()
print(f"listen_id trùng trong fact: {dup}  (phải = 0)")