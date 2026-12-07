import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

from transforms.normalize import normalize_name

spark = (
    SparkSession.builder.master("local[3]")
    .appName("artist_borrow_precision")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)

ID = "lastfm_artist_mbid"
df = (
    spark.read.parquet("data/silver/listens")
    .select("batch_id", "artist_name", ID)
    .filter(F.col(ID).isNotNull())
)


def pairs(d):
    return (
        d.groupBy("artist_name", ID)
        .count()
        .withColumnRenamed("count", "listens")
        .withColumn("artist_norm", normalize_name("artist_name"))
    )


# train: batch 25 + 26 | test: batch 27 (ta biết MBID thật của từng dòng test)
train = pairs(df.filter(F.col("batch_id").isin("2026-11-25", "2026-11-26")))
test = pairs(df.filter(F.col("batch_id") == "2026-11-27")).cache()

# bảng tên chuẩn hóa -> MBID, chỉ từ train
mapping = train.groupBy("artist_norm").agg(
    F.countDistinct(ID).alias("n_ids"),
    F.first(ID).alias("mapped_id"),
)

j = test.join(mapping, "artist_norm", "left").cache()


def s(cond=None):
    d = j if cond is None else j.filter(cond)
    return d.agg(F.sum("listens")).collect()[0][0] or 0


total = s()
unseen = s("n_ids IS NULL")
ambiguous = s("n_ids > 1")
unique = s("n_ids = 1")
correct = s(f"n_ids = 1 AND mapped_id = {ID}")
wrong = unique - correct

print(f"listen test (batch 27, có MBID thật)   : {total}")
print(f"  tên chưa thấy ở train (không mượn)   : {unseen}  {100 * unseen / total:6.2f}%")
print(f"  tên mơ hồ ở train (>1 MBID)          : {ambiguous}  {100 * ambiguous / total:6.2f}%")
print(f"  tên có đúng 1 MBID ở train (mượn)    : {unique}  {100 * unique / total:6.2f}%")
print(f"    mượn đúng                          : {correct}")
print(f"    mượn sai                           : {wrong}")
print(f"    độ chính xác khi mượn              : {100 * correct / unique:.3f}%")
print("kiểm tra tổng:", unseen + ambiguous + unique == total)

print("--- các ca mượn sai nhiều listen nhất ---")
(
    j.filter(f"n_ids = 1 AND mapped_id != {ID}")
    .select("artist_name", "artist_norm", "mapped_id", ID, "listens")
    .orderBy(F.desc("listens"))
    .show(10, truncate=False)
)
