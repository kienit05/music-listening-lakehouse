import sys

sys.path.insert(0, ".")

from pyspark.sql import SparkSession, functions as F

from transforms.normalize import normalize_name

spark = (
    SparkSession.builder.master("local[3]")
    .appName("artist_resolution_coverage")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "24")
    .getOrCreate()
)

ID = "lastfm_artist_mbid"
df = spark.read.parquet("data/silver/listens").select("artist_name", ID)

# thu gọn trước: các cặp (tên, MBID) riêng biệt, rồi mới chuẩn hóa
pairs = (
    df.groupBy("artist_name", ID)
    .count()
    .withColumnRenamed("count", "listens")
    .withColumn("artist_norm", normalize_name("artist_name"))
    .cache()
)

with_id = pairs.filter(F.col(ID).isNotNull())
no_id = pairs.filter(F.col(ID).isNull())

# mỗi tên chuẩn hóa ứng với bao nhiêu MBID khác nhau
name_ids = with_id.groupBy("artist_norm").agg(F.countDistinct(ID).alias("n_ids"))
unambiguous = name_ids.filter("n_ids = 1").select("artist_norm")
ambiguous = name_ids.filter("n_ids > 1").select("artist_norm")


def total(d):
    return d.agg(F.sum("listens")).collect()[0][0] or 0


all_rows = total(pairs)
parts = {
    "1) có MBID sẵn": total(with_id),
    "2) mượn MBID (tên chỉ có 1 MBID)": total(no_id.join(unambiguous, "artist_norm", "left_semi")),
    "3) mơ hồ (tên có >1 MBID)": total(no_id.join(ambiguous, "artist_norm", "left_semi")),
    "4) chỉ có tên (chưa thấy MBID nào)": total(
        no_id.join(name_ids.select("artist_norm"), "artist_norm", "left_anti")
    ),
}

print(f"tổng listen: {all_rows}")
for k, v in parts.items():
    print(f"{k:40s}: {v:>12d}  {100 * v / all_rows:6.2f}%")
print("kiểm tra tổng:", sum(parts.values()) == all_rows)
