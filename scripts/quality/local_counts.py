import csv
import os
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[3]")
         .config("spark.driver.memory", "2g")
         .getOrCreate())

BASE = "data/gold/fact_listens"
OUT = "data/export/local_counts.csv"

rows = []
for part in sorted(p for p in os.listdir(BASE) if p.startswith("batch_id=")):
    b = part.split("=", 1)[1]
    n = spark.read.parquet(f"{BASE}/{part}").count()
    rows.append((b, n))
    print(f"{b}: {n:,}")

print(f"Tổng: {sum(n for _, n in rows):,}")

with open(OUT, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["batch_id", "local_rows"])
    w.writerows(rows)
print(f"Đã ghi {OUT}")