import csv
import json
import subprocess
import sys

LOCAL = "data/export/local_counts.csv"
SQL = ("SELECT CAST(batch_id AS STRING) AS batch_id, COUNT(*) AS bq_rows "
       "FROM music.fact_listens GROUP BY batch_id")

with open(LOCAL, newline="") as f:
    local = {r["batch_id"]: int(r["local_rows"]) for r in csv.DictReader(f)}

out = subprocess.run(
    ["bq", "query", "--nouse_legacy_sql", "--format=json", SQL],
    capture_output=True, text=True, shell=True,
)
if out.returncode != 0:
    print(out.stderr)
    sys.exit(1)

# bq có thể in cảnh báo trước JSON, nên lấy từ ký tự '[' đầu tiên
bq = {r["batch_id"]: int(r["bq_rows"])
      for r in json.loads(out.stdout[out.stdout.index("["):])}

print(f"{'batch_id':<12}{'local':>14}{'bigquery':>14}{'lệch':>10}")
bad = 0
for b in sorted(set(local) | set(bq)):
    l, q = local.get(b, 0), bq.get(b, 0)
    diff = q - l
    bad += diff != 0
    print(f"{b:<12}{l:>14,}{q:>14,}{diff:>10,}")

print("\nKẾT QUẢ:", "KHỚP" if bad == 0 else f"{bad} batch bị lệch")
sys.exit(1 if bad else 0)