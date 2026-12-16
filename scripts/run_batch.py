"""Chạy toàn bộ pipeline trong container cho một batch; dừng ngay khi một bước lỗi.

Usage:
    python scripts/run_batch.py --date 2026-11-25
    python scripts/run_batch.py --date 2026-11-25 --from silver   # chạy tiếp từ bước silver
    python scripts/run_batch.py --date 2026-11-25 --only integrity
    python scripts/run_batch.py --date 2026-11-25 --list          # chỉ in các bước, không chạy
"""
import argparse
import subprocess
import sys
import time


def build_steps(date):
    """Danh sách (tên bước, lệnh) theo đúng thứ tự phụ thuộc."""
    py = sys.executable
    return [
        ("download", [py, "ingest/download.py", "--date", date]),
        ("bronze", [py, "ingest/split_bronze.py", "--date", date]),
        ("silver", [py, "jobs/silver.py", "--date", date]),
        ("dim_artist", [py, "jobs/gold_dim_artist.py"]),
        ("dim_track", [py, "jobs/gold_dim_track.py"]),
        ("dim_release", [py, "jobs/gold_dim_release.py"]),
        ("dims", [py, "jobs/gold_dims.py"]),
        ("fact", [py, "jobs/gold_fact_listens.py", "--date", date]),
        ("marts", [py, "jobs/gold_marts.py"]),
        ("integrity", [py, "scripts/quality/gold_integrity.py"]),
        ("export", [py, "scripts/export/bq_export.py"]),
        ("local_counts", [py, "scripts/quality/local_counts.py"]),
    ]


def select_steps(steps, start=None, only=None):
    names = [name for name, _ in steps]
    for wanted in (start, only):
        if wanted is not None and wanted not in names:
            raise SystemExit(f"Không có bước '{wanted}'. Các bước: {', '.join(names)}")
    if only:
        return [s for s in steps if s[0] == only]
    if start:
        return steps[names.index(start):]
    return steps


def run(steps):
    total = time.time()
    for i, (name, cmd) in enumerate(steps, 1):
        print(f"\n=== [{i}/{len(steps)}] {name}: {' '.join(cmd[1:])}", flush=True)
        t0 = time.time()
        code = subprocess.run(cmd).returncode
        secs = time.time() - t0
        if code != 0:
            print(f"=== {name}: LỖI (mã {code}) sau {secs:.0f} s", flush=True)
            print(f"Dừng pipeline. Sửa lỗi rồi chạy lại từ bước này: --from {name}")
            sys.exit(code)
        print(f"=== {name}: xong sau {secs:.0f} s", flush=True)
    print(f"\nTất cả {len(steps)} bước đạt, tổng {(time.time() - total) / 60:.1f} phút.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--from", dest="start", help="chạy tiếp từ bước này")
    parser.add_argument("--only", help="chỉ chạy đúng một bước")
    parser.add_argument("--list", action="store_true", help="chỉ in các bước")
    args = parser.parse_args()

    steps = select_steps(build_steps(args.date), start=args.start, only=args.only)
    if args.list:
        for i, (name, cmd) in enumerate(steps, 1):
            print(f"{i:2d}. {name:13s} {' '.join(cmd[1:])}")
        return
    run(steps)


if __name__ == "__main__":
    main()