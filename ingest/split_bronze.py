"""Stream a Bronze .tar.zst dump into many small .json.gz files for Spark.

Usage: python ingest/split_bronze.py --date 2026-11-25
"""
import argparse
import gzip
import json
import shutil
import tarfile
import time
from datetime import datetime, timezone
from pathlib import Path

import zstandard

DUMPS = Path("data/bronze/dumps")
LISTENS = Path("data/bronze/listens")
MANIFEST = Path("data/bronze/_manifest.jsonl")
LINES_PER_PART = 1_000_000


def open_part(folder, number):
    # compresslevel=1: much faster than the default 9, file is a bit bigger
    return gzip.open(folder / f"part-{number:04d}.json.gz", "wb", compresslevel=1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="batch id, e.g. 2026-11-25")
    args = parser.parse_args()
    batch_id = args.date

    dumps = list((DUMPS / f"batch_id={batch_id}").glob("*.tar.zst"))
    if len(dumps) != 1:
        raise SystemExit(f"Expected 1 dump for {batch_id}, found {len(dumps)}. Run download.py first.")
    dump = dumps[0]

    final_dir = LISTENS / f"batch_id={batch_id}"
    if (final_dir / "_SUCCESS").exists():
        print(f"SKIP {final_dir} already split")
        return

    # write into a temp folder first; rename only when everything is done
    tmp_dir = LISTENS / f"_tmp_batch_id={batch_id}"
    shutil.rmtree(tmp_dir, ignore_errors=True)
    tmp_dir.mkdir(parents=True)

    meta, listens, parts, out = {}, 0, 0, None
    started = time.time()

    with open(dump, "rb") as raw:
        stream = zstandard.ZstdDecompressor().stream_reader(raw)
        # mode "r|" = read the tar as a stream, never unpack to disk
        with tarfile.open(fileobj=stream, mode="r|") as tar:
            for member in tar:
                name = member.name.rsplit("/", 1)[-1]
                if name in ("START_TIMESTAMP", "END_TIMESTAMP"):
                    meta[name.lower()] = tar.extractfile(member).read().decode().strip()
                elif name.endswith(".listens"):
                    for line in tar.extractfile(member):
                        if listens % LINES_PER_PART == 0:
                            if out:
                                out.close()
                            out = open_part(tmp_dir, parts)
                            parts += 1
                        out.write(line)
                        listens += 1
                        if listens % 1_000_000 == 0:
                            print(f"\r  {listens:,} lines, {parts} parts", end="")
    if out:
        out.close()
    print()

    if listens == 0:
        shutil.rmtree(tmp_dir)
        raise SystemExit("No listens found in the dump")

    info = {
        "batch_id": batch_id,
        "dump_file": dump.name,
        "dump_bytes": dump.stat().st_size,
        "sha256": Path(str(dump) + ".sha256").read_text().split()[0],
        "listens": listens,
        "parts": parts,
        "start_timestamp": meta.get("start_timestamp"),
        "end_timestamp": meta.get("end_timestamp"),
        "split_seconds": round(time.time() - started, 1),
        "split_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    (tmp_dir / "_batch.json").write_text(json.dumps(info, indent=2))

    shutil.rmtree(final_dir, ignore_errors=True)  # remove a half-finished old run
    tmp_dir.rename(final_dir)
    (final_dir / "_SUCCESS").touch()

    with open(MANIFEST, "a") as m:
        m.write(json.dumps(info) + "\n")
    print(f"OK {final_dir}: {listens:,} listens in {parts} parts, {info['split_seconds']} s")


if __name__ == "__main__":
    main()