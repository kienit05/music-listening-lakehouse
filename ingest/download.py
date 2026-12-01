"""Download one ListenBrainz incremental listens dump into Bronze.

Usage: python ingest/download.py --date 2026-11-25
"""
import argparse
import hashlib
import re
from pathlib import Path

import requests

MIRROR = "https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/"
BRONZE_DUMPS = Path("data/bronze/dumps")
MIN_REAL_SIZE = 1_000_000  # dumps smaller than 1 MB are the empty twin


def find_dump(date_compact):
    """Return (folder, file_name, size) of the non-empty dump for one date."""
    index = requests.get(MIRROR, timeout=30)
    index.raise_for_status()
    folders = sorted(set(re.findall(
        rf"listenbrainz-dump-\d+-{date_compact}-\d{{6}}-incremental/", index.text)))
    if not folders:
        raise SystemExit(f"No dump folder for {date_compact} on the mirror")

    best = None
    for folder in folders:
        name = folder.rstrip("/").replace("listenbrainz-dump-", "listenbrainz-listens-dump-") + ".tar.zst"
        head = requests.head(MIRROR + folder + name, timeout=30, allow_redirects=True)
        size = int(head.headers.get("Content-Length", 0))
        print(f"  candidate {name}: {size / 1e6:,.1f} MB")
        if size > MIN_REAL_SIZE and (best is None or size > best[2]):
            best = (folder, name, size)

    if best is None:
        raise SystemExit(f"All dumps for {date_compact} are empty")
    return best


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="dump date, e.g. 2026-11-25")
    args = parser.parse_args()

    batch_id = args.date
    folder, name, size = find_dump(batch_id.replace("-", ""))
    url = MIRROR + folder + name

    expected = requests.get(url + ".sha256", timeout=30).text.split()[0]
    target_dir = BRONZE_DUMPS / f"batch_id={batch_id}"
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / name

    # idempotent: skip if the file is already here and the hash matches
    if target.exists() and sha256_of(target) == expected:
        print(f"SKIP {target} already downloaded, sha256 OK")
        return

    part = target.with_suffix(target.suffix + ".part")
    h = hashlib.sha256()
    done = 0
    with requests.get(url, stream=True, timeout=60) as r:
        r.raise_for_status()
        with open(part, "wb") as f:
            for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                f.write(chunk)
                h.update(chunk)
                done += len(chunk)
                print(f"\r  {done / 1e6:,.0f} / {size / 1e6:,.0f} MB", end="")
    print()

    if h.hexdigest() != expected:
        part.unlink()
        raise SystemExit("sha256 mismatch, download deleted, try again")

    part.rename(target)  # only a complete, verified file gets the real name
    (target_dir / (name + ".sha256")).write_text(expected + "\n")
    print(f"OK {target}")


if __name__ == "__main__":
    main()