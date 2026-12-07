"""Profile a ListenBrainz dump: which fields exist and how often they have a value."""
import argparse
import glob
import json
import os
from collections import Counter


def walk(obj, prefix, counter):
    # go into nested dicts, count every leaf field that has a real value
    for key, value in obj.items():
        path = prefix + key
        if isinstance(value, dict):
            walk(value, path + ".", counter)
        elif value not in (None, "", []):
            counter[path] += 1


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("root", help="folder that contains the unpacked dump")
    parser.add_argument("--limit", type=int, default=0, help="stop after N lines (0 = all)")
    args = parser.parse_args()

    files = sorted(glob.glob(os.path.join(args.root, "**", "*.listens"), recursive=True))
    print(f"{len(files)} .listens files")
    for f in files[:10]:
        print(f"  {f}  {os.path.getsize(f) / 1e6:.1f} MB")

    counter, total, bad = Counter(), 0, 0
    for f in files:
        with open(f, encoding="utf-8") as fh:
            for line in fh:
                total += 1
                try:
                    walk(json.loads(line), "", counter)
                except json.JSONDecodeError:
                    bad += 1
                if args.limit and total >= args.limit:
                    break
        if args.limit and total >= args.limit:
            break

    print(f"\nlines read: {total:,} | malformed: {bad:,}\n")
    for path, n in counter.most_common():
        print(f"{n / total:7.2%}  {path}")


if __name__ == "__main__":
    main()