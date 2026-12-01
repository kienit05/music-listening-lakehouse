"""Count the JSON value types of every field, to design a safe Spark schema."""
import argparse
import glob
import json
import os
from collections import Counter, defaultdict


def type_name(value):
    # lists: also show the type of the first element, e.g. list[str]
    if isinstance(value, list):
        return f"list[{type(value[0]).__name__}]" if value else "list[empty]"
    return type(value).__name__


def walk(obj, prefix, out):
    for key, value in obj.items():
        path = prefix + key
        if isinstance(value, dict):
            walk(value, path + ".", out)
        elif value is not None:
            out[path][type_name(value)] += 1


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("root")
    parser.add_argument("--limit", type=int, default=500000)
    args = parser.parse_args()

    files = sorted(glob.glob(os.path.join(args.root, "**", "*.listens"), recursive=True))
    types, total = defaultdict(Counter), 0
    for f in files:
        with open(f, encoding="utf-8") as fh:
            for line in fh:
                try:
                    walk(json.loads(line), "", types)
                except json.JSONDecodeError:
                    pass
                total += 1
                if total >= args.limit:
                    break
        if total >= args.limit:
            break

    print(f"lines read: {total:,}\n")
    # most common fields first; MIXED = more than one type seen
    for path, counter in sorted(types.items(), key=lambda kv: -sum(kv[1].values())):
        flag = "MIXED" if len(counter) > 1 else "     "
        detail = ", ".join(f"{t}={n:,}" for t, n in counter.most_common())
        print(f"{flag}  {path}: {detail}")


if __name__ == "__main__":
    main()