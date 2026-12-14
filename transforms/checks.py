"""Kiểm tra dùng chung cho các job: in kết quả và dừng pipeline nếu có kiểm tra sai."""
import sys
from dataclasses import dataclass


@dataclass(frozen=True)
class Check:
    name: str
    actual: object
    ok: bool
    expected: str  # mô tả điều kiện, dùng để in


def check_equal(name, actual, expected):
    """Đúng khi actual == expected (ví dụ: số dòng trùng khoá phải bằng 0)."""
    return Check(name, actual, actual == expected, f"== {expected}")


def check_between(name, actual, low, high):
    """Đúng khi low <= actual <= high (ví dụ: số dòng nằm trong khoảng cho phép)."""
    return Check(name, actual, low <= actual <= high, f"in [{low}, {high}]")


def enforce(checks, label="checks"):
    """In từng kiểm tra; nếu có cái sai thì thoát với exit code 1."""
    failed = [c for c in checks if not c.ok]
    for c in checks:
        status = "PASS" if c.ok else "FAIL"
        print(f"[{status}] {c.name}: {c.actual} (cần {c.expected})")
    if failed:
        print(f"{label}: {len(failed)}/{len(checks)} kiểm tra SAI, dừng pipeline.")
        sys.exit(1)
    print(f"{label}: {len(checks)}/{len(checks)} kiểm tra ĐẠT.")