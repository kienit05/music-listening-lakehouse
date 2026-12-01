# Benchmarks

All numbers are measured, not estimated.

## Machine

| Item | Value |
|---|---|
| OS | Windows + Docker Desktop (WSL 2) |
| Docker memory | 6 GB |
| Spark | PySpark 3.5.10, local mode |

## Source data (one daily incremental dump)

| Batch | Dump id | Compressed (.tar.zst) | Uncompressed JSON | Listens | Stream count time |
|---|---|---|---|---|---|
| 2026-11-24 | 2808 | 949 MB | 11.95 GB | 24,469,528 | 21 s |