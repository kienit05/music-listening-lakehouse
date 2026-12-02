## Source data (daily incremental dumps)

| batch_id | Dump id | Compressed (.tar.zst) | Listens | Gzip parts | Gzip size | Split time |
|---|---|---|---|---|---|---|
| 2026-11-25 | 2808 | 994 MB | 24,469,528 | 25 | 2.43 GB | 301 s |
| 2026-11-26 | 2810 | 511 MB | 11,010,374 | 12 | 1.20 GB | 124 s |
| 2026-11-27 | 2812 | 637 MB | 16,043,334 | 17 | […] | 163 s |
| 2026-12-01 | 2820 | 715 MB | 15,592,077 | 16 | […] | 183 s |
| **Total** | | **2.86 GB** | **67,115,313** | **70** | | **771 s** |

- Each dump covers exactly 24 hours (`START_TIMESTAMP` to `END_TIMESTAMP`).
- Split count of 2026-11-25 matches an independent `wc -l` count (24,469,528), so no line is lost or duplicated.
- Gzip parts are about 2.4x larger than `.tar.zst`; this is the cost of making the data splittable for Spark.