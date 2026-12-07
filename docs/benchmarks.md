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
## Silver v2 (3 batches, local[3], driver 2 GB)

| batch_id | Input rows | Valid | Quarantined | Time |
|---|---|---|---|---|
| 2026-11-25 | 24,469,528 | 24,469,421 | 107 | 685.3 s |
| 2026-11-26 | 11,010,374 | 11,010,244 | 130 | 415.1 s |
| 2026-11-27 | 16,043,334 | 16,043,209 | 125 | 558.4 s |

- `reconciled = true` and 0 in-batch duplicates on all three batches.
- Cross-batch duplicates: 316,671 listens (n=2), 99.95% between batches 25 and 26 (two users re-importing Last.fm history).
- Late data: importers are 87% of Silver rows; 82.3% of importer rows are older than 1 year (43.1% for normal clients).

## Gold dimensions

| Table | Rows | Note |
|---|---|---|
| dim_artist | 1,097,304 | key coverage: mbid 46.14%, borrowed_mbid 29.01%, ambiguous_name 0.02%, name_only 24.83% |
| dim_user | 38,109 | salted hash key |
| dim_client | 1,308 | |
| dim_date | 11,323 | 2000-01-01 to 2030-12-31 |

- Borrowed-MBID precision on rows that already have an MBID (train 25+26, test 27): 99.9994%. Not proven for rows without MBID.
- Track key size: 5,760,519 raw vs 5,609,868 normalized (-2.62%); measuring took 5m36s.
