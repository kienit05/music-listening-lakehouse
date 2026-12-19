# Benchmarks

Measured on an 8 GB Windows laptop. Spark runs in Docker as `local[3]` with a 2 GB driver. Four daily batches of ListenBrainz incremental dumps (25, 26, 27 Nov and 1 Dec 2026).

## Source data

| batch_id | Dump id | Compressed (.tar.zst) | Listens | Gzip parts | Gzip size (approx.) | Split time |
|---|---|---|---|---|---|---|
| 2026-11-25 | 2808 | 994 MB | 24,469,528 | 25 | 2.4 GB | 301 s |
| 2026-11-26 | 2810 | 511 MB | 11,010,374 | 12 | 1.2 GB | 124 s |
| 2026-11-27 | 2812 | 637 MB | 16,043,334 | 17 | 1.5 GB | 163 s |
| 2026-12-01 | 2820 | 715 MB | 15,592,077 | 16 | 1.6 GB | 183 s |
| **Total** | | **2.86 GB** | **67,115,313** | **70** | **6.6 GB** | **771 s** |

- Each dump covers exactly 24 hours (`START_TIMESTAMP` to `END_TIMESTAMP`).
- The split count of 2026-11-25 matches an independent `wc -l` count (24,469,528), so no line is lost or duplicated.
- Gzip parts are about 2.4x larger than `.tar.zst`; this is the cost of making the data splittable for Spark.

## Silver

| batch_id | Input rows | Valid | Quarantined | Time |
|---|---|---|---|---|
| 2026-11-25 | 24,469,528 | 24,469,421 | 107 | 685.3 s |
| 2026-11-26 | 11,010,374 | 11,010,244 | 130 | 415.1 s |
| 2026-11-27 | 16,043,334 | 16,043,209 | 125 | 558.4 s |
| 2026-12-01 | 15,592,077 | 15,591,943 | 134 | 400.3 s |
| **Total** | **67,115,313** | **67,114,817** | **496** | |

- `reconciled = true` (input = valid + quarantined) and 0 in-batch duplicates on all four batches.
- Quarantine reasons: `implausible_duration` and `future_timestamp` only.
- 397,334 listen ids appear in more than one batch; they are kept once, in the earliest batch.
- Late data (first three batches): importers are 87% of Silver rows; 82.3% of importer rows are older than 1 year (43.1% for normal clients).

## Gold

| Table | Rows | Note |
|---|---|---|
| fact_listens | 66,717,483 | 67,114,817 Silver rows minus cross-batch duplicates |
| dim_artist | 1,287,537 | key coverage by listens: mbid 44.64%, borrowed_mbid 30.26%, ambiguous_name 0.09%, name_only 25.02% |
| dim_track | 6,701,200 | 7,818,830 name variants map to these tracks |
| dim_release | 3,327,153 | 3,515,742 listens have no release |
| dim_user | 41,013 | salted hash key |
| dim_client | 1,543 | |
| dim_date | 11,323 | 2000-01-01 to 2030-12-31 |
| mart_daily_listens | 28,804 | |
| mart_top_artists | 1,287,537 | |

- Borrowed-MBID precision on rows that already have an MBID (train 25+26, test 27): 99.9994%. Not proven for rows without MBID.
- Track key size: 5,760,519 raw vs 5,609,868 normalized (-2.62%); measuring took 5m36s (3 batches).
- Artist keys depend on the whole dataset: after adding the fourth batch, 142,145 listens in older partitions pointed to keys that no longer existed, so every fact partition is rebuilt when the dimensions change.

## Time per step (pipeline run for 2026-12-01)

| Step | Time |
|---|---|
| silver | 405 s |
| dim_artist | 89 s |
| dim_track | 447 s |
| dim_release | 298 s |
| dims (user, client, date) | 64 s |
| fact, one batch (2026-11-27, 16.0M rows) | 1,677 s |
| marts | 200 s |
| integrity (14 checks) | 1,489 s |
| export | 796 s |
| local_counts | 24 s |

- A fact batch took 586 to 1,192 s when only three batches existed and the Silver table was smaller; it is slower now because the duplicate scan covers all four batches.
- Building all four fact batches in one Spark process ran out of memory on this machine after about 41 minutes. Build one batch per process on 8 GB.

## Size on disk

| Layer | Size |
|---|---|
| Dumps (.tar.zst) | 2.7 GiB |
| Bronze (gzip JSON) | 6.4 GiB |
| Silver (Parquet) | 8.8 GiB |
| fact_listens (Parquet) | 7.3 GiB |
| BigQuery export (Parquet, one file per table) | 1.7 GiB |

## Data quality checks

| Where | Checks | Result |
|---|---|---|
| Silver | input = valid + quarantined, per batch | pass on 4 of 4 |
| Gold dimensions and marts | unique keys, listens totals equal to Silver and fact | pass |
| `gold_integrity.py` | 14: null keys, orphan keys, duplicate `listen_id`, row count vs Silver | 14 of 14 |
| BigQuery | 12 SQL checks plus per-batch row count vs local | 0 violations, counts match |