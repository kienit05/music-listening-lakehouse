# Music Listening Lakehouse

A batch data pipeline that turns [ListenBrainz](https://listenbrainz.org) listening history into a clean star schema, built with PySpark in Docker and loaded into BigQuery. Every step is checked: if a check fails, the pipeline stops.

![Overview](docs/overview.png)

## What it does

ListenBrainz publishes daily incremental dumps of everything its users listened to. This project downloads them and runs them through a medallion architecture:

| Layer | What happens |
|---|---|
| **Bronze** | Raw JSON, split into parts per batch. Never modified, so any later step can be re-run. |
| **Silver** | Explicit schema, six ordered data-quality rules, bad rows go to a quarantine table with a reason. Each listen gets a deterministic `listen_id`. |
| **Gold** | Star schema: `fact_listens`, six dimensions, two marts. Keys are hashed. Listens that appear in more than one batch are kept once (earliest batch wins). |
| **BigQuery** | Gold tables exported with integer keys and loaded into a partitioned dataset. |

## Results (4 daily batches)

| Metric | Value |
|---|---|
| Listens in the dumps | 67,115,313 |
| Valid rows in Silver | 67,114,817 |
| Quarantined rows (with reason) | 496 |
| Listens in `fact_listens` | 66,717,483 |
| Artists / tracks / releases | 1,287,537 / 6,701,200 / 3,327,153 |
| Users (salted hash only) | 41,013 |
| Gold integrity checks | 14 of 14 pass (no null, orphan or duplicate keys) |
| BigQuery checks | 12 SQL checks, 0 violations; row counts match local for every batch |

Timings and sizes are in [docs/benchmarks.md](docs/benchmarks.md).

## How to run

Requirements: Docker, and the Google Cloud CLI on Windows for the BigQuery step.

```bash
cp .env.example .env            # set USER_SALT to a long random string
docker compose build
docker compose run --rm spark bash
```

Inside the container, one command runs every step for a batch (download, Bronze, Silver, Gold, checks, export):

```bash
python scripts/run_batch.py --date 2026-11-25
python scripts/run_batch.py --date 2026-11-25 --from silver   # resume from a step
python scripts/run_batch.py --date 2026-11-25 --list          # show the steps only
```

Then, in the Google Cloud SDK Shell at the repo root, load BigQuery and verify it:

```bat
scripts\load_bq.cmd
```

Run the tests inside the container with `python -m pytest`.

## Design decisions

- **Quarantine, don't drop.** Rows that break a rule are kept with a reason, and the Silver check requires `input = valid + quarantined`.
- **Deterministic `listen_id`** (hash of user, timestamp and recording id) makes duplicates detectable across batches and re-runs harmless.
- **Keys depend on the whole dataset.** Artist resolution changes as data is added, so when the dimensions are rebuilt every fact partition is rebuilt too. A check caught this the first time it happened.
- **Privacy.** Users appear only as a salted hash (`USER_SALT` is never committed); raw user names are not exported.
- **Idempotent loads.** Each fact partition is loaded with `bq load --replace`, so a load can be repeated safely.
- **Checks stop the pipeline.** Expected numbers are computed from the data, not hard-coded.
- **No orchestrator.** Batches are started by hand, one at a time. Each step is a standalone command, so wrapping them in a scheduler would be straightforward.

## Repository layout

```
ingest/       download and split dumps into Bronze
schemas/      explicit listen schema
transforms/   pure, tested functions: flatten, data-quality rules, dedup, keys, checks
jobs/         Spark jobs: silver.py and the gold_* jobs
scripts/      run_batch.py, export, load_bq.cmd, quality and benchmark scripts
sql/quality/  BigQuery checks
test/         pytest suite
docs/         benchmarks, data profile, overview
```

## Known limitations

- Gold is rebuilt from all of Silver on every run, so run time grows with the number of batches.
- The BigQuery sandbox has no DML, so loads are full replaces of partitions and tables.
- Built and measured on an 8 GB laptop (Spark `local[3]`, 2 GB driver).
- No scheduler and no CI yet.