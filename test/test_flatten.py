import json
from datetime import date

import pytest
from pyspark.sql import functions as F

from schemas.listen_schema import ADDITIONAL_INFO, LISTEN_SCHEMA
from transforms.flatten import flatten_listens

TS = 1764041109  # 2025-11-25 03:25:09 UTC

BASE = {
    "user_id": 1,
    "user_name": "u1",
    "timestamp": TS,
    "recording_msid": "m1",
    "track_metadata": {
        "track_name": "T",
        "artist_name": "A",
        "release_name": "R",
        "additional_info": {
            "submission_client": "web",
            "duration_ms": 215000,
            "artist_mbids": ["id1", "id2"],
        },
    },
}


@pytest.fixture(autouse=True)
def utc(spark):
    # listened_date / listened_hour depend on the session time zone
    old = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    yield
    spark.conf.set("spark.sql.session.timeZone", old)


def flat(spark, *records):
    lines = [(json.dumps(r),) for r in records]
    df = (spark.createDataFrame(lines, "value string")
          .select(F.from_json("value", LISTEN_SCHEMA).alias("r"))
          .select("r.*"))
    return flatten_listens(df)


def test_core_fields_and_time_parts(spark):
    row = flat(spark, BASE).first()
    assert (row.user_name, row.recording_msid) == ("u1", "m1")
    assert (row.artist_name, row.track_name, row.release_name) == ("A", "T", "R")
    assert row.listened_at == TS
    assert row.listened_date == date(2025, 11, 25)
    assert row.listened_hour == 3


def test_additional_info_is_spread_into_columns(spark):
    df = flat(spark, BASE)
    for field in ADDITIONAL_INFO.fields:
        assert field.name in df.columns
    row = df.first()
    assert row.submission_client == "web"
    assert row.duration_ms == 215000
    assert row.artist_mbids == ["id1", "id2"]


def test_midnight_boundary_uses_utc_day(spark):
    before = flat(spark, {**BASE, "timestamp": 1764028799}).first()   # 2025-11-24 23:59:59
    after = flat(spark, {**BASE, "timestamp": 1764028800}).first()    # 2025-11-25 00:00:00
    assert (before.listened_date, before.listened_hour) == (date(2025, 11, 24), 23)
    assert (after.listened_date, after.listened_hour) == (date(2025, 11, 25), 0)


def test_missing_optional_fields_become_null(spark):
    record = {**BASE, "track_metadata": {"track_name": "T", "artist_name": "A"}}
    row = flat(spark, record).first()
    assert row.release_name is None
    assert row.submission_client is None
    assert row.duration_ms is None


def test_missing_track_metadata_does_not_crash(spark):
    record = {k: v for k, v in BASE.items() if k != "track_metadata"}
    row = flat(spark, record).first()
    assert row.artist_name is None and row.track_name is None


def test_one_output_row_per_input_row(spark):
    df = flat(spark, BASE, {**BASE, "recording_msid": "m2"}, {**BASE, "recording_msid": "m3"})
    assert df.count() == 3