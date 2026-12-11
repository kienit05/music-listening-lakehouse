from datetime import datetime

import pytest

from transforms.dq import MAX_DURATION_MS, add_dq_reason

END = datetime(2026, 11, 26, 0, 0, 2)
OK_TS = datetime(2026, 11, 25, 12, 0, 0)
COLS = ["user_name", "artist_name", "track_name", "listened_ts", "duration_ms", "_corrupt"]
SCHEMA = ("user_name string, artist_name string, track_name string, "
          "listened_ts timestamp, duration_ms long, _corrupt string")


def reason(spark, **override):
    row = dict(user_name="u1", artist_name="A", track_name="T",
               listened_ts=OK_TS, duration_ms=None, _corrupt=None)
    row.update(override)
    df = spark.createDataFrame([tuple(row[c] for c in COLS)], SCHEMA)
    return add_dq_reason(df, END).first().dq_reason


CASES = [
    pytest.param({}, None, id="valid_row"),
    pytest.param({"duration_ms": 215000}, None, id="valid_with_duration"),
    pytest.param({"_corrupt": "{bad json"}, "malformed_json", id="malformed"),
    pytest.param({"artist_name": None}, "missing_artist_or_track", id="artist_null"),
    pytest.param({"track_name": "   "}, "missing_artist_or_track", id="track_blank"),
    pytest.param({"user_name": ""}, "missing_user", id="user_empty"),
    pytest.param({"listened_ts": datetime(2026, 11, 26, 0, 21, 57)}, "future_timestamp", id="future"),
    pytest.param({"listened_ts": datetime(1999, 12, 31, 23, 59, 59)}, "implausible_timestamp", id="too_old"),
    pytest.param({"duration_ms": 0}, "implausible_duration", id="duration_zero"),
    pytest.param({"duration_ms": -5}, "implausible_duration", id="duration_negative"),
    pytest.param({"duration_ms": MAX_DURATION_MS + 1}, "implausible_duration", id="duration_too_long"),
    # boundaries: exactly at the limit is still valid
    pytest.param({"duration_ms": MAX_DURATION_MS}, None, id="duration_at_limit"),
    pytest.param({"listened_ts": END}, None, id="ts_equals_dump_end"),
    pytest.param({"listened_ts": datetime(2000, 1, 1)}, None, id="ts_at_min"),
]


@pytest.mark.parametrize("override, expected", CASES)
def test_single_rule(spark, override, expected):
    assert reason(spark, **override) == expected


def test_first_broken_rule_wins(spark):
    # corrupt beats missing artist
    assert reason(spark, _corrupt="x", artist_name=None) == "malformed_json"
    # missing artist beats missing user
    assert reason(spark, artist_name=None, user_name=None) == "missing_artist_or_track"
    # future timestamp beats bad duration
    assert reason(spark, listened_ts=datetime(2027, 1, 1), duration_ms=0) == "future_timestamp"