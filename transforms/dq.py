"""Data-quality rules: tag each listen with the first rule it breaks."""
from datetime import datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MIN_LISTEN_TS = datetime(2000, 1, 1)
MAX_DURATION_MS = 3 * 60 * 60 * 1000  # 3 hours

DQ_REASONS = [
    "malformed_json",
    "missing_artist_or_track",
    "missing_user",
    "future_timestamp",
    "implausible_timestamp",
    "implausible_duration",
]


def _blank(column):
    # null, or only spaces
    return F.col(column).isNull() | (F.trim(F.col(column)) == "")


def add_dq_reason(df: DataFrame, dump_end_ts: datetime) -> DataFrame:
    duration = F.col("duration_ms")
    reason = (
        F.when(F.col("_corrupt").isNotNull(), "malformed_json")
        .when(_blank("artist_name") | _blank("track_name"), "missing_artist_or_track")
        .when(_blank("user_name"), "missing_user")
        .when(F.col("listened_ts") > F.lit(dump_end_ts), "future_timestamp")
        .when(F.col("listened_ts") < F.lit(MIN_LISTEN_TS), "implausible_timestamp")
        .when(duration.isNotNull() & ((duration <= 0) | (duration > MAX_DURATION_MS)),
              "implausible_duration")
    )  # no .otherwise(): a valid row gets NULL
    return df.withColumn("dq_reason", reason)