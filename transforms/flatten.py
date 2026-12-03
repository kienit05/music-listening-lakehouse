"""Turn nested listen JSON into one flat row per listen."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from schemas.listen_schema import ADDITIONAL_INFO

TM = "track_metadata"
AI = "track_metadata.additional_info"


def flatten_listens(df: DataFrame) -> DataFrame:
    extra = [F.col(f"{AI}.{field.name}").alias(field.name) for field in ADDITIONAL_INFO.fields]
    return (
        df.select(
            "user_id",
            "user_name",
            F.col("timestamp").alias("listened_at"),
            F.timestamp_seconds("timestamp").alias("listened_ts"),
            "recording_msid",
            F.col(f"{TM}.artist_name").alias("artist_name"),
            F.col(f"{TM}.track_name").alias("track_name"),
            F.col(f"{TM}.release_name").alias("release_name"),
            *extra,
            "_corrupt",
        )
        .withColumn("listened_date", F.to_date("listened_ts"))
        .withColumn("listened_hour", F.hour("listened_ts"))
    )