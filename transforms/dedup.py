from pyspark.sql import DataFrame, functions as F


def add_listen_id(df: DataFrame) -> DataFrame:
    """Dấu vân tay của 1 lượt nghe: user + thời điểm + recording_msid."""
    return df.withColumn(
        "listen_id",
        F.sha2(
            F.concat_ws(
                "|",
                F.col("user_name"),
                F.col("listened_at").cast("string"),
                F.col("recording_msid"),
            ),
            256,
        ),
    )


def drop_duplicates_in_batch(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["listen_id"])