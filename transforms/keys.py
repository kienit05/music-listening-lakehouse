"""Công thức khoá dùng chung. Dim và fact PHẢI dùng cùng các hàm này."""
from pyspark.sql import Column, functions as F


def user_key(salt: str) -> Column:
    """Băm user_name cùng muối; không lưu tên thật trong Gold."""
    return F.sha2(F.concat_ws("|", F.col("user_name"), F.lit(salt)), 256)


def client_key() -> Column:
    """Khoá của tổ hợp submission_client / media_player / music_service (NULL coi như chuỗi rỗng)."""
    return F.sha2(
        F.concat_ws(
            "|",
            F.coalesce(F.col("submission_client"), F.lit("")),
            F.coalesce(F.col("media_player"), F.lit("")),
            F.coalesce(F.col("music_service"), F.lit("")),
        ),
        256,
    )