import pandas as pd
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import StringType

# dấu nháy cong -> dấu thẳng
_QUOTES = str.maketrans({"\u2018": "'", "\u2019": "'", "\u201c": '"', "\u201d": '"'})
# ký tự định dạng vô hình: soft hyphen, zero-width, bidi, word joiner, BOM
_INVISIBLE = r"[\u00ad\u200b-\u200f\u202a-\u202e\u2060-\u2064\ufeff]"


@pandas_udf(StringType())
def normalize_name(s: pd.Series) -> pd.Series:
    """Khóa so khớp tên: NFKC, nháy cong -> thẳng, bỏ ký tự vô hình,
    casefold, gộp khoảng trắng, strip.

    Chỉ dùng làm KHÓA so khớp, không dùng làm tên hiển thị. Chạy trên danh
    sách tên RIÊNG BIỆT, không chạy trên từng dòng listen.
    """
    return (
        s.str.normalize("NFKC")
        .str.translate(_QUOTES)
        .str.replace(_INVISIBLE, "", regex=True)
        .str.casefold()
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
    )