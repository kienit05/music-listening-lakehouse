import unicodedata

import pytest

from transforms.normalize import normalize_name


def norm(spark, values):
    df = spark.createDataFrame([(v,) for v in values], "name string")
    return [r.k for r in df.select(normalize_name("name").alias("k")).collect()]


@pytest.mark.parametrize("raw, expected", [
    ("Radiohead", "radiohead"),
    ("  The   Beatles  ", "the beatles"),
    ("Straße", "strasse"),                        # casefold, not lower
    ("ＡＢＣ", "abc"),                              # NFKC: fullwidth -> ascii
    ("Don\u2019t Stop", "don't stop"),            # curly quote -> straight
    ("\u201cHello\u201d", '"hello"'),
    ("Bob\u200bb\u00ady", "bobby"),                # zero-width + soft hyphen removed
    ("\ufeffQueen", "queen"),                     # BOM removed
])
def test_normalize_cases(spark, raw, expected):
    assert norm(spark, [raw]) == [expected]


def test_unicode_composed_and_decomposed_give_same_key(spark):
    name = "Sơn Tùng M-TP"
    nfc = unicodedata.normalize("NFC", name)
    nfd = unicodedata.normalize("NFD", name)
    assert nfc != nfd                              # really two different byte forms
    keys = norm(spark, [nfc, nfd])
    assert keys[0] == keys[1]


def test_null_stays_null(spark):
    assert norm(spark, [None]) == [None]