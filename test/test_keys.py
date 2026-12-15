from transforms.keys import client_key, user_key


def one(spark, rows, schema, col):
    return [r[0] for r in spark.createDataFrame(rows, schema).select(col).collect()]


def test_user_key_is_stable_and_depends_on_salt(spark):
    s = "user_name string"
    a = one(spark, [("u1",)], s, user_key("salt1"))[0]
    b = one(spark, [("u1",)], s, user_key("salt1"))[0]
    c = one(spark, [("u1",)], s, user_key("salt2"))[0]
    assert a == b
    assert a != c
    assert len(a) == 64


def test_user_key_differs_per_user(spark):
    keys = one(spark, [("u1",), ("u2",)], "user_name string", user_key("s"))
    assert keys[0] != keys[1]


def test_client_key_treats_null_as_empty_string(spark):
    s = "submission_client string, media_player string, music_service string"
    keys = one(spark, [(None, "p", "s"), ("", "p", "s")], s, client_key())
    assert keys[0] == keys[1]


def test_client_key_differs_when_any_field_differs(spark):
    s = "submission_client string, media_player string, music_service string"
    rows = [("a", "p", "s"), ("b", "p", "s"), ("a", "q", "s"), ("a", "p", "t")]
    keys = one(spark, rows, s, client_key())
    assert len(set(keys)) == 4
    