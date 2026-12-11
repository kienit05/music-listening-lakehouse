from transforms.dedup import add_listen_id, drop_duplicates_in_batch

SCHEMA = "user_name string, listened_at long, recording_msid string"


def make(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def ids(df):
    return [r.listen_id for r in df.collect()]


def test_same_input_gives_same_id(spark):
    a = add_listen_id(make(spark, [("u1", 100, "m1")]))
    b = add_listen_id(make(spark, [("u1", 100, "m1")]))
    assert ids(a) == ids(b)
    assert len(ids(a)[0]) == 64                    # sha256 hex


def test_each_field_changes_the_id(spark):
    base = ids(add_listen_id(make(spark, [("u1", 100, "m1")])))[0]
    for changed in [("u2", 100, "m1"), ("u1", 101, "m1"), ("u1", 100, "m2")]:
        assert ids(add_listen_id(make(spark, [changed])))[0] != base


def test_drop_duplicates_in_batch(spark):
    df = add_listen_id(make(spark, [("u1", 100, "m1"), ("u1", 100, "m1"), ("u1", 200, "m1")]))
    assert drop_duplicates_in_batch(df).count() == 2