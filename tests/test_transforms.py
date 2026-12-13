from pyspark.sql import SparkSession

from transforms import add_row_hash, latest_per_key

spark = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()


def test_latest_per_key_keeps_newest():
    df = spark.createDataFrame(
        [("D1", "2026-12-02 08:00:00", "1.1"), ("D1", "2026-12-02 08:05:00", "1.2")],
        ["device_id", "updated_ts", "firmware"])
    out = latest_per_key(df, "device_id", "updated_ts").collect()
    assert len(out) == 1 and out[0].firmware == "1.2"


def test_latest_per_key_keeps_one_row_per_key():
    df = spark.createDataFrame(
        [("D1", "2026-12-02 08:00:00"), ("D2", "2026-12-02 08:00:00"), ("D2", "2026-12-02 09:00:00")],
        ["device_id", "updated_ts"])
    assert latest_per_key(df, "device_id", "updated_ts").count() == 2


def test_hash_detects_null_change():
    df = spark.createDataFrame([("D1", "1.0"), ("D2", None)], "device_id string, firmware string")
    h = {r.device_id: r.row_hash for r in add_row_hash(df, ["firmware"]).collect()}
    assert h["D1"] != h["D2"]


def test_hash_is_stable_for_same_values():
    df = spark.createDataFrame([("D1", "1.0"), ("D2", "1.0")], ["device_id", "firmware"])
    hashes = {r.row_hash for r in add_row_hash(df, ["firmware"]).collect()}
    assert len(hashes) == 1
