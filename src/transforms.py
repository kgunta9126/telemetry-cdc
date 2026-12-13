"""Pure PySpark transforms shared by the notebooks and covered by unit tests."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def latest_per_key(df: DataFrame, key: str, order_col: str) -> DataFrame:
    """Keep only the newest row per key, ordered by order_col."""
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def add_row_hash(df: DataFrame, cols: list, name: str = "row_hash") -> DataFrame:
    """SHA-256 of the tracked columns; nulls become '~' so they still change the hash."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in cols]
    return df.withColumn(name, F.sha2(F.concat_ws("||", *parts), 256))
