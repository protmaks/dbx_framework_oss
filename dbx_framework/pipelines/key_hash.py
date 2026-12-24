"""Business key and content hash over Landing columns (DQ event contents, the Bronze SCD2 step).

Computed when Landing is read, never stored there: a changed business_keys needs no reload of Landing.
"""
from pyspark.sql import functions as F


KEY_HASH = "_dbx_key_hash"


def hash_expr(columns):
    """SHA2 over a JSON array of the values as strings.

    JSON quotes and escapes every value and writes NULL as null, so no separator or marker value can collide:
    ("a|b", "c") != ("a", "b|c"), NULL != "" != "null". Changing this changes every key hash in Bronze.
    """
    return F.sha2(F.to_json(F.array(*[F.col(c).cast("string") for c in columns])), 256)
