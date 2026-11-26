"""Capstone step 3: one Delta constraint of our own and one safe schema change.

Run:  python -m masar.delta.capstone_delta
"""
from datetime import datetime

from pyspark.sql import functions as F

from masar.config import LAKEHOUSE, SILVER
from masar.spark import get_spark

CONSTRAINT = ("max_fare", "fare_sar < 1000")


def _count(spark) -> int:
    return spark.read.format("delta").load(SILVER).count()


def ensure_constraints() -> None:
    """Add our constraint once. Safe to call on every pipeline run."""
    spark = get_spark("capstone-delta")
    have = {r["key"] for r in spark.sql("SHOW TBLPROPERTIES silver.trips").collect()}
    name, expr = CONSTRAINT
    if f"delta.constraints.{name}" in have:
        print(f"  constraint {name} already present")
    else:
        spark.sql(f"ALTER TABLE silver.trips ADD CONSTRAINT {name} CHECK ({expr})")
        print(f"  added constraint {name}: {expr}")


def reject_bad_insert() -> None:
    """A fare of 5000 breaks max_fare; the whole write must be refused."""
    spark = get_spark("capstone-delta")
    bad = spark.createDataFrame(
        [("T-CAP-1", "Riyadh", 5000.0, datetime(2026, 6, 1, 10, 0), datetime(2026, 6, 1, 10, 20))],
        ["trip_id", "city", "fare_sar", "started_at", "ended_at"])
    before = _count(spark)
    try:
        bad.write.format("delta").mode("append").save(SILVER)
        print("UNEXPECTED: write succeeded")
    except Exception as e:  # noqa: BLE001
        print("REJECTED:", type(e).__name__, str(e)[:160])
    print(f"rows before/after the bad insert: {before:,} / {_count(spark):,}")


def safe_schema_change() -> None:
    """Add a column on a scratch copy: refused by default, allowed with mergeSchema."""
    spark = get_spark("capstone-delta")
    demo = str(LAKEHOUSE / "scratch" / "capstone_evolve")
    base = spark.read.format("delta").load(SILVER).limit(5)
    base.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(demo)
    new = base.withColumn("loyalty_tier", F.lit("gold"))
    try:
        new.write.format("delta").mode("append").save(demo)
        print("UNEXPECTED: write succeeded")
    except Exception as e:  # noqa: BLE001
        print("REJECTED:", type(e).__name__, str(e)[:120])
    new.write.format("delta").mode("append").option("mergeSchema", "true").save(demo)
    cols = spark.read.format("delta").load(demo).columns
    print("loyalty_tier visible after mergeSchema:", "loyalty_tier" in cols)


if __name__ == "__main__":
    ensure_constraints()
    reject_bad_insert()
    safe_schema_change()