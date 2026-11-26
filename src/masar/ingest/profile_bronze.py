from pyspark.sql import functions as F
from masar.spark import get_spark


def profile(table_path: str) -> None:
    spark = get_spark("profile")
    df = spark.read.format("delta").load(table_path)
    n = df.count()
    
    print(f"\n================ PROFILE: {table_path} ================")
    print(f"rows={n:,}  columns={len(df.columns)}")
    print("---------------------------------------------------------")
    
    # حساب نسبة القيم الفارغة (Nulls) لكل عمود
    df.select([
        (F.sum(F.col(c).isNull().cast("int")) / F.lit(n)).alias(c)
        for c in df.columns
    ]).show(truncate=False, vertical=True)

    # فحص المفاتيح الرئيسية للتحقق من وجود مكررات
    for pk in ["trip_id", "driver_id", "passenger_id"]:
        if pk in df.columns:
            d = df.groupBy(pk).count().filter("count > 1").count()
            print(f"duplicate {pk} groups: {d:,}")


if __name__ == "__main__":
    # تشغيل البروفايلينق لجميع جداول البرونز
    tables = [
        "./lakehouse/bronze/passengers",
        "./lakehouse/bronze/trips",
        "./lakehouse/bronze/drivers",
    ]
    
    for t in tables:
        profile(t)