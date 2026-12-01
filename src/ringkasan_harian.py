from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("LowCarbonLondonRingkasanHarian") \
    .master("local[4]") \
    .getOrCreate()

df = spark.read \
    .option("header", "true") \
    .csv("data/raw/*.csv")

kwh_col = [c for c in df.columns if "KWH/hh" in c][0]

df_bersih = df \
    .withColumn("kwh_val", F.expr(f"try_cast(`{kwh_col}` as double)")) \
    .withColumn("tanggal", F.to_date(F.col("DateTime"))) \
    .filter(F.col("kwh_val").isNotNull() & F.col("tanggal").isNotNull())

ringkasan = df_bersih.groupBy("tanggal") \
    .agg(
        F.round(F.sum("kwh_val"), 2).alias("total_kwh"),
        F.round(F.avg("kwh_val"), 4).alias("rata2_kwh_half_hour"),
        F.count("*").alias("jumlah_record")
    ) \
    .orderBy("tanggal")

ringkasan.show(10, truncate=False)
print("Total hari unik:", ringkasan.count())

ringkasan.coalesce(1).write.mode("overwrite").option("header", "true").csv("data/processed/ringkasan_harian_csv")
spark.stop()
