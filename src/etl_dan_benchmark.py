import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, month, expr

def hitung_ukuran_mb(path_folder):
    total_bytes = 0
    for dirpath, _, filenames in os.walk(path_folder):
        for f in filenames:
            fp = os.path.join(dirpath, f)
            if os.path.exists(fp):
                total_bytes += os.path.getsize(fp)
    return total_bytes / (1024 * 1024)

print("=== 1. MEMULAI PYSPARK DI FEDORA ===")
spark = SparkSession.builder \
    .appName("SmartMeters_ETL_Benchmark") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

path_raw = "data/raw/*.csv"
path_parquet = "data/parquet/smart_meters_clean.parquet"

print("\n=== 2. BENCHMARK BACA & QUERY CSV MENTAH ===")
mulai_csv = time.time()

df_raw = spark.read.csv(path_raw, header=True, inferSchema=False, nullValue="Null")
df_raw.createOrReplaceTempView("tabel_csv")

hasil_csv = spark.sql("""
    SELECT stdorToU, COUNT(*) as total_baris, ROUND(AVG(TRY_CAST(`KWH/hh (per half hour) ` AS DOUBLE)), 4) as rata_kwh
    FROM tabel_csv
    GROUP BY stdorToU
""")
hasil_csv.show()

waktu_csv = time.time() - mulai_csv
print(f"--> Waktu eksekusi CSV: {waktu_csv:.2f} detik")

print("\n=== 3. KONVERSI KE FORMAT PARQUET ===")
mulai_etl = time.time()

df_clean = df_raw.select(
    col("LCLid").alias("lcl_id"),
    col("stdorToU").alias("tarif_type"),
    expr("TRY_CAST(DateTime AS TIMESTAMP)").alias("waktu"),
    expr("TRY_CAST(`KWH/hh (per half hour) ` AS DOUBLE)").alias("kwh")
).dropna(subset=["kwh", "waktu"])

df_clean = df_clean.withColumn("jam", hour("waktu")).withColumn("bulan", month("waktu"))

df_clean.write.mode("overwrite").parquet(path_parquet)
waktu_etl = time.time() - mulai_etl
print(f"--> Konversi Parquet selesai dalam: {waktu_etl:.2f} detik")

print("\n=== 4. BENCHMARK BACA & QUERY PARQUET ===")
mulai_parquet = time.time()

df_parquet = spark.read.parquet(path_parquet)
df_parquet.createOrReplaceTempView("tabel_parquet")

hasil_parquet = spark.sql("""
    SELECT tarif_type, COUNT(*) as total_baris, ROUND(AVG(kwh), 4) as rata_kwh
    FROM tabel_parquet
    GROUP BY tarif_type
""")
hasil_parquet.show()

waktu_parquet = time.time() - mulai_parquet
print(f"--> Waktu eksekusi Parquet: {waktu_parquet:.2f} detik")

ukuran_csv_mb = hitung_ukuran_mb("data/raw")
ukuran_parquet_mb = hitung_ukuran_mb(path_parquet)
efisiensi_waktu = ((waktu_csv - waktu_parquet) / waktu_csv) * 100
efisiensi_ukuran = ((ukuran_csv_mb - ukuran_parquet_mb) / ukuran_csv_mb) * 100

ringkasan = f"""==================================================
RINGKASAN HASIL BENCHMARKING (CSV VS PARQUET)
==================================================
Ukuran Folder CSV Mentah   : {ukuran_csv_mb:.2f} MB
Ukuran Folder Parquet      : {ukuran_parquet_mb:.2f} MB (Hemat {efisiensi_ukuran:.1f}%)
Waktu Konversi ETL         : {waktu_etl:.2f} detik
Waktu Eksekusi Query CSV   : {waktu_csv:.2f} detik
Waktu Eksekusi Query Parq  : {waktu_parquet:.2f} detik (Lebih cepat {efisiensi_waktu:.1f}%)
==================================================
Lokasi Output Parquet: {path_parquet}
"""

print("\n" + ringkasan)

with open("outputs/hasil_benchmark.txt", "w") as f:
    f.write(ringkasan)

spark.stop()
