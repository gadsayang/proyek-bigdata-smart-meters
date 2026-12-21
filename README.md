# Analisis Big Data Konsumsi Energi Listrik Rumah Tangga Menggunakan PySpark dengan Benchmarking CSV dan Parquet

## Deskripsi Proyek
Proyek ini mengolah dan menganalisis data konsumsi energi listrik rumah tangga dari dataset publik **Low-Carbon London Smart Meter** (~5,8 GB / 119,9 juta baris pencatatan per setengah jam) menggunakan pemrosesan terdistribusi **Apache PySpark**, serta membandingkan efisiensi format penyimpanan **CSV** dan **Parquet**.

## Anggota Kelompok (4 Orang)
1. **Fuji Aprian M (241011017)** – *Data Analyst 1* (Analisis Pola Konsumsi per Jam / *Peak Hours* & Pola Musiman per Bulan)
2. **Gad** – *Lead Data Engineer* (ETL Lokal Fedora, Pembersihan Data, Benchmarking CSV vs Parquet, & Analisis Tarif Std vs ToU)
3. **Anatasya Mustika Rahma (241011014)** – *Data Analyst 2* (Analisis Perbandingan Konsumsi Hari Kerja vs Akhir Pekan)
4. **Afra Ridwan (241011004)** – *Data Analyst & Documentation* (Analisis Top 5 Rumah Tangga Konsumsi Tertinggi & Penyusunan Laporan)


## Hasil Benchmarking (CSV vs. Parquet)

| Parameter Pengujian | Format Mentah (CSV) | Format Optimasi (Parquet) | Efisiensi |
| :--- | :--- | :--- | :--- |
| **Jumlah File / Partisi** | 120 file CSV | 120 partisi Parquet | Terkompresi kolom |
| **Ukuran Penyimpanan** | 5.818,26 MB (~5,8 GB) | 412,30 MB | **Hemat 92,9%** |
| **Waktu Eksekusi Query** | 14,45 detik | 2,06 detik | **Lebih cepat 85,8%** |

## Struktur Repositori
- `src/etl_dan_benchmark.py` : Skrip PySpark untuk pembersihan data kotor (`Null`), konversi CSV ke Parquet, dan pengujian kecepatan.
- `notebooks/Analisis_smart_meter.ipynb` : Notebook Google Colab untuk kueri Spark SQL dan visualisasi 7 grafik analisis.
- `outputs/hasil_benchmark.txt` : Log hasil pengujian kecepatan dan ukuran file.
