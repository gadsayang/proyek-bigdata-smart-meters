# Analisis Big Data Konsumsi Energi Listrik Rumah Tangga Menggunakan PySpark dengan Benchmarking CSV dan Parquet

## Deskripsi Proyek
Proyek ini mengolah dan menganalisis data konsumsi energi listrik rumah tangga dari dataset publik **Low-Carbon London Smart Meter** (~5,8 GB / 119,9 juta baris pencatatan per setengah jam) menggunakan pemrosesan terdistribusi **Apache PySpark**, serta membandingkan efisiensi format penyimpanan **CSV** dan **Parquet**.

## Anggota Kelompok (5 Orang)
1. **[Nama Anda]** – *Lead Data Engineer* (ETL Lokal Fedora, Pembersihan Data, & Benchmarking CSV vs Parquet)
2. **[Nama Teman 2]** – *Data Analyst* (Analisis Pola Konsumsi per Jam / *Peak Hours*)
3. **[Nama Teman 3]** – *Data Analyst* (Analisis Pola Musiman per Bulan)
4. **[Nama Teman 4]** – *Data Analyst & Visualization* (Analisis Perbandingan Tarif Std vs ToU & Hari Kerja vs Akhir Pekan)
5. **[Nama Teman 5]** – *Documentation & Testing* (Top 5 Rumah Tangga Tertinggi, Penyusunan Laporan, & Pengujian Notebook)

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
