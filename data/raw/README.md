# Data mentah

Hasil extract dalam bentuk asli, tanpa perubahan. Isinya tidak di-commit; buat dengan `python data/siapkan_data.py 202610 202611` atau dengan menjalankan pipeline ETL.

| Subfolder | Isi | Sumber |
|---|---|---|
| `etl/trips/` | ZIP asli berisi CSV per bulan | https://s3.amazonaws.com/tripdata |
| `etl/gbfs/` | JSON asli `station_information` dan `station_status` (gzip) | https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json |
| `etl/weather/` | Cuaca per jam | https://open-meteo.com |
| `etl/extract_log.csv` | Log extract: sumber, baris, kolom, ukuran, waktu | pipeline |

Pada ELT, data mentah disimpan di schema `raw_elt` di dalam database. Data Citi Bike mengikuti NYCBS Data Use Policy; data Open-Meteo berlisensi CC BY 4.0.
