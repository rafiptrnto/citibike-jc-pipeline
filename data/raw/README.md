# Data mentah

Hasil extract dalam bentuk asli, tanpa perubahan. Folder [contoh/](contoh/) memuat potongan dari ketiga sumber. Berkas lengkapnya dibuat dengan `python data/siapkan_data.py 202610 202611` atau dengan menjalankan pipeline ETL.

| Subfolder | Isi | Sumber |
|---|---|---|
| `etl/trips/` | ZIP asli berisi CSV per bulan | https://s3.amazonaws.com/tripdata |
| `etl/gbfs/` | JSON asli `station_information` dan `station_status` (gzip) | https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json |
| `etl/weather/` | Respons JSON asli (gzip) dan tabel CSV-nya | https://open-meteo.com |
| `etl/extract_log.csv` | Log extract: sumber, baris, kolom, ukuran, waktu | pipeline |

Pada ELT, data mentah disimpan di schema `raw_elt` di dalam database. 

## Mengapa hanya potongan

[NYCBS Data Use Policy](https://citibikenyc.com/data-sharing-policy) melarang penyebaran data perjalanan sebagai dataset utuh, tetapi mengizinkan penyertaannya sebagai bahan laporan nonkomersial. Data Open-Meteo berlisensi CC BY 4.0. Potongan dibuat oleh `buat_contoh.py` tanpa mengubah isi baris:

| Berkas | Isi |
|---|---|
| `trip_202611_200_baris.csv` | 200 baris pertama berkas November 2026, 13 kolom asli |
| `gbfs_station_information_5_stasiun.json`, `gbfs_station_status_5_stasiun.json` | Lima stasiun Jersey City dari kedua feed |
| `open_meteo_202611.json` | Respons lengkap API cuaca November 2026 |
