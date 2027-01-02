# Hasil transform ETL

Dibuat oleh `python data/siapkan_data.py 202610 202611`.

| Berkas | Isi |
|---|---|
| `fakta_202610.csv.gz`, `fakta_202611.csv.gz` | Hasil transform lengkap, 160.704 dan 155.520 baris. Satu baris per stasiun per 30 menit: jumlah trip, cuaca, dan fitur turunan |
| `dim_station.csv` | Stasiun Jersey City dan Hoboken dari GBFS |
| `contoh_fakta_202611.csv` | 200 baris contoh tanpa kompresi, untuk dibaca langsung di GitHub |

Arti kolom ada di [kamus data](../../docs/kamus_data.md). Kolom status sepeda tidak ada di sini karena berasal dari streaming.
