# Hasil transform ETL

Dibuat oleh `python data/siapkan_data.py 202610 202611`.

| Berkas | Isi |
|---|---|
| `fakta_YYYYMM.csv.gz` | Satu baris per stasiun per 30 menit: jumlah trip, cuaca, dan fitur turunan (tidak di-commit) |
| `dim_station.csv` | Stasiun Jersey City dan Hoboken dari GBFS (tidak di-commit) |
| `contoh_fakta_202611.csv` | 200 baris contoh |

Arti kolom ada di [kamus data](../../docs/kamus_data.md). Kolom status sepeda tidak ada di sini karena berasal dari streaming.
