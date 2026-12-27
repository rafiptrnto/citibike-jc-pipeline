# Kamus data warehouse ETL

Contoh nilai diambil dari data Oktober-November 2026. Tanda `-` berarti kolom diisi oleh data streaming, yang tidak ada pada database contoh.

## fact_station_30min (40 kolom)

| Kolom | Tipe | Boleh kosong | Deskripsi | Contoh | Sumber |
|---|---|---|---|---|---|
| `station_id` | text | tidak | Kode stasiun, mis. JC032 | HB505 | GBFS/trip |
| `waktu` | timestamp without time zone | tidak | Awal slot 30 menit, waktu New York | 2026-10-26 10:30:00 | turunan |
| `tanggal` | date | tidak | Tanggal slot | 2026-10-26 | turunan |
| `jam` | smallint | tidak | Jam 0-23 | 10 | turunan |
| `hari` | smallint | tidak | Hari, 0 = Senin | 0 | turunan |
| `akhir_pekan` | boolean | tidak | Sabtu atau Minggu | False | turunan |
| `suhu_c` | real | ya | Suhu (C) | 15.1 | Open-Meteo |
| `hujan_mm` | real | ya | Curah hujan per jam (mm) | 0.0 | Open-Meteo |
| `angin_kmh` | real | ya | Kecepatan angin (km/jam) | 5.8 | Open-Meteo |
| `trips_keluar` | integer | ya | Trip yang mulai di stasiun pada slot itu | 1 | trip S3 |
| `trips_masuk` | integer | ya | Trip yang berakhir di stasiun | 1 | trip S3 |
| `net_flow_trip` | integer | ya | trips_masuk - trips_keluar | 0 | turunan |
| `sepeda_awal` | integer | ya | Sepeda pada snapshot pertama slot | - | GBFS |
| `sepeda_tersedia` | integer | ya | Sepeda pada snapshot terakhir slot | - | GBFS |
| `ebike_tersedia` | integer | ya | Sepeda listrik tersedia | - | GBFS |
| `dok_tersedia` | integer | ya | Dok kosong | - | GBFS |
| `sepeda_rusak` | integer | ya | Sepeda nonaktif | - | GBFS |
| `dok_rusak` | integer | ya | Dok nonaktif | - | GBFS |
| `sepeda_rata2` | real | ya | Rata-rata sepeda dalam slot | - | turunan |
| `dok_rata2` | real | ya | Rata-rata dok kosong dalam slot | - | turunan |
| `net_flow_status` | integer | ya | Perubahan sepeda dari slot sebelumnya | - | turunan |
| `kosong` | boolean | ya | Tidak ada sepeda | - | turunan |
| `penuh` | boolean | ya | Tidak ada dok kosong | - | turunan |
| `n_snapshot` | integer | ya | Jumlah snapshot dalam slot | - | turunan |
| `snapshot_terakhir` | timestamp with time zone | ya | Waktu snapshot terakhir (UTC) | - | GBFS |
| `sumber` | text | ya | historical, streaming, atau keduanya | historical | turunan |
| `loaded_at` | timestamp with time zone | tidak | Waktu baris dimuat | 2026-12-27 10:07:02.120621+00:00 | sistem |
| `trips_total` | integer | ya | trips_keluar + trips_masuk | 2 | turunan |
| `jam_sibuk` | boolean | ya | Hari kerja 07-09 atau 16-19 | False | turunan |
| `kategori_waktu` | text | ya | dini_hari, pagi, siang, sore, malam | pagi | turunan |
| `kategori_waktu_kode` | smallint | ya | Encoding ordinal 0-4 | 1 | turunan |
| `suhu_norm` | real | ya | Min-max suhu, batas -5..45 | 0.402 | turunan |
| `angin_norm` | real | ya | Min-max angin, batas 0..60 | 0.096666664 | turunan |
| `hujan_norm` | real | ya | Min-max hujan, batas 0..30 | 0.0 | turunan |
| `trips_keluar_norm` | real | ya | Min-max trip keluar, batas 0..40 | 0.025 | turunan |
| `durasi_rata2_menit` | real | ya | Rata-rata durasi setelah capping IQR | 6.231283 | trip S3 |
| `trips_member` | integer | ya | Trip oleh member | 1 | trip S3 |
| `trips_ebike` | integer | ya | Trip memakai sepeda listrik | 0 | trip S3 |
| `trips_outlier` | integer | ya | Trip berdurasi di atas pagar IQR | 0 | turunan |
| `rasio_isi` | real | ya | sepeda_tersedia / capacity, 0..1 | - | turunan |

## dim_station (11 kolom)

| Kolom | Tipe | Boleh kosong | Deskripsi | Contoh | Sumber |
|---|---|---|---|---|---|
| `station_id` | text | tidak | Kode stasiun, mis. JC032 | JC137 | GBFS/trip |
| `live_station_id` | text | ya | ID stasiun pada feed GBFS | 2116635993049651742 | GBFS |
| `station_name` | text | tidak | Nama stasiun | Ferris Triangle Park | GBFS/trip |
| `wilayah` | text | tidak | Jersey City atau Hoboken | Jersey City | turunan |
| `capacity` | integer | ya | Jumlah dok | 12 | GBFS |
| `lat` | double precision | ya | Lintang | 40.69877 | GBFS/trip |
| `lng` | double precision | ya | Bujur | -74.09216 | GBFS/trip |
| `in_live_feed` | boolean | tidak | Stasiun ada di feed GBFS saat ini | True | turunan |
| `metode_pemetaan` | text | ya | Cara ID dipetakan | short_name | turunan |
| `updated_at` | timestamp with time zone | tidak | Waktu pembaruan | 2026-12-27 10:07:02.114695+00:00 | sistem |
| `wilayah_kode` | smallint | ya | Encoding: 0 Jersey City, 1 Hoboken | 0 | turunan |

## dim_date (9 kolom)

| Kolom | Tipe | Boleh kosong | Deskripsi | Contoh | Sumber |
|---|---|---|---|---|---|
| `tanggal` | date | tidak | Tanggal slot | 2026-07-01 | turunan |
| `tahun` | smallint | tidak | Tahun | 2026 | kalender |
| `kuartal` | smallint | tidak | Kuartal | 3 | kalender |
| `bulan` | smallint | tidak | Bulan 1-12 | 7 | kalender |
| `nama_bulan` | text | tidak | Nama bulan | Juli | kalender |
| `minggu_iso` | smallint | tidak | Nomor minggu ISO | 27 | kalender |
| `hari` | smallint | tidak | Hari, 0 = Senin | 2 | turunan |
| `nama_hari` | text | tidak | Nama hari | Rabu | kalender |
| `akhir_pekan` | boolean | tidak | Sabtu atau Minggu | False | turunan |

## weather_hourly (6 kolom)

| Kolom | Tipe | Boleh kosong | Deskripsi | Contoh | Sumber |
|---|---|---|---|---|---|
| `hour_ts` | timestamp without time zone | tidak | Awal jam, waktu New York | 2026-10-01 00:00:00 | Open-Meteo |
| `suhu_c` | real | ya | Suhu (C) | 18.0 | Open-Meteo |
| `hujan_mm` | real | ya | Curah hujan per jam (mm) | 0.0 | Open-Meteo |
| `angin_kmh` | real | ya | Kecepatan angin (km/jam) | 6.5 | Open-Meteo |
| `sumber_api` | text | tidak | archive atau forecast | archive | Open-Meteo |
| `loaded_at` | timestamp with time zone | tidak | Waktu baris dimuat | 2026-12-27 10:07:02.092113+00:00 | sistem |
