# Pipeline ETL dan ELT Citi Bike Jersey City

Tugas Besar Big Data Ganjil 2026/2027, Kelompok 14: Herpratama Rafi Putranto (101032300076) dan Fandy Rifky Melani Saputra (101032300181).

Pipeline **ETL** (Extract → Transform → Load) yang berjalan otomatis di GitHub Actions. Data diambil dari tiga sumber, dibersihkan dan diolah di Python, lalu **hanya data yang sudah bersih** dimuat ke Supabase (PostgreSQL). Tidak ada input manual.

```
Trip data S3 (bulanan) ┐
GBFS station_status    ├─► GitHub Actions: extract.py ─► transform.py (R1–R7) ─► load.py ─► Supabase ETL
GBFS station_info      │                                                                 (fact_station_30min,
Open-Meteo (cuaca)     ┘                                                                  dim_station, weather_hourly)
```

## Struktur

| File | Isi |
|---|---|
| `etl/config.py` | URL sumber, zona waktu, batas aturan transformasi |
| `etl/extract.py` | Mengambil GBFS, file trip bulanan dari S3, cuaca Open-Meteo |
| `etl/transform.py` | Tujuh aturan transformasi (tanpa akses jaringan/database, bisa diuji) |
| `etl/load.py` | Upsert ke Supabase, log, penanda file yang sudah dimuat |
| `etl/quality.py` | Uji kualitas data setelah load |
| `etl/run_etl.py` | Integrasi E → T → L per job + pencatatan log |
| `etl/loop.py` | Loop tiap 10 menit di runner GitHub Actions |
| `tests/test_transform.py` | Uji unit setiap aturan transformasi |
| `sql/001_etl_schema.sql` | Skema tabel target |
| `notebooks/backfill_streaming_colab.ipynb` | Memuat snapshot lama dari Drive (sekali jalan) |

## Aturan transformasi

| Kode | Aturan | Fungsi |
|---|---|---|
| R1 | Hanya stasiun JC/HB yang aktif (`is_installed = 1`, kapasitas > 0) | `transform_station_info`, `transform_status_snapshot` |
| R2 | ID live (`short_name`) dipetakan ke ID historical; cadangan lewat nama | `transform_station_info`, `petakan_stasiun_trip` |
| R3 | Waktu ke America/New_York, dibulatkan ke slot 30 menit | `utc_ke_lokal`, `ke_slot` |
| R4 | Buang duplikat `ride_id` dan pasangan `snapshot_time` + `station_id` | `bersihkan_trips`, `transform_status_snapshot` |
| R5 | Buang perjalanan < 1 menit atau > 24 jam | `bersihkan_trips` |
| R6 | Agregasi per stasiun per 30 menit (trip, net flow, ketersediaan, kosong/penuh) | `agregasi_trips`, `aggregate_snapshots`, `gabung_status` |
| R7 | Gabung cuaca per jam | `transform_weather`, `gabung_cuaca` |

## Jadwal otomatis

| Workflow | Jadwal | Isi |
|---|---|---|
| `etl-loop.yml` (utama) | Memicu dirinya sendiri tiap ±5,7 jam; cron 6 jam sebagai cadangan | Stream tiap 10 menit + job harian sekali sehari setelah 06.00 UTC (`etl/loop.py`) |
| `etl-daily.yml` | Setiap kode ETL berubah; cron harian cadangan | Uji unit, cuaca 10 hari terakhir, file trip bulan baru (inkremental), uji kualitas |
| `etl-stream.yml` | Manual | Satu snapshot GBFS (uji/demo) |
| `tests.yml` | Setiap push | Uji unit |

Cron GitHub `*/10` tidak berjalan di repo ini, jadi jeda 10 menit diatur di dalam runner dan run berikutnya dipicu lewat `workflow_dispatch` (diizinkan untuk `GITHUB_TOKEN`).

Semua job aman dijalankan ulang (upsert + snapshot yang sudah diproses dilewati). Setiap job tercatat di tabel `etl_log_run`; uji kualitas di `etl_quality_check`. Jika job gagal, GitHub mengirim email.

## Pipeline ELT (Minggu 11)

Pipeline **ELT** memakai sumber yang sama dengan ETL, tetapi dimuat mentah dulu lalu ditransformasi dengan SQL di database. Datanya ada di **project Supabase terpisah** (`citibike-elt`, secret GitHub `DATABASE_URL_ELT`) karena paket gratis dibatasi 500 MB per project. Rentang data ELT sama dengan ETL (1 Oktober 2026 s.d. sekarang), dan kedua pipeline berjalan sendiri-sendiri.

| Bagian | Isi |
|---|---|
| `elt/extract.py` | Mengambil data apa adanya (trip, GBFS JC/HB, cuaca), semua nilai tetap teks |
| `elt/load.py` | `COPY` ke schema `raw_elt` (append-only) + log `load_batch`; retensi raw/silver status GBFS 2 hari |
| `elt/transform.py` | Transformasi SQL di PostgreSQL: silver (`trips_clean`, `gbfs_status_clean`), gold (`dim_station`, `weather_hourly`, `fact_station_30min`) |
| `elt/mart.py`, `sql/elt/*.sql` | Lapisan staging, mart, dan meta: imputasi, outlier, fitur, agregat, validasi, metadata load |
| `elt/run_elt.py` | Integrasi E → L → T: `batch YYYYMM`, `stream`, `harian`, `backfill-stream FILE...` |
| `elt/loop.py` | Loop tiap 10 menit di runner GitHub Actions (`elt-loop.yml`); `elt-run.yml` untuk batch bulanan manual |
| `sql/002_elt_schema.sql` | Skema ELT (`raw_elt`, `elt`) |
| `notebooks/backfill_streaming_elt_colab.ipynb` | Memuat snapshot streaming lama dari Drive ke ELT (sekali jalan) |

Hasil verifikasi pada 29 Nov 2026: `elt.fact_station_30min` dan `public.fact_station_30min` (ETL) sama untuk Juli sampai Oktober, dan selisih November hanya satu slot waktu (108 baris) akibat celah pada sumber snapshot.

## Machine learning dan dashboard pembanding

`ml.yml` berjalan harian: melatih model yang sama dari kedua warehouse (`ml/latih_model.py`), menyimpan metrik ke `ml_hasil` dan prediksi trip 24 jam ke `ml_prediksi`, lalu mengisi `dash.banding` (`banding/kumpulkan.py`) untuk dashboard "ETL vs ELT". Eksperimen terkontrol ada di `eksperimen/` (workflow `eksperimen.yml`).

## Dokumen

[Arsitektur](docs/arsitektur.md), [ERD](docs/ERD.md), [kamus data](docs/kamus_data.md), [DDL](sql/ddl_etl.sql), [query analitik](sql/analytics_queries.sql).

## Menyiapkan database dari kosong

```bash
psql "$DATABASE_URL" -f sql/001_etl_schema.sql -f sql/003_etl_fitur.sql -f sql/004_etl_validasi_dim_date.sql
psql "$DATABASE_URL_ELT" -f sql/002_elt_schema.sql
DATABASE_URL="$DATABASE_URL_ELT" python -m elt.mart --siapkan
```

Skema memakai role `anon` bawaan Supabase; pada PostgreSQL biasa jalankan dulu `create role anon nologin`. Matview dashboard dijelaskan di `sql/dashboard_views.md`.

## Menjalankan

```bash
pip install -r requirements.txt
python -m pytest -v                         # uji unit, tanpa database
export DATABASE_URL="postgresql://..."      # Supabase > Connect > Session pooler
python -m etl.run_etl stream                # atau: daily | weather | trips | quality
```

Di GitHub, `DATABASE_URL` disimpan sebagai *repository secret* (Settings → Secrets and variables → Actions).
