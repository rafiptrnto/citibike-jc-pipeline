# Pipeline ETL dan ELT Citi Bike Jersey City

Tugas Besar Big Data Ganjil 2026/2027, Kelompok 14: Herpratama Rafi Putranto (101032300076) dan Fandy Rifky Melani Saputra (101032300181).

Perbandingan pipeline ETL dan ELT pada data sepeda berbagi Citi Bike Jersey City dan Hoboken: tiga sumber data (trip CSV, GBFS JSON, cuaca JSON), dua warehouse PostgreSQL, tiga dashboard, dan satu eksperimen terkontrol.

| | |
|---|---|
| Dashboard | [ETL vs ELT](https://datastudio.google.com/reporting/f96bca77-b304-4717-bd5f-24da91ac03d6), [ETL](https://datastudio.google.com/reporting/219f29f2-c0fc-4210-95a2-7d35980fd43b), [ELT](https://datastudio.google.com/reporting/247d3ce1-e284-4497-96a1-5c62ea195472) |
| Hasil eksperimen | [eksperimen/hasil/ringkasan.csv](eksperimen/hasil/ringkasan.csv) |
| Dokumen | [Arsitektur](docs/arsitektur.md), [ERD](docs/ERD.md), [kamus data](docs/kamus_data.md), [DDL](sql/ddl_etl.sql), [query analitik](sql/analytics_queries.sql) |

![Arsitektur sistem](docs/gambar/arsitektur.png)

## Struktur repository

```
citibike-jc-pipeline/
├── README.md
├── requirements.txt        library pipeline (requirements-ml.txt untuk machine learning)
├── .env.example            contoh alamat database; salin menjadi .env
├── data/
│   ├── siapkan_data.py     mengunduh data mentah dan membuat hasil transform tanpa database
│   ├── masuk/              file trip bulanan yang ditaruh manual; dibaca pipeline harian
│   ├── raw/                hasil extract asli; potongan tiap sumber di raw/contoh/
│   └── processed/          hasil transform ETL Oktober dan November 2026
├── etl/                    extract.py, transform.py, validate.py, load.py, quality.py, run_etl.py, loop.py
├── elt/                    extract_load.py, extract.py, load.py, transform.py, mart.py, run_elt.py, loop.py
├── sql/
│   ├── ddl_etl.sql         DDL lengkap warehouse ETL
│   ├── analytics_queries.sql   delapan query analitik
│   ├── 001 sampai 005      skrip penyiapan skema
│   └── elt/                00 (skema) sampai 06 (metadata): staging, join, fitur, mart, validasi
├── logs/                   ekspor log extract, transform, load, dan validasi
├── notebooks/              eksplorasi dan visualisasi data (hasil sudah ditampilkan)
├── dashboard/              tautan dan tangkapan layar dashboard
├── docs/                   diagram arsitektur, ERD, kamus data
├── eksperimen/             eksperimen ETL vs ELT dan hasilnya
├── ml/, banding/           model prediksi dan pengisi dashboard pembanding
├── tests/                  uji unit (tanpa database)
└── .github/workflows/      penjadwalan otomatis
```

## Menjalankan dari kondisi bersih

Kebutuhan: Python 3.12, `psql`, dan dua database PostgreSQL 15 ke atas yang kosong (satu untuk ETL, satu untuk ELT). Perintah memakai bash; di Windows gunakan Git Bash.

**1. Pasang library dan jalankan uji unit**

```bash
git clone https://github.com/rafiptrnto/citibike-jc-pipeline && cd citibike-jc-pipeline
pip install -r requirements.txt && python -m pytest -v
```

**2. Isi alamat database**

```bash
cp .env.example .env            # lalu isi DATABASE_URL dan DATABASE_URL_ELT
set -a; . ./.env; set +a
export BULAN_AWAL=202610        # cakupan laporan: mulai Oktober 2026
```

**3. Siapkan skema.** Di luar Supabase, buat dulu role `anon`: `psql -d "$DATABASE_URL" -c "create role anon nologin"`.

```bash
psql -d "$DATABASE_URL" -f sql/001_etl_schema.sql -f sql/003_etl_fitur.sql -f sql/004_etl_validasi_dim_date.sql
psql -d "$DATABASE_URL_ELT" -f sql/002_elt_schema.sql
DATABASE_URL="$DATABASE_URL_ELT" python -m elt.mart --siapkan
```

**4. Pipeline ETL** (extract, transform, validasi, load)

```bash
python -m etl.run_etl weather && python -m etl.run_etl trips
python -m etl.run_etl stream && python -m etl.run_etl quality
```

**5. Pipeline ELT** (load mentah, lalu transformasi SQL)

```bash
export DATABASE_URL="$DATABASE_URL_ELT"
python -m elt.run_elt batch 202610 && python -m elt.run_elt batch 202611
python -m elt.run_elt stream && python -m elt.run_elt harian
```

Langkah ini diuji pada 28 Desember 2026 dari database lokal kosong dan selesai dalam beberapa menit. Hasil yang diharapkan untuk Oktober dan November 2026: 196.122 trip mentah, 196.031 trip bersih, dan 316.224 baris fakta berdata trip, sama di ETL dan ELT. Perintah `trips` memuat setiap bulan yang sudah terbit, jadi jumlahnya bertambah setelah berkas Desember terbit.

Pilihan lain:

- `python data/siapkan_data.py 202610 202611`: data mentah dan hasil transform saja, tanpa database.
- `python -m elt.extract_load 202610`: hanya memuat data mentah ELT.
- `psql -d "$DATABASE_URL" -f sql/analytics_queries.sql`: delapan query analitik.
- Eksplorasi data: [notebooks/eksplorasi_visualisasi.ipynb](notebooks/eksplorasi_visualisasi.ipynb).
- Dashboard: lihat [dashboard/README.md](dashboard/README.md).

Di GitHub Actions, `DATABASE_URL` dan `DATABASE_URL_ELT` disimpan sebagai *repository secret*.

## Pipeline ETL

Pipeline **ETL** (Extract → Transform → Load) yang berjalan otomatis di GitHub Actions. Data diambil dari tiga sumber, dibersihkan dan diolah di Python, lalu **hanya data yang sudah bersih** dimuat ke Supabase (PostgreSQL). Tidak ada input manual.

```
Trip data S3 (bulanan) ┐
GBFS station_status    ├─► GitHub Actions: extract.py ─► transform.py (R1–R7) ─► load.py ─► Supabase ETL
GBFS station_info      │                                                                 (fact_station_30min,
Open-Meteo (cuaca)     ┘                                                                  dim_station, weather_hourly)
```

### Aturan transformasi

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
| `etl-daily.yml` | Saat isi `data/masuk/` atau kode ETL berubah; cron harian cadangan | Uji unit, cuaca 10 hari terakhir, file trip bulan baru (inkremental), uji kualitas |
| `etl-stream.yml` | Manual | Satu snapshot GBFS untuk uji |
| `elt-loop.yml` | Sama dengan `etl-loop.yml` | Stream dan job harian ELT |
| `elt-daily.yml` | Saat isi `data/masuk/` berubah; manual | Uji unit, cuaca, file trip bulan baru, staging, mart, validasi |
| `ml.yml` | Harian | Latih model dan isi dashboard pembanding |
| `eksperimen.yml` | Manual | Eksperimen ETL vs ELT |
| `tests.yml` | Setiap push | Uji unit |

Cron GitHub `*/10` tidak berjalan di repo ini, jadi jeda 10 menit diatur di dalam runner dan run berikutnya dipicu lewat `workflow_dispatch` (diizinkan untuk `GITHUB_TOKEN`).

File trip bulanan diambil dari server Citi Bike. File yang ditaruh di [data/masuk/](data/masuk/) diproses lewat job harian yang sama; bila diganti diproses ulang, bila dihapus datanya ditarik dari kedua warehouse.

Semua job aman dijalankan ulang (upsert + snapshot yang sudah diproses dilewati). Setiap job tercatat di tabel `etl_log_run`; uji kualitas di `etl_quality_check`. Jika job gagal, GitHub mengirim email.

## Pipeline ELT

Pipeline **ELT** memakai sumber yang sama dengan ETL, tetapi dimuat mentah dulu lalu ditransformasi dengan SQL di database. Datanya ada di **project Supabase terpisah** (`citibike-elt`, secret GitHub `DATABASE_URL_ELT`) karena paket gratis dibatasi 500 MB per project. Rentang data ELT sama dengan ETL (1 Oktober 2026 s.d. sekarang), dan kedua pipeline berjalan sendiri-sendiri.

| Bagian | Isi |
|---|---|
| `elt/extract.py` | Mengambil data apa adanya (trip, GBFS JC/HB, cuaca), semua nilai tetap teks |
| `elt/load.py` | `COPY` ke schema `raw_elt` (append-only) + log `load_batch`; retensi raw/silver status GBFS 2 hari |
| `elt/transform.py` | Transformasi SQL di PostgreSQL: silver (`trips_clean`, `gbfs_status_clean`), gold (`dim_station`, `weather_hourly`, `fact_station_30min`) |
| `elt/mart.py`, `sql/elt/*.sql` | Lapisan staging, mart, dan meta: imputasi, outlier, fitur, agregat, validasi, metadata load |
| `elt/run_elt.py` | Integrasi E → L → T: `batch YYYYMM`, `stream`, `harian`, `backfill-stream FILE...` |
| `elt/loop.py` | Loop tiap 10 menit di runner GitHub Actions (`elt-loop.yml`); `elt-daily.yml` untuk job harian |
| `sql/002_elt_schema.sql` | Skema ELT (`raw_elt`, `elt`) |

Tabel fakta ETL dan ELT menghasilkan angka perjalanan yang identik untuk Oktober dan November 2026 (316.224 baris, 196.031 trip). Jumlah baris status stasiun sedikit berbeda karena ada snapshot yang terlewat di salah satu pipeline.

## Machine learning dan dashboard pembanding

`ml.yml` berjalan harian: melatih model yang sama dari kedua warehouse (`ml/latih_model.py`), menyimpan metrik ke `ml_hasil` dan prediksi trip 24 jam ke `ml_prediksi`, lalu mengisi `dash.banding` (`banding/kumpulkan.py`) untuk dashboard "ETL vs ELT". Eksperimen terkontrol ada di `eksperimen/` (workflow `eksperimen.yml`).

## Sumber data dan penggunaan AI

Data perjalanan dan status stasiun berasal dari Citi Bike ([NYCBS Data Use Policy](https://citibikenyc.com/data-sharing-policy)), data cuaca dari [Open-Meteo](https://open-meteo.com) (CC BY 4.0).

Sebagian kode, kueri, dan dokumentasi dibuat dengan bantuan AI generatif (Claude). Rinciannya tercantum pada halaman deklarasi di laporan akhir.
