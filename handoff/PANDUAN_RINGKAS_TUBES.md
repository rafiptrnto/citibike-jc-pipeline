# Ringkasan panduan Tugas Besar (Ganjil 2026/2027)
Dataset >=200.000 baris setelah preprocessing, >=12 kolom, >=2 sumber. Python 3.10+ untuk extract/transform ETL, SQL untuk ELT. Warehouse PostgreSQL. Dashboard Looker Studio. Kumpul via LMS + link repo Git.
Bagian I ETL: fungsi `extract_etl_source1()`/`extract_etl_source2()`, raw ke data/raw, log extract; transform (cleaning, standardisasi, enrichment, >=6 aturan validasi sebelum/sesudah); load (star schema, DDL `sql/ddl_etl.sql`, ERD, kamus data, >=8 query analitik, log load, idempoten).
Bagian II ELT: raw -> staging -> mart, kolom `_loaded_at`/`_source_file`, `meta.load_log`, skrip `sql/elt/01..04`.
Section 8: dashboard (lihat DASHBOARD_LOOKER.md).
Bagian IV eksperimen ETL vs ELT: waktu per tahap, end-to-end, memori puncak, penyimpanan, kualitas, kesamaan hasil, skalabilitas 25/50/75/100%, kemudahan perubahan; >=3 ulangan (rata-rata/std); spesifikasi lingkungan; diskusi/rekomendasi; keterbatasan.
Laporan PDF 20-40 halaman `TUBES_BIGDATA_<NIM1>_<NIM2>.pdf`, 12 bagian (diagram arsitektur enam komponen, pembagian kontribusi, lampiran). Struktur repo sesuai panduan. Video demo 8-12 menit. Presentasi 10 menit + Q&A.
Rubrik: ETL transform 20%, ELT 15%, dashboard 15%, ETL load 10%, perbandingan 10%, laporan/repo 10%, dataset 5%, arsitektur 5%, extract 5%, presentasi 5%; bonus +5.
Aturan akademik: penggunaan AI harus diakui di laporan (dan jurnal).
Catatan: ELT di repo memakai schema raw_elt/elt (bukan raw/staging/mart/meta persis seperti panduan) — cek kesesuaian penamaan; pemetaan perlu dijelaskan di laporan atau disesuaikan.
