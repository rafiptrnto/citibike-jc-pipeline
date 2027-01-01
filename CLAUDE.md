# CLAUDE.md — Tugas Besar Big Data (Citi Bike Jersey City), Kelompok 14

Baca ini dulu, lalu `handoff/STATUS_DAN_TODO.md`. Bahasa kerja: Indonesia. Waktu selalu WIB (Asia/Jakarta).

## Proyek
- Anggota: Herpratama Rafi Putranto (NIM 101032300076), Fandy Rifky Melani Saputra (NIM 101032300181). Mata kuliah Big Data.
- Satu-satunya panduan resmi: `Tugas_Besar_Big_Data_Ganjil_2026_2027.docx` (ringkasannya di `handoff/PANDUAN_RINGKAS_TUBES.md`). Panduan lama `GANJIL_2627_TUGAS_BESAR_UAS_BIG_DATA.docx` TIDAK berlaku.
- Deadline resmi (pengumuman dosen 28 Des): Minggu 3 Jan 2027 pukul 21:00 WIB lewat form https://tel-u.ac.id/tubes-bigdata-tk47g06; terlambat = tidak diterima. Presentasi sementara 5-6 Jan 2027. Laporan wajib memakai template dosen.
- Dosen meminta: machine learning, 1 dashboard pembanding ETL vs ELT, dan file dummy demo. Jurnal DITIADAKAN (opsional).

## Aturan keras
1. JANGAN mengetik kredensial/password database. Pengguna yang mengetik sendiri. Secret hanya di GitHub Secrets: `DATABASE_URL` (ETL), `DATABASE_URL_ELT`.
2. Hanya alat gratis. Jangan mengubah pipeline streaming sampai stabil terganggu: pipeline ETL dan ELT HARUS tetap sehat dan data streaming terus bertambah sampai presentasi selesai (6 Jan 2027).
3. Pengguna sudah menyatakan setuju dengan langkah yang masuk akal ("lakukan saja"), tetapi tetap beri tahu apa yang dilakukan. Hal yang tak bisa dibatalkan: tanyakan dulu.
4. Penggunaan AI wajib diakui di laporan dan jurnal. Referensi harus nyata dan terverifikasi; jangan mengarang angka atau sitasi.
5. Commit memakai trailer `Co-Authored-By` dan `[skip ci]` pada commit dokumentasi/kode non-pipeline.

## Arsitektur (ringkas)
- GitHub Actions `etl-loop.yml` dan `elt-loop.yml` menjalankan `python -m etl.loop --menit 340` / `python -m elt.loop`, saling memicu, satu putaran tiap 10 menit (stream GBFS + job harian). Refresh ringkasan dashboard (`dash.refresh_all()`) tiap 30 menit.
- Dua warehouse Supabase (PostgreSQL 17, free): ETL `citibike-etl` (id `pwsloipzhvaextncbqdg`, schema `public`) dan ELT `citibike-elt` (id `brbufrldbinkdmcbdwwu`, schema `raw_elt`, `elt`). Data mulai 1 Okt 2026. Role baca-saja `looker_ro`; matview `dash.v_agg`, `dash.v_stasiun`, `dash.v_kpi`.
- Waktu `tanggal/waktu` di warehouse = waktu New York (Jersey City), bukan WIB.
- Data trip hanya sampai 30 Nov 2026 (file Desember belum terbit). Status slot streaming sejak ±17 Okt.

## Perintah
- Tes: `python -m pytest -q` (30 tes). ML: workflow `ml.yml`. Eksperimen: workflow `eksperimen.yml`. Demo: upload .csv ke `demo/data/` = muat, hapus = bersihkan (`demo-data.yml`, lihat `demo/PANDUAN_DEMO.md`).
- Dispatch workflow lewat REST: `gh api -X POST repos/rafiptrnto/citibike-jc-pipeline/actions/workflows/<file>/dispatches -f ref=main` (GraphQL diblokir di sesi Claude Code web).
- Cek kesehatan pipeline: tabel `public.etl_log_run` (job='stream') dan `elt.run_log` (job='elt_stream'); normal 6 run/jam, 0 gagal.
