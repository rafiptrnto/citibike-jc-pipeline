# Status per 2 Jan 2027 dan sisa pekerjaan

## Sudah selesai (terverifikasi)
- Pipeline ETL dan ELT sehat: sejak 22 Des 0 run streaming gagal (ETL 144-147 run/hari, ELT 148/hari). Perbaikan yang dipasang: lock/statement timeout di `dash.refresh_all()`, refresh tiap 30 menit dan dilewati bila putaran lambat, koneksi DB dicoba ulang 4x, VACUUM + autovacuum agresif di tabel fakta kedua DB.
- Dashboard Looker ETL dan ELT: judul bergaya temuan, kartu KPI 2-5 (14 hari terakhir + pembanding), kontrol granularitas Harian/Mingguan/Bulanan (parameter "Granularitas Waktu" + field "Tanggal (Granular)").
- ML (`ml/latih_model.py`, workflow `ml.yml`): model sama (HistGradientBoosting) dilatih dari ETL dan ELT; hasil di tabel `ml_hasil` (ETL: `public.ml_hasil`, ELT: `elt.ml_hasil`). Lihat `handoff/HASIL_ANGKA.md`.
- Eksperimen ETL vs ELT terkontrol (`eksperimen/bandingkan.py`, workflow `eksperimen.yml`, PostgreSQL lokal di runner): 4 skala x 3 ulangan, hasil di `eksperimen/hasil/ringkasan.csv`.
- Paket peragaan (`demo/`, workflow `demo-data.yml`), dirombak 1 Jan 2027: upload .csv ke `demo/data/` memuat data dummy (1.010 baris, 20-21 Jan 2027), menghapusnya membersihkan. Lolos uji di PostgreSQL lokal dan di GitHub/Supabase (1 Jan 2027: 196.031 -> 197.031, lalu dibersihkan).

- Tiga dashboard (ETL, ELT, ETL vs ELT) daring, lengkap dengan halaman sumber daya dan kualitas data.
- Eksperimen diulang 27 Des dengan pekerjaan ETL dan ELT yang setara; hasil 22 Des disimpan di `eksperimen/hasil/ringkasan_22des.csv`.
- Repo disusun sesuai panduan; langkah README diuji dari database kosong (28 Des).
- Draf laporan (39 halaman isi), slide 11 halaman, dan naskah video.

## Belum selesai
1. Isian laporan: porsi AI, pemeriksaan AI, pembagian kerja, refleksi, kota dan tanggal, tanda tangan.
2. Merekam video, lalu menempel tautannya di Lampiran G; melampirkan riwayat percakapan AI di Lampiran H.
3. Mengumpulkan lewat formulir sebelum Minggu 3 Jan 2027 pukul 21.00 WIB. Presentasi Rabu 6 Jan 2027.

## Catatan batasan yang HARUS jujur di laporan
- Data trip Desember belum terbit per 2 Jan 2027.
- Eksperimen terkontrol: DB lokal tanpa latensi jaringan, `fsync=off`, dan cara load berbeda (ETL `INSERT ... ON CONFLICT`, ELT `COPY`).
- Memori DB Supabase tidak bisa diukur; hanya di eksperimen lokal (PSS proses Python + PostgreSQL).
- R² model ML ~0,43 (data per 30 menit banyak nol); data uji sampai 30 Nov.
- Artifact eksperimen per-run tidak bisa diunduh dari sesi web; hanya ringkasan rata-rata/simpangan baku di repo.
