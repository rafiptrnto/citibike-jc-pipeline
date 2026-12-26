# Status per 26 Des 2026 15:50 WIB dan sisa pekerjaan

## Sudah selesai (terverifikasi)
- Pipeline ETL dan ELT sehat: sejak 22 Des 0 run streaming gagal (ETL 144-147 run/hari, ELT 148/hari). Perbaikan yang dipasang: lock/statement timeout di `dash.refresh_all()`, refresh tiap 30 menit dan dilewati bila putaran lambat, koneksi DB dicoba ulang 4x, VACUUM + autovacuum agresif di tabel fakta kedua DB.
- Dashboard Looker ETL dan ELT: judul bergaya temuan, kartu KPI 2-5 (14 hari terakhir + pembanding), kontrol granularitas Harian/Mingguan/Bulanan (parameter "Granularitas Waktu" + field "Tanggal (Granular)").
- ML (`ml/latih_model.py`, workflow `ml.yml`): model sama (HistGradientBoosting) dilatih dari ETL dan ELT; hasil di tabel `ml_hasil` (ETL: `public.ml_hasil`, ELT: `elt.ml_hasil`). Lihat `handoff/HASIL_ANGKA.md`.
- Eksperimen ETL vs ELT terkontrol (`eksperimen/bandingkan.py`, workflow `eksperimen.yml`, PostgreSQL lokal di runner): 4 skala x 3 ulangan, hasil di `eksperimen/hasil/ringkasan.csv`.
- Paket demo data baru (`demo/`, workflow `demo-data.yml`): file dummy 200 baris, pemuat ETL/ELT lewat jalur asli, pembersih, dry-run. Hanya dry-run lokal yang diuji.

## BELUM dikerjakan / belum teruji (urut prioritas)
1. Uji live demo ke DB asli di jam sepi (aksi `muat`, cek dashboard, lalu `bersihkan`; WAJIB bersihkan sebelum 1 Jan agar file Desember asli tidak dilewati). Setelah itu pastikan jumlah baris fakta kembali seperti semula.
2. Dashboard pembanding ke-3 (Looker Studio): sumber = Google Sheet berisi (a) hasil eksperimen terkontrol, (b) statistik log produksi, (c) metrik ML. Perlu pengguna membagikan akses Sheet/Looker. Beri label dua sumber: "Eksperimen terkontrol (data real, DB terisolasi)" dan "Produksi (warehouse Supabase)". Sertakan kesimpulan "mana lebih baik" per beban kerja + batasan.
3. Perbaikan dashboard sesuai Section 8: histogram % slot kosong per stasiun, grafik stasiun mengikuti filter Tanggal/Tipe Hari/Wilayah (tambah kolom tanggal/tipe hari ke view stasiun), halaman 2 "Analisis Detail", catatan alasan sumber ETL vs ELT, label "Data Terakhir Masuk (waktu New York)" + kartu "Snapshot terakhir (WIB)", pembanding kartu Trip Keluar, screenshot pengaturan koneksi, screenshot semua halaman, >=3 insight.
4. Laporan PDF 20-40 halaman `TUBES_BIGDATA_101032300076_101032300181.pdf` (12 bagian, diagram arsitektur 6 komponen, pembagian kontribusi, lampiran, pengakuan penggunaan AI).
5. Jurnal (IEEE dua kolom, Indonesia, 6-8 hal; referensi nyata saja).
6. Slide presentasi 10 menit + Q&A, panduan video demo 8-12 menit, README akhir, uji ulang repo dari clone bersih.
7. Tambahkan Fandy sebagai collaborator GitHub. Artifact data lake Bagian I (retensi 14 hari sejak 8 Des) mungkin sudah kedaluwarsa; angka laporan Bagian I outdated setelah pemotongan 1 Okt.
8. Pengguna masih harus menutup tab Chrome sisa (Supabase settings, duplikat view) secara manual.

## Jadwal sisa
26-27 Des: butir 1-3. 27 Des: butir 4-6 (draf). 28 Des: latihan presentasi, finalisasi, uji repo. 29 Des: presentasi (perkiraan). 30 Des: kirim (rekomendasi H-1). Batas 31 Des 21:00 WIB.

## Catatan batasan yang HARUS jujur di laporan/jurnal
- Data trip Desember belum tersedia; Des 1-14 hanya punya cuaca.
- Eksperimen terkontrol: DB lokal tanpa latensi jaringan; transform ETL menghitung fitur tambahan (normalisasi dll.) yang tak dihitung ELT, jadi waktu transform tidak persis setara; checksum hanya pada kolom bersama.
- Memori DB Supabase tidak bisa diukur; hanya di eksperimen lokal (PSS proses Python + PostgreSQL).
- R² model ML ~0,43 (data per 30 menit banyak nol); data uji sampai 30 Nov.
- Artifact eksperimen per-run tidak bisa diunduh dari sesi web; hanya ringkasan rata-rata/simpangan baku di repo.
