# Panduan demo: data baru masuk, dashboard langsung memakai angka terbaru

File dummy: `demo/data/JC-202612-DEMO-tripdata.csv` (200 perjalanan fiktif, 1-14 Des 2026, skema Citi Bike asli).
File ini sudah ada di repo, jadi tidak perlu ditaruh di mana pun.

## Sebelum presentasi (H-1)
1. GitHub -> tab **Actions** -> **Demo data baru (presentasi)** -> Run workflow -> aksi `dry-run`. Pastikan hijau.
2. Buka dashboard ETL dan ELT, catat angka kartu "Total Trip" dan grafik tren sebagai "sebelum".

## Saat demo
1. Tunjukkan file dummy (200 baris) dan dashboard "sebelum".
2. Actions -> **Demo data baru** -> Run workflow -> aksi `muat`. Selesai ±1-2 menit; log menampilkan
   Extract -> Transform -> Load untuk ETL (Python) dan ELT (SQL di database).
3. Di Looker Studio: tombol titik tiga -> **Refresh data**. Angka berubah (total trip +200, tren Des 1-14 muncul).
4. Jelaskan: tidak ada pengaturan manual; jalur yang dipakai sama dengan pipeline harian.

## Setelah demo (WAJIB)
Run workflow dengan aksi `bersihkan`, supaya data dummy hilang dan file Desember asli bisa dimuat
saat terbit awal Januari. Jalankan sebelum 1 Januari.

## Lewat terminal (opsional)
`DATABASE_URL=... python -m demo.jalankan_demo --etl` (atau `--elt`), dan `python -m demo.bersihkan_demo --etl|--elt`.
