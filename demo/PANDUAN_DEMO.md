# Panduan peragaan: upload file, dashboard berubah

File dummy: `demo/contoh/data_dummy_januari.csv`, 1.010 baris fiktif tanggal 20-21 Januari 2027 dengan skema Citi Bike.
Seribu baris sah dan sepuluh sengaja rusak (4 duplikat, 3 durasi negatif, 3 lebih dari 24 jam).

## Jalannya
1. Buka https://github.com/rafiptrnto/citibike-jc-pipeline/upload/main/demo/data
2. Seret `data_dummy_januari.csv`, lalu **Commit changes**.
3. Tab **Actions** -> **Demo data baru (presentasi)**. Dua job, `etl` dan `elt`, berjalan bersamaan.
   Halaman ringkasannya menampilkan jumlah baris tiap tahap dan total trip sebelum dan sesudah.
4. Di dashboard ETL dan ELT: titik tiga -> **Refresh data**. Trip Keluar naik dari 196.031 menjadi 197.031.
   Angka awal akan lebih besar bila file Desember yang asli sudah terbit; selisihnya tetap 1.000.

   "Data Terakhir Masuk" menjadi 21 Jan 2027, dan grafik trip harian menarik garis lurus dari 30 November ke 20 Januari
   karena tidak ada data trip di antaranya.

Job selesai sekitar 1,5 menit (diuji 1 Januari 2027).

## Membersihkan (wajib setelah selesai)
Hapus file itu dari `demo/data/` di GitHub. Workflow yang sama berjalan dan mengosongkan data dummy dari kedua warehouse.
Setelah job selesai, **Refresh data** lagi di kedua dashboard; tanpa itu angka lama masih tampil dari cache.
Cadangan: Actions -> Demo data baru -> Run workflow -> `bersihkan`.

## Aturan file
- Tepat satu file .csv di `demo/data/`, pemisah koma, kolom sama dengan contoh, paling banyak 20.000 baris.
- Tanggal di Januari 2027, format `2027-01-20 08:15:00`; ID stasiun yang sudah ada.
- Sunting dengan Notepad atau VS Code. Excel berbahasa Indonesia mengganti koma menjadi titik koma dan mengubah format tanggal.
- File yang salah ditolak sebelum database disentuh.

Dashboard ETL vs ELT tidak berubah karena berisi hasil eksperimen, bukan jumlah trip.
Uji tanpa database: `python -m demo.jalankan_demo --dry-run`.
