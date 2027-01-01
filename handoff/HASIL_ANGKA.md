> USANG: angka eksperimen di berkas ini berasal dari run 22 Des 2026, sebelum pekerjaan ELT disetarakan dengan ETL. Pakai `eksperimen/hasil/ringkasan.csv` (27 Des 2026).

# Angka hasil (sumber: tabel ml_hasil kedua DB, eksperimen run GitHub 50956593312, log produksi 15-22 Des)

## ML (prediksi trip keluar per stasiun per 30 menit; latih < 16 Nov, uji >= 16 Nov; baris latih 238.464, uji 77.760)
| | ETL | ELT | Baseline (rata-rata stasiun x jam) |
|---|---|---|---|
| MAE | 0,505 | 0,502 | 0,561 |
| RMSE | 0,855 | 0,856 | - |
| R2 | 0,433 | 0,431 | 0,288 |
| Waktu latih (s) | 1,52 | 1,94 | - |

## Eksperimen terkontrol (4 vCPU, 16 GB, PostgreSQL 18 lokal, 3 ulangan; skala 100% = 196.031 baris bersih, 91 dibuang)
| | ETL | ELT |
|---|---|---|
| Waktu total (s) | 15,45 | 6,90 |
| Extract / Transform / Load (s) | 0,16 / 1,01 / 14,25 | 0,19 / 4,96 / 1,71 |
| Memori puncak Python / PostgreSQL / total (MB) | 351 / 211 / 556 | 227 / 190 / 412 |
| Penyimpanan (MB) | 63 | 137 |
Waktu ETL hampir konstan antar skala (14,7 -> 15,5 s) karena beban dominan = upsert grid 316.224 baris; ELT naik 3,6 -> 6,9 s. Tabel fakta identik (checksum sama) di semua 12 kombinasi. Detail semua skala: `eksperimen/hasil/ringkasan.csv`.

## Produksi (Supabase, 7 hari sampai 22 Des)
| | ETL | ELT |
|---|---|---|
| Streaming sukses | 869 | 1.036 |
| Waktu per snapshot (~108 baris) | 0,6 s | 7,6 s |
| Streaming gagal | 10 (timeout) | 0 |
| Job cuaca gagal | 8 dari 14 | 0 dari 7 |
| Ukuran DB | 271 MB | 235 MB |
Kegagalan ETL berkaitan dengan kekurangan sumber daya DB gratis (diperbaiki 18-22 Des). Sejak 22 Des: 0 gagal.

> KOREKSI 27 Des 2026: "Waktu per snapshot" ETL 0,6 s TIDAK VALID. Kolom `selesai` memakai `now()` (awal transaksi), jadi hanya mengukur tahap extract. Pakai kolom `durasi_detik` yang diukur sejak perbaikan. Angka eksperimen terkontrol juga akan diganti karena transform ELT kini lengkap.

## Kesimpulan sementara (untuk dashboard/laporan)
Batch besar: ELT lebih cepat dan lebih hemat memori total, tetapi menyimpan raw (penyimpanan ~2x). Streaming kecil: ETL lebih cepat per snapshot, tetapi pada DB gratis lebih rentan timeout. Hasil data identik. Rekomendasi bergantung beban kerja.
