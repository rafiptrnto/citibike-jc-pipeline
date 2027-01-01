# Log

Ekspor dari tabel log kedua warehouse, 28 Desember 2026. Waktu berakhiran `_wib` adalah WIB.

| Berkas | Tabel asal | Isi |
|---|---|---|
| `etl_extract_log.csv` | `etl_extract_log` | Sumber, baris, kolom, ukuran, durasi extract |
| `etl_log_run.csv` | `etl_log_run` | Status dan jumlah baris tiap job |
| `etl_validasi.csv` | `etl_validasi` | Aturan validasi sebelum dan sesudah transform |
| `etl_profil_missing.csv` | `etl_profil_missing` | Nilai kosong per kolom |
| `etl_quality_check.csv` | `etl_quality_check` | 23 pemeriksaan setelah load (pemeriksaan terakhir) |
| `elt_load_batch.csv` | `raw_elt.load_batch` | Jumlah baris diambil dan tersimpan per batch |
| `elt_load_log.csv` | `meta.load_log` | Metadata tabel mentah |
| `elt_transform_log.csv` | `meta.transform_log` | Durasi tiap skrip SQL |
| `elt_validasi.csv` | `meta.validasi` | Sembilan pemeriksaan ELT |
| `elt_run_log.csv` | `elt.run_log` | Status tiap job ELT |

Log streaming berisi ribuan baris, jadi hanya putaran terbaru yang disertakan (100 putaran; untuk extract GBFS sekitar 60 catatan). Job selain streaming disertakan semua. Log yang gagal tidak dihapus. Hasil eksperimen ada di `eksperimen/hasil/`.
