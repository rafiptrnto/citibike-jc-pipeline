# Bagian tambahan

Isi folder ini berada di luar struktur dasar panduan, tetapi dipakai oleh laporan dan dashboard.

| Folder | Isi | Menjalankan |
|---|---|---|
| `eksperimen/` | Pengukuran ETL vs ELT pada empat ukuran data, tiga ulangan. Hasil: `eksperimen/hasil/ringkasan.csv` | Workflow `eksperimen.yml` |
| `ml/` | Model prediksi trip yang dilatih dari kedua warehouse | Workflow `ml.yml`, harian |
| `banding/` | Mengisi tabel dashboard pembanding ETL vs ELT | Workflow `ml.yml`, harian |

Library tambahan: `pip install -r tambahan/requirements-ml.txt`.
