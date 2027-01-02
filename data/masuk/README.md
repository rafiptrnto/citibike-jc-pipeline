# File trip masuk

Taruh file trip bulanan di sini bila tidak diambil dari server Citi Bike. Pipeline harian ETL dan ELT membacanya seperti file dari server.

- Nama file: `JC-YYYYMM-citibike-tripdata.csv`, dengan 13 kolom yang sama seperti file asli dan pemisah koma.
- Hanya perjalanan yang dimulai pada bulan di nama file yang diproses.
- Menambah, mengganti, atau menghapus file di folder ini pada cabang `main` menjalankan `etl-daily.yml` dan `elt-daily.yml`.
- File yang diganti diproses ulang. File yang dihapus ditarik datanya dari kedua warehouse.
