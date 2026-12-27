Hasil eksperimen ETL vs ELT terbaru: GitHub Actions run 52095875914, 27 Des 2026 (`ringkasan.csv`).
Lingkungan: runner ubuntu-latest, Python 3.12, PostgreSQL lokal tanpa jaringan ke Supabase; spesifikasi lengkap ada di artifact run.
Beban: trip Oktober-November 2026 (196.122 baris mentah pada skala 100%), cuaca per jam dari `cuaca_okt_nov_2026.csv`. 3 ulangan per kombinasi; kolom *_rata dan *_std.
ELT kini mengerjakan fitur yang sama dengan ETL (imputasi, outlier, komposisi trip) dan menghasilkan staging + mart, sehingga lebih setara daripada run 22 Des.
Checksum tabel fakta beserta fitur trip ETL dan ELT sama di semua skala dan ulangan.
`ringkasan_22des.csv` = run 50956593312 (22 Des), sebelum transformasi ELT lengkap; hanya sebagai arsip.
