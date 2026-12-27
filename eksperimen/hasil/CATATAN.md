Hasil eksperimen ETL vs ELT terbaru: GitHub Actions run 52098642399, 27 Des 2026 (`ringkasan.csv`).
Lingkungan: runner ubuntu-latest, Python 3.12, PostgreSQL lokal tanpa jaringan ke Supabase; spesifikasi lengkap ada di artifact run.
Beban: trip Oktober-November 2026 (196.122 baris mentah pada skala 100%), cuaca per jam dari `cuaca_okt_nov_2026.csv`. 3 ulangan per kombinasi; kolom *_rata dan *_std.
ELT kini mengerjakan fitur yang sama dengan ETL (imputasi, outlier, komposisi trip) dan menghasilkan staging + mart, sehingga lebih setara daripada run 22 Des.
Checksum tabel fakta beserta fitur trip ETL dan ELT sama di semua skala dan ulangan.
`ringkasan_22des.csv` = run 50956593312 (22 Des), sebelum transformasi ELT lengkap; hanya sebagai arsip.
Sumber daya: RAM = puncak PSS (sampel 0,1 detik); CPU = detik prosesor Python + PostgreSQL; tulis disk = write_bytes proses PostgreSQL; jaringan = lalu lintas loopback Python-database.
Waktu absolut berbeda dari run 52095875914 (17,42 s dan 10,98 s) karena mesin runner GitHub berbeda; bandingkan ETL dan ELT hanya di dalam run yang sama.
