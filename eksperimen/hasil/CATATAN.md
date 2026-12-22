Hasil eksperimen ETL vs ELT (GitHub Actions run 50956593312, 22 Des 2026).
Lingkungan: runner ubuntu-latest, 4 vCPU, 16 GB RAM, Python 3.12, pandas 3.1, PostgreSQL 18 lokal (tanpa jaringan ke Supabase).
Beban: trip Oktober-November 2026 (196.122 baris mentah pada skala 100%), cuaca per jam. 3 ulangan per kombinasi; kolom *_rata dan *_std.
Hasil tabel fakta ETL dan ELT identik (checksum sama) di semua skala dan ulangan.
