# Catatan Looker Studio

Edit URL ETL: https://lookerstudio.google.com/reporting/219f29f2-c0fc-4210-95a2-7d35980fd43b/page/HbXFG/edit
Edit URL ELT: https://lookerstudio.google.com/reporting/247d3ce1-e284-4497-96a1-5c62ea195472/page/HbXFG/edit
Sumber data: ETL-Agregat 3406de90-0767-4883-b8c9-4bda05f61391; ELT-Agregat f4617943-aa71-43ec-bdbe-47c18f8c7d47; ETL-Stasiun 152d8ecc-a577-4630-bd02-6fe9b4e4bcb3; ELT-Stasiun f894e8c7-2d02-41ee-b035-23627ff80419 (koneksi PostgreSQL ke matview `dash.*`, role `looker_ro`).
Data freshness 15 menit; penonton: titik tiga -> Refresh data.

## Section 8 panduan (kriteria dashboard)
Koneksi live + screenshot pengaturan koneksi; 3-6 kartu KPI dengan definisi DAN pembanding; >=1 tren waktu dengan granularitas bisa diubah; >=1 distribusi (histogram/boxplot) dan >=1 perbandingan; >=3 filter yang memengaruhi semua visual terkait; judul bergaya temuan, warna konsisten, satuan/periode, nyatakan sumber (tabel ETL atau mart ELT) dan alasannya; halaman: Executive Summary, Detailed Analysis, Data Quality & Pipeline (bonus). Laporan: screenshot tiap halaman + >=3 insight.

## Pelajaran GUI (otomasi browser)
- Pilih chart dengan mengklik badannya lalu verifikasi panel; klik badan chart membuat cross-filter, hapus dengan Reset di bilah filter.
- Parameter dimasukkan dari daftar field; tekan Escape untuk menutup autocomplete sebelum Save; tipe field harus Date untuk granularitas (kalau tidak: "Too Many Rows"). Chart -> Style -> Missing data -> Linear interpolation.
- Grafik top-10 stasiun memakai sumber "Stasiun" (tanpa kolom tanggal/tipe hari), jadi hanya filter Wilayah yang berpengaruh; kartu KPI 2-5 terkunci 14 hari terakhir.
- Pengguna harus mengetik password DB sendiri bila membuat sumber data baru.
