# Tabel ringkasan dashboard (skema `dash`)
Materialized view `dash.v_agg`, `dash.v_stasiun`, dan `dash.v_kpi` di ETL (sumber `public.*`) dan ELT (sumber `elt.*`),
disegarkan tiap 30 menit oleh `etl/loop.py` dan `elt/loop.py` lewat `select dash.refresh_all()`.
Looker Studio membaca hanya skema ini memakai akun `looker_ro` (hanya SELECT, timeout 60 dtk).


## dash.refresh_all() (dengan batas tunggu)

```sql
create or replace function dash.refresh_all() returns void language plpgsql as $$
begin
  set local lock_timeout = '15s';      -- jangan menunggu kunci lama (mis. saat Looker sedang membaca)
  set local statement_timeout = '120s';
  refresh materialized view dash.v_agg;
  refresh materialized view dash.v_stasiun;
  refresh materialized view dash.v_kpi;
end $$;
```

Catatan: kolom `trips_keluar` di `v_agg` memakai `sum(f.trips_keluar)::integer` tanpa COALESCE (NULL = data trip belum terbit).

## dash.v_stasiun (satu baris per stasiun per hari)

Definisi lengkap ada di `sql/005_dash_v_stasiun_harian.sql`. Kolom `tanggal`, `tipe_hari`, dan `wilayah` membuat grafik
stasiun mengikuti ketiga filter dashboard. Kolom `kelompok_kosong` dipakai untuk histogram di halaman Analisis Detail.
Di Looker Studio persentase dihitung dengan field `Persen Slot Kosong` = `SUM(n_kosong) / SUM(n_status) * 100` dan
`Persen Slot Penuh` = `SUM(n_penuh) / SUM(n_status) * 100`; jangan menjumlah `pct_kosong` atau `pct_penuh`.

## Tabel dash.banding (dashboard ETL vs ELT)

Diisi `tambahan/banding/kumpulkan.py` lewat workflow `ml.yml` (harian). Kolom `bagian` memilih isi tiap grafik:

| bagian | isi | halaman |
|---|---|---|
| kesimpulan, keputusan | pemenang per metrik; selisih sampai 2% = seri | Ringkasan |
| tahap, skala | waktu per tahap; waktu terhadap jumlah trip (25/50/75/100%) | Ringkasan |
| sd_ram, sd_cpu, sd_io, sd_throughput, skala_ram | pemakaian sumber daya | Pemakaian Sumber Daya |
| baris | jumlah baris per tahap (mentah, bersih, fakta) | Kualitas Data dan Pipeline |
| validasi | aturan yang sama di kedua pipeline; `nilai` = pelanggaran pada data mentah, `nilai_etl`/`nilai_elt` = pelanggaran pada hasil | Kualitas Data dan Pipeline |
| kelengkapan | persen slot 30 menit per hari yang punya snapshot, sejak 23 Okt 2026 | Kualitas Data dan Pipeline |

Aturan "Sepeda tidak melebihi kapasitas stasiun" gagal di kedua pipeline karena nilai itu sudah ada pada sumber GBFS.
