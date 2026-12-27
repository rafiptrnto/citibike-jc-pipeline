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
