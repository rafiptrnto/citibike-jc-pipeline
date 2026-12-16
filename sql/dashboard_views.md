# Tabel ringkasan dashboard (skema `dash`)
Materialized view `dash.v_kpi`, `v_harian`, `v_jam`, `v_stasiun`, `v_wilayah` di ETL (sumber `public.*`) dan ELT (sumber `elt.*`),
disegarkan tiap 10 menit (tiap putaran) oleh `etl/loop.py` dan `elt/loop.py` lewat `select dash.refresh_all()`.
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
