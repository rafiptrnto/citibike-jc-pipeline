# Tabel ringkasan dashboard (skema `dash`)
Materialized view `dash.v_kpi`, `v_harian`, `v_jam`, `v_stasiun`, `v_wilayah` di ETL (sumber `public.*`) dan ELT (sumber `elt.*`),
disegarkan tiap 10 menit (tiap putaran) oleh `etl/loop.py` dan `elt/loop.py` lewat `select dash.refresh_all()`.
Looker Studio membaca hanya skema ini memakai akun `looker_ro` (hanya SELECT, timeout 60 dtk).
