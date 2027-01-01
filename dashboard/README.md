# Dashboard

Dibuat dengan Looker Studio (kini Data Studio) dan terhubung langsung ke PostgreSQL di Supabase lewat akun baca `looker_ro`. Dashboard bersifat daring, sehingga tidak ada berkas proyek; semua dapat dibuka tanpa akun.

| Dashboard | Halaman | Tangkapan layar (28 Des 2026) |
|---|---|---|
| [ETL vs ELT](https://datastudio.google.com/reporting/f96bca77-b304-4717-bd5f-24da91ac03d6) | Ringkasan, Pemakaian Sumber Daya, Kualitas Data dan Pipeline | [1](banding_1_ringkasan.png), [2](banding_2_sumber_daya.png), [3](banding_3_kualitas.png) |
| [ETL](https://datastudio.google.com/reporting/219f29f2-c0fc-4210-95a2-7d35980fd43b) | Ringkasan Eksekutif, Analisis Detail | [1](etl_1_ringkasan.png), [2](etl_2_detail.png) |
| [ELT](https://datastudio.google.com/reporting/247d3ce1-e284-4497-96a1-5c62ea195472) | Ringkasan Eksekutif, Analisis Detail | [1](elt_1_ringkasan.png), [2](elt_2_detail.png) |

Tabel sumber dashboard (`dash.v_agg`, `dash.v_stasiun`, `dash.v_kpi`, `dash.banding`) dijelaskan di [sql/dashboard_views.md](../sql/dashboard_views.md).

![Dashboard ETL vs ELT](banding_1_ringkasan.png)
