# ERD warehouse ETL (skema bintang)

![erd](gambar/erd.png)

```mermaid
erDiagram
    dim_station ||--o{ fact_station_30min : "station_id"
    dim_date ||--o{ fact_station_30min : "tanggal"
    weather_hourly ||..o{ fact_station_30min : "jam yang sama (join logis, tanpa FK)"
    fact_station_30min { text station_id PK,FK
        timestamp waktu PK
        date tanggal FK
        int trips_keluar
        int trips_masuk
        int sepeda_tersedia
        boolean kosong
        boolean penuh
        real rasio_isi }
    dim_station { text station_id PK
        text station_name
        text wilayah
        int capacity }
    dim_date { date tanggal PK
        int bulan
        text nama_hari
        boolean akhir_pekan }
    weather_hourly { timestamp hour_ts PK
        real suhu_c
        real hujan_mm
        real angin_kmh }
```

Daftar kolom lengkap ada di [kamus_data.md](kamus_data.md), DDL di [../sql/ddl_etl.sql](../sql/ddl_etl.sql).
