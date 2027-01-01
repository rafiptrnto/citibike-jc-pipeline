# Arsitektur sistem

![arsitektur](gambar/arsitektur.png)

```mermaid
flowchart LR
    subgraph S[1. Sumber data]
        A[Trip Citi Bike<br/>CSV dalam ZIP, bulanan]
        B[GBFS<br/>JSON, tiap 10 menit]
        C[Open-Meteo<br/>JSON, harian]
    end
    subgraph E[2. Pipeline ETL]
        E1[Extract] --> E2[Transform dan validasi<br/>Python/pandas] --> E3[Load upsert]
    end
    subgraph L[3. Pipeline ELT]
        L1[Extract] --> L2[Load mentah COPY] --> L3[Transform dan validasi<br/>SQL di database]
    end
    S --> E1
    S --> L1
    E1 --> D[(4. Data lake<br/>data/raw/etl, artifact)]
    E3 --> W1[(5a. Warehouse ETL<br/>PostgreSQL, skema bintang)]
    L2 --> W2[(5b. Warehouse ELT<br/>PostgreSQL: raw, staging, mart, meta)]
    L3 --> W2
    W1 --> M[Machine learning harian<br/>prediksi trip 24 jam]
    W2 --> M
    W1 --> P1[6a. Dashboard ETL]
    W2 --> P2[6b. Dashboard ELT]
    M --> P3[6c. Dashboard ETL vs ELT]
    W1 --> P3
    W2 --> P3
```

| Komponen | Peran |
|---|---|
| Sumber data | Tiga sumber, dua format (CSV dan JSON) |
| Pipeline ETL | Membersihkan data di Python sebelum masuk warehouse |
| Pipeline ELT | Memuat data mentah dulu, lalu mengolahnya dengan SQL di warehouse |
| Data lake | Menyimpan hasil extract ETL apa adanya |
| Data warehouse | Dua PostgreSQL terpisah agar beban keduanya tidak saling memengaruhi |
| Dashboard | Dua dashboard operasional dan satu dashboard pembanding |

Orkestrasi memakai GitHub Actions. Lapisan panduan `raw/staging/mart/meta` dipetakan ke `raw_elt`, `staging` + `elt.trips_clean`, `mart` + `elt.fact_station_30min`, dan `meta`.
