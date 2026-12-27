-- Query analitik warehouse ETL sesuai variasi pada panduan Bagian 6.3 (fact_station_30min, dim_station, dim_date, weather_hourly).
-- Query lama (Q1-Q9 laporan progres) tetap ada di queries_etl.sql.

-- A1. Verifikasi jumlah baris setiap tabel dan kecocokannya dengan log transform
select 'fact_station_30min' tabel, count(*) baris from fact_station_30min
union all select 'dim_station', count(*) from dim_station
union all select 'dim_date', count(*) from dim_date
union all select 'weather_hourly', count(*) from weather_hourly
union all select 'trip pada fakta', sum(trips_keluar) from fact_station_30min
union all select 'trip bersih pada log', sum(baris_bersih) from etl_batch_loaded b
  where exists (select 1 from fact_station_30min f where to_char(f.tanggal, 'YYYYMM') = b.bulan and f.trips_keluar is not null);

-- A2. Orphan foreign key (harus 0)
select count(*) filter (where d.station_id is null) orphan_stasiun, count(*) filter (where t.tanggal is null) orphan_tanggal
from fact_station_30min f left join dim_station d using (station_id) left join dim_date t using (tanggal);

-- A3. KPI utama per bulan
select t.tahun, t.bulan, t.nama_bulan, sum(f.trips_keluar) trip, round(avg(f.trips_keluar)::numeric, 3) rata2_per_slot,
       round(100.0 * avg(f.kosong::int), 2) pct_kosong, round(100.0 * avg(f.penuh::int), 2) pct_penuh
from fact_station_30min f join dim_date t using (tanggal) group by 1, 2, 3 order by 1, 2;

-- A4. Top-5 stasiun tersibuk di setiap wilayah (ROW_NUMBER)
select wilayah, urutan, station_name, trip from (
  select d.wilayah, d.station_name, sum(f.trips_keluar) trip, row_number() over (partition by d.wilayah order by sum(f.trips_keluar) desc) urutan
  from fact_station_30min f join dim_station d using (station_id) where f.trips_keluar is not null group by 1, 2) x
where urutan <= 5 order by 1, 2;

-- A5. Pertumbuhan month-over-month (LAG)
select bulan, trip, lag(trip) over (order by bulan) trip_bulan_lalu,
       round(100.0 * (trip - lag(trip) over (order by bulan)) / lag(trip) over (order by bulan), 1) pertumbuhan_pct
from (select to_char(tanggal, 'YYYY-MM') bulan, sum(trips_keluar) trip from fact_station_30min where trips_keluar is not null group by 1) x order by 1;

-- A6. Peringkat jam tersibuk per jenis hari (RANK)
select jenis_hari, peringkat, jam, rata2_trip from (
  select case when akhir_pekan then 'Akhir pekan' else 'Hari kerja' end jenis_hari, jam, round(avg(trips_keluar)::numeric, 3) rata2_trip,
         rank() over (partition by akhir_pekan order by avg(trips_keluar) desc) peringkat
  from fact_station_30min where trips_keluar is not null group by akhir_pekan, jam) x
where peringkat <= 5 order by 1, 2;

-- A7. Running total dan moving average 7 hari
select tanggal, trip, sum(trip) over (order by tanggal) running_total,
       round(avg(trip) over (order by tanggal rows between 6 preceding and current row), 1) ma7
from (select tanggal, sum(trips_keluar) trip from fact_station_30min where trips_keluar is not null group by 1) x order by 1;

-- A8. Analisis lintas dimensi: wilayah x hari x kelompok hujan
select d.wilayah, t.nama_hari, case when f.hujan_mm = 0 then 'tanpa hujan' when f.hujan_mm < 1 then 'ringan' else 'deras' end hujan,
       round(avg(f.trips_keluar)::numeric, 3) rata2_trip, count(*) n_slot
from fact_station_30min f join dim_station d using (station_id) join dim_date t using (tanggal)
where f.trips_keluar is not null and f.hujan_mm is not null group by d.wilayah, t.hari, t.nama_hari, 3 order by d.wilayah, t.hari, 3;
