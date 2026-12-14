-- 8 query analitik pada data warehouse ETL (skema bintang: fact_station_30min, dim_station, weather_hourly)

-- Q1. Total dan rata-rata perjalanan keluar per bulan
select to_char(tanggal,'YYYY-MM') bulan, sum(trips_keluar) total_trip, round(avg(trips_keluar)::numeric,3) rata2_per_slot
from fact_station_30min where trips_keluar is not null group by 1 order by 1;

-- Q2. 10 stasiun tersibuk (JOIN dim_station)
select d.station_name, d.wilayah, sum(f.trips_keluar) trip_keluar
from fact_station_30min f join dim_station d using (station_id)
group by 1,2 order by 3 desc nulls last limit 10;

-- Q3. Pola per jam: rata-rata trip dan persentase sepeda tersedia
select jam, round(avg(trips_keluar)::numeric,3) rata2_trip, round(avg(rasio_isi)::numeric,3) rata2_rasio_isi
from fact_station_30min group by 1 order by 1;

-- Q4. Jam sibuk vs bukan jam sibuk, weekday vs akhir pekan
select akhir_pekan, jam_sibuk, sum(trips_keluar) total_trip, round(avg(trips_keluar)::numeric,3) rata2
from fact_station_30min where trips_keluar is not null group by 1,2 order by 1,2;

-- Q5. Pengaruh hujan terhadap trip (kelompok curah hujan)
select case when hujan_mm=0 then '0 tanpa hujan' when hujan_mm<1 then '1 ringan (<1 mm)' else '2 deras (>=1 mm)' end kelompok_hujan,
       count(*) n_slot, round(avg(trips_keluar)::numeric,3) rata2_trip
from fact_station_30min where trips_keluar is not null and hujan_mm is not null group by 1 order by 1;

-- Q6. Pengaruh suhu terhadap trip (per 5 derajat C)
select (floor(suhu_c/5)*5)::int batas_bawah_c, count(*) n_slot, round(avg(trips_keluar)::numeric,3) rata2_trip
from fact_station_30min where trips_keluar is not null and suhu_c is not null group by 1 order by 1;

-- Q7. Wilayah: perbandingan Jersey City vs Hoboken (member, e-bike, durasi)
select d.wilayah, sum(f.trips_keluar) trip, round(100.0*sum(f.trips_member)/nullif(sum(f.trips_total),0),1) pct_member,
       round(100.0*sum(f.trips_ebike)/nullif(sum(f.trips_total),0),1) pct_ebike, round(avg(f.durasi_rata2_menit)::numeric,2) durasi_menit
from fact_station_30min f join dim_station d using (station_id) group by 1 order by 2 desc;

-- Q8. Stasiun paling sering kosong dan penuh (kualitas layanan, data streaming)
select d.station_name, round(100.0*avg(f.kosong::int),1) pct_kosong, round(100.0*avg(f.penuh::int),1) pct_penuh, count(*) n_slot
from fact_station_30min f join dim_station d using (station_id)
where f.kosong is not null group by 1 having count(*)>=100 order by 2 desc limit 10;

-- Q9 (tambahan). Distribusi kategori waktu
select kategori_waktu, kategori_waktu_kode, sum(trips_keluar) total_trip from fact_station_30min where trips_keluar is not null group by 1,2 order by 2;
