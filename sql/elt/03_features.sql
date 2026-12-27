-- Fitur berbasis query: VIEW di atas fakta, tidak ada data yang disalin. Menambah fitur = menambah ekspresi di sini.
create or replace view mart.fakta_fitur as
select f.station_id, d.station_name, d.wilayah, case d.wilayah when 'Jersey City' then 0 else 1 end as wilayah_kode,
       f.waktu, f.tanggal, f.jam, f.hari, f.akhir_pekan, f.suhu_c, f.hujan_mm, f.angin_kmh,
       f.trips_keluar, f.trips_masuk, f.net_flow_trip, f.trips_keluar + f.trips_masuk as trips_total,
       case when f.trips_keluar is not null then coalesce(m.trips_member, 0) end as trips_member,
       case when f.trips_keluar is not null then coalesce(m.trips_ebike, 0) end as trips_ebike,
       case when f.trips_keluar is not null then coalesce(m.trips_outlier, 0) end as trips_outlier,
       m.durasi_rata2_menit, f.sepeda_tersedia, f.dok_tersedia, f.kosong, f.penuh,
       not f.akhir_pekan and (f.jam between 7 and 9 or f.jam between 16 and 19) as jam_sibuk,
       case when f.jam < 6 then 'dini_hari' when f.jam < 12 then 'pagi' when f.jam < 16 then 'siang'
            when f.jam < 20 then 'sore' else 'malam' end as kategori_waktu,
       case when f.jam < 6 then 0 when f.jam < 12 then 1 when f.jam < 16 then 2 when f.jam < 20 then 3 else 4 end as kategori_waktu_kode,
       least(greatest((f.suhu_c + 5) / 50.0, 0), 1)::real as suhu_norm,
       least(greatest(f.angin_kmh / 60.0, 0), 1)::real as angin_norm,
       least(greatest(f.hujan_mm / 30.0, 0), 1)::real as hujan_norm,
       least(greatest(f.trips_keluar / 40.0, 0), 1)::real as trips_keluar_norm,
       case when d.capacity > 0 then least(f.sepeda_tersedia::real / d.capacity, 1) end as rasio_isi
from elt.fact_station_30min f join elt.dim_station d using (station_id)
left join mart.trip_fitur_30min m using (station_id, waktu);
