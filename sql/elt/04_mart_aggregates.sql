-- mart agregat harian dengan window function (LAG, AVG OVER). Dihitung ulang penuh; tabel kecil (2 baris/hari).
delete from mart.harian;
insert into mart.harian
with h as (
  select tanggal, wilayah, sum(trips_keluar) trips, sum(trips_member) member, sum(trips_ebike) ebike,
         100.0 * count(*) filter (where kosong) / nullif(count(sepeda_tersedia), 0) kosong,
         100.0 * count(*) filter (where penuh) / nullif(count(sepeda_tersedia), 0) penuh,
         avg(suhu_c) suhu from mart.fakta_fitur group by 1, 2),
c as (select hour_ts::date tanggal, sum(hujan_mm) hujan from elt.weather_hourly group by 1)
select h.tanggal, h.wilayah, trips, member, ebike, kosong, penuh, suhu, c.hujan,
       lag(trips) over w, trips - lag(trips) over w,
       case when trips is not null then avg(trips) over (w rows between 6 preceding and current row) end
from h left join c using (tanggal) window w as (partition by h.wilayah order by h.tanggal);
