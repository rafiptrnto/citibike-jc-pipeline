-- Ringkasan stasiun untuk dashboard, satu baris per stasiun per hari.
-- Dijalankan di kedua DB. Untuk ELT, ganti fact_station_30min -> elt.fact_station_30min
-- dan dim_station -> elt.dim_station.
-- Versi lama satu baris per stasiun, sehingga grafik stasiun tidak bisa mengikuti filter tanggal dan tipe hari.
-- Persentase gabungan harus dihitung dari sum(n_kosong)/sum(n_status), bukan menjumlah pct_kosong.
begin;
drop materialized view if exists dash.v_stasiun;
create materialized view dash.v_stasiun as
with h as (
  select f.station_id, f.tanggal,
         bool_or(f.akhir_pekan)                      as akhir_pekan,
         sum(coalesce(f.trips_keluar, 0))            as trips_keluar,
         count(f.sepeda_tersedia)::integer           as n_status,
         (count(*) filter (where f.kosong))::integer as n_kosong,
         (count(*) filter (where f.penuh))::integer  as n_penuh,
         round(avg(f.sepeda_rata2)::numeric, 2)      as sepeda_rata2
  from public.fact_station_30min f
  group by f.station_id, f.tanggal
)
select d.station_id, d.station_name, d.wilayah, d.capacity, d.lat, d.lng,
       h.trips_keluar,
       round(100.0 * h.n_kosong / nullif(h.n_status, 0), 2) as pct_kosong,
       round(100.0 * h.n_penuh  / nullif(h.n_status, 0), 2) as pct_penuh,
       h.sepeda_rata2,
       h.tanggal,
       case when h.akhir_pekan then 'Akhir pekan' else 'Hari kerja' end as tipe_hari,
       h.n_status, h.n_kosong, h.n_penuh,
       -- kelompok untuk histogram: 0%, 01-10%, 11-20%, ..., 91-100%
       case when h.n_status = 0 then null
            when h.n_kosong = 0 then '0%'
            else lpad((greatest(ceil(10.0 * h.n_kosong / h.n_status) - 1, 0) * 10 + 1)::text, 2, '0')
                 || '-' || (ceil(10.0 * h.n_kosong / h.n_status) * 10)::text || '%'
       end as kelompok_kosong
from h join public.dim_station d using (station_id);
grant select on dash.v_stasiun to looker_ro;
commit;
