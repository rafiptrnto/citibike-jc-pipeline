-- raw -> staging: deduplikasi ROW_NUMBER, imputasi COALESCE/subquery agregat, outlier PERCENTILE_CONT + CASE.
-- Parameter: %(bulan)s. ID stasiun terpetakan (start_sid/end_sid) diambil dari elt.trips_clean.
delete from staging.trips where bulan = %(bulan)s;
with batch as (
  select max(batch_id) b from raw_elt.load_batch where sumber = 'trips' and bulan = %(bulan)s and baris_load = baris_extract),
unik as (
  select t.*, row_number() over (partition by ride_id order by row_no) as rn        -- baris pertama di file dipertahankan
  from raw_elt.trips t join batch on t.batch_id = batch.b),
tipe as (                                                                      -- c hanya berisi trip yang lolos R3-R5
  select u.ride_id, c.started_at, c.ended_at, c.start_sid, c.end_sid,
         coalesce(lower(nullif(trim(u.rideable_type), '')), 'tidak_diketahui') as rideable_type,
         coalesce(lower(nullif(trim(u.member_casual), '')), 'tidak_diketahui') as member_casual,
         upper(trim(nullif(u.start_station_id, ''))) as s_id, upper(trim(nullif(u.end_station_id, ''))) as e_id,
         nullif(trim(u.start_station_name), '') as s_nm, nullif(trim(u.end_station_name), '') as e_nm,
         nullif(u.start_lat, '')::float8 as s_lat, nullif(u.start_lng, '')::float8 as s_lng,
         nullif(u.end_lat, '')::float8 as e_lat, nullif(u.end_lng, '')::float8 as e_lng,
         extract(epoch from c.ended_at - c.started_at) / 60.0 as durasi
  from unik u join elt.trips_clean c on c.bulan = %(bulan)s and c.ride_id = u.ride_id
  where u.rn = 1),
isi_s as (select s_id, mode() within group (order by s_nm) nm, percentile_cont(0.5) within group (order by s_lat) lat,
                 percentile_cont(0.5) within group (order by s_lng) lng from tipe where s_id is not null group by 1),
isi_e as (select e_id, mode() within group (order by e_nm) nm, percentile_cont(0.5) within group (order by e_lat) lat,
                 percentile_cont(0.5) within group (order by e_lng) lng from tipe where e_id is not null group by 1),
iqr as (select percentile_cont(0.75) within group (order by durasi)
             + 1.5 * (percentile_cont(0.75) within group (order by durasi) - percentile_cont(0.25) within group (order by durasi)) as pagar
        from tipe)
insert into staging.trips
select %(bulan)s, t.ride_id, t.rideable_type, t.member_casual, t.started_at, t.ended_at, t.start_sid, t.end_sid,
       coalesce(t.s_nm, isi_s.nm), coalesce(t.e_nm, isi_e.nm),
       coalesce(t.s_lat, isi_s.lat), coalesce(t.s_lng, isi_s.lng), coalesce(t.e_lat, isi_e.lat), coalesce(t.e_lng, isi_e.lng),
       t.durasi, case when t.durasi > iqr.pagar then iqr.pagar else t.durasi end, t.durasi > iqr.pagar
from tipe t cross join iqr left join isi_s using (s_id) left join isi_e using (e_id);
