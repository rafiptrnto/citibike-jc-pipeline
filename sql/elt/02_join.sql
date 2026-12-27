-- staging -> mart: agregasi komposisi trip per stasiun x slot 30 menit. Parameter: %(bulan)s.
delete from mart.trip_fitur_30min
where waktu >= to_date(%(bulan)s || '01', 'YYYYMMDD') and waktu < to_date(%(bulan)s || '01', 'YYYYMMDD') + interval '1 month';
insert into mart.trip_fitur_30min
select t.start_sid, date_bin('30 minutes', t.started_at, timestamp '2000-01-01'), count(*),
       count(*) filter (where t.member_casual = 'member'), count(*) filter (where t.rideable_type like '%%electric%%'),
       count(*) filter (where t.outlier_durasi), avg(t.durasi_menit_wins)
from staging.trips t join elt.dim_station d on d.station_id = t.start_sid
where t.bulan = %(bulan)s
group by 1, 2;
