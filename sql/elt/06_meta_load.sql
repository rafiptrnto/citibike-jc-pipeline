-- Metadata load: ukuran dan struktur setiap tabel raw.
insert into meta.load_log (nama_tabel, sumber, format, jumlah_baris, jumlah_kolom, ukuran_mb, struktur, waktu_load, status)
select 'raw_elt.' || t.tabel, t.sumber, t.format,
       case t.tabel when 'trips' then (select count(*) from raw_elt.trips) when 'weather' then (select count(*) from raw_elt.weather)
            when 'gbfs_station_information' then (select count(*) from raw_elt.gbfs_station_information)
            else (select count(*) from raw_elt.gbfs_station_status) end,
       k.n, round(pg_total_relation_size(('raw_elt.' || t.tabel)::regclass) / 1e6, 2), k.s, b.terakhir,
       case when b.tidak_lengkap = 0 then 'SUCCESS' else 'INCOMPLETE' end
from (values ('trips','trips','CSV'), ('weather','weather','JSON (API)'),
             ('gbfs_station_information','gbfs_station_information','JSON (API)'),
             ('gbfs_station_status','gbfs_station_status','JSON (API)')) t(tabel, sumber, format)
cross join lateral (select count(*) n, jsonb_object_agg(column_name, data_type) s from information_schema.columns
                    where table_schema = 'raw_elt' and table_name = t.tabel) k
cross join lateral (select max(loaded_at) terakhir, count(*) filter (where baris_load is distinct from baris_extract) tidak_lengkap
                    from raw_elt.load_batch where sumber = t.sumber) b;
