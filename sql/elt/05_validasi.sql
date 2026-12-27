-- Enam aturan validasi yang sama dengan ETL, dijalankan sebagai SQL terhadap staging dan mart.
insert into meta.validasi (kategori, aturan, pelanggaran, hasil, keterangan)
select kategori, aturan, n, case when n = 0 then 'PASS' else 'FAIL' end, ket from (
  select 'uniqueness' kategori, 'kunci_fakta_unik' aturan,
         (select count(*) - count(distinct (station_id, waktu)) from elt.fact_station_30min) n, 'Satu baris per stasiun per slot' ket
  union all select 'uniqueness', 'ride_id_unik', (select count(*) - count(distinct ride_id) from staging.trips), 'Satu baris per perjalanan'
  union all select 'null', 'kolom_wajib_terisi', (select count(*) from elt.fact_station_30min
         where tanggal is null or jam is null or hari is null or akhir_pekan is null), 'Kolom kalender fakta terisi'
  union all select 'range', 'nilai_dalam_rentang', (select count(*) from elt.fact_station_30min where trips_keluar < 0 or trips_masuk < 0
         or sepeda_tersedia < 0 or dok_tersedia < 0 or jam not between 0 and 23 or suhu_c not between -30 and 50 or hujan_mm not between 0 and 100),
         'Jumlah tidak negatif, jam 0-23, suhu -30..50 C, hujan 0..100 mm'
  union all select 'range', 'durasi_trip_wajar', (select count(*) from staging.trips where durasi_menit not between 1 and 1440), 'Durasi 1 menit sampai 24 jam'
  union all select 'datatype', 'tipe_kolom_sesuai', (select count(*) from (values ('station_id','text'),('waktu','timestamp without time zone'),
         ('tanggal','date'),('jam','smallint'),('trips_keluar','integer'),('suhu_c','real'),('kosong','boolean')) v(k, t)
         left join information_schema.columns c on c.table_schema = 'elt' and c.table_name = 'fact_station_30min' and c.column_name = v.k
         where c.data_type is distinct from v.t), 'Tipe kolom sesuai kamus data'
  union all select 'referential integrity', 'fakta_punya_stasiun', (select count(*) from elt.fact_station_30min f
         left join elt.dim_station d using (station_id) where d.station_id is null), 'Tidak ada orphan key'
  union all select 'distribusi', 'median_durasi_stabil', (select (abs(a - b) > 0.05 * a)::int from
         (select percentile_cont(0.5) within group (order by durasi_menit) a, percentile_cont(0.5) within group (order by durasi_menit_wins) b
          from staging.trips) x), 'Median durasi berubah paling banyak 5 persen setelah capping'
  union all select 'konsistensi', 'cuaca_fakta_sama_dengan_dimensi', (select count(*) from elt.fact_station_30min f
         join elt.weather_hourly w on w.hour_ts = date_trunc('hour', f.waktu)
         where f.waktu < date_trunc('day', now() at time zone 'America/New_York') - interval '1 day'
           and (f.hujan_mm is distinct from w.hujan_mm or f.suhu_c is distinct from w.suhu_c)), 'Cuaca pada fakta sudah memakai koreksi terbaru'
) x;
