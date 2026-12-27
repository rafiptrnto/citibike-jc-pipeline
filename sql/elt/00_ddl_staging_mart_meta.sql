-- ELT lapisan staging, mart, dan meta (Bagian II panduan). Hanya MENAMBAH objek; aman dijalankan ulang.
-- Pemetaan ke panduan: raw = raw_elt, staging = staging (+ elt.trips_clean, elt.gbfs_status_clean),
-- mart = mart (+ elt.fact_station_30min, elt.dim_station), metadata = meta.
set lock_timeout = '10s';
create schema if not exists staging;
create schema if not exists mart;
create schema if not exists meta;

-- kolom audit pada setiap tabel raw (baris lama diisi dari raw_elt.load_batch oleh 00b_isi_audit.sql)
alter table raw_elt.trips                    add column if not exists _loaded_at timestamptz, add column if not exists _source_file text;
alter table raw_elt.gbfs_station_information add column if not exists _loaded_at timestamptz, add column if not exists _source_file text;
alter table raw_elt.gbfs_station_status      add column if not exists _loaded_at timestamptz, add column if not exists _source_file text;
alter table raw_elt.weather                  add column if not exists _loaded_at timestamptz, add column if not exists _source_file text;
alter table raw_elt.trips                    alter column _loaded_at set default now();
alter table raw_elt.gbfs_station_information alter column _loaded_at set default now();
alter table raw_elt.gbfs_station_status      alter column _loaded_at set default now();
alter table raw_elt.weather                  alter column _loaded_at set default now();

create table if not exists meta.load_log (        -- metadata load per tabel raw
  id bigserial primary key, dicatat_pada timestamptz not null default now(),
  nama_tabel text not null, sumber text not null, format text not null,
  jumlah_baris bigint, jumlah_kolom integer, ukuran_mb numeric(10,2), struktur jsonb,
  waktu_load timestamptz, status text not null
);
create table if not exists meta.transform_log (   -- waktu eksekusi tiap skrip transformasi
  id bigserial primary key, dijalankan timestamptz not null default now(),
  skrip text not null, durasi_detik real not null, baris bigint, status text not null
);
create table if not exists meta.validasi (        -- enam aturan validasi terhadap staging/mart
  id bigserial primary key, dicek_pada timestamptz not null default now(),
  kategori text not null, aturan text not null, pelanggaran bigint not null, hasil text not null, keterangan text
);

create table if not exists staging.trips (        -- satu baris per perjalanan, sudah bersih
  bulan text not null, ride_id text not null, rideable_type text not null, member_casual text not null,
  started_at timestamp not null, ended_at timestamp not null, start_sid text, end_sid text,
  start_station_name text, end_station_name text,
  start_lat float8, start_lng float8, end_lat float8, end_lng float8,
  durasi_menit real not null, durasi_menit_wins real not null, outlier_durasi boolean not null,
  primary key (bulan, ride_id)
);
create table if not exists mart.trip_fitur_30min (  -- komposisi trip per stasiun x slot (hanya slot yang ada trip)
  station_id text not null references elt.dim_station(station_id), waktu timestamp not null,
  trips_keluar integer not null, trips_member integer not null, trips_ebike integer not null,
  trips_outlier integer not null, durasi_rata2_menit real not null,
  primary key (station_id, waktu)
);
create table if not exists mart.harian (            -- agregat harian per wilayah untuk dashboard
  tanggal date not null, wilayah text not null, trips_keluar bigint, trips_member bigint, trips_ebike bigint,
  pct_kosong real, pct_penuh real, suhu_rata2 real, hujan_mm real,
  trips_kemarin bigint, perubahan_harian bigint, trips_ma7 real,
  primary key (tanggal, wilayah)
);
do $$ declare t record; begin
  for t in select schemaname, tablename from pg_tables where schemaname in ('staging','mart','meta') loop
    execute format('alter table %I.%I enable row level security', t.schemaname, t.tablename);
  end loop; end $$;
alter table elt.run_log add column if not exists durasi_detik real;
reset lock_timeout;
