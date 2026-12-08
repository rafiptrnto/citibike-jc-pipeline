-- Bagian I tugas besar: fitur turunan, normalisasi, encoding, dan log extract (ETL).
-- Semua perubahan bersifat penambahan (kolom boleh kosong), jadi aman untuk pipeline yang sedang berjalan.

alter table public.dim_station add column if not exists wilayah_kode smallint;   -- encoding: 0 = Jersey City, 1 = Hoboken
update public.dim_station set wilayah_kode = case wilayah when 'Jersey City' then 0 when 'Hoboken' then 1 end
 where wilayah_kode is null;

alter table public.fact_station_30min
  add column if not exists trips_total          integer,    -- trips_keluar + trips_masuk
  add column if not exists jam_sibuk            boolean,    -- hari kerja pukul 07-09 atau 16-19
  add column if not exists kategori_waktu       text,       -- dini_hari, pagi, siang, sore, malam
  add column if not exists kategori_waktu_kode  smallint,   -- encoding ordinal kategori_waktu (0-4)
  add column if not exists suhu_norm            real check (suhu_norm between 0 and 1),         -- min-max
  add column if not exists angin_norm           real check (angin_norm between 0 and 1),        -- min-max
  add column if not exists hujan_norm           real check (hujan_norm between 0 and 1),        -- min-max
  add column if not exists trips_keluar_norm    real check (trips_keluar_norm between 0 and 1), -- min-max
  add column if not exists durasi_rata2_menit   real,       -- rata-rata durasi trip keluar (setelah winsorizing IQR)
  add column if not exists trips_member         integer,    -- trip keluar oleh member
  add column if not exists trips_ebike          integer,    -- trip keluar memakai sepeda listrik
  add column if not exists trips_outlier        integer,    -- trip keluar berdurasi di atas pagar atas IQR
  add column if not exists rasio_isi            real;       -- sepeda_tersedia / kapasitas stasiun

create table if not exists public.etl_extract_log (       -- log tahap Extract per sumber
  id            bigserial primary key,
  sumber        text not null,                            -- nama sumber data
  file_raw      text,                                     -- lokasi file mentah di direktori data lake
  baris         integer,
  kolom         integer,
  ukuran_bytes  bigint,
  mulai         timestamptz not null,
  selesai       timestamptz not null,
  durasi_detik  real,
  github_run_id text
);
create index if not exists etl_extract_log_mulai_idx on public.etl_extract_log (mulai);

alter table public.etl_extract_log enable row level security;   -- log hanya untuk pipeline (role postgres)
