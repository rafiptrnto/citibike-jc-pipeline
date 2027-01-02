-- ETL: dimensi tanggal dan hasil validasi sebelum/sesudah transformasi. Hanya menambah objek; aman diulang.
set lock_timeout = '10s';
create table if not exists public.dim_date (
  tanggal date primary key, tahun smallint not null, kuartal smallint not null, bulan smallint not null,
  nama_bulan text not null, minggu_iso smallint not null, hari smallint not null check (hari between 0 and 6),
  nama_hari text not null, akhir_pekan boolean not null
);
insert into public.dim_date
select d::date, extract(year from d), extract(quarter from d), extract(month from d),
       (array['Januari','Februari','Maret','April','Mei','Juni','Juli','Agustus','September','Oktober','November','Desember'])[extract(month from d)::int],
       extract(week from d), extract(isodow from d) - 1,
       (array['Senin','Selasa','Rabu','Kamis','Jumat','Sabtu','Minggu'])[extract(isodow from d)::int], extract(isodow from d) >= 6
from generate_series(timestamp '2026-07-01', timestamp '2028-12-31', interval '1 day') d
on conflict (tanggal) do nothing;
do $$ begin
  if not exists (select 1 from pg_constraint where conname = 'fact_station_30min_tanggal_fkey') then
    alter table public.fact_station_30min add constraint fact_station_30min_tanggal_fkey
      foreign key (tanggal) references public.dim_date(tanggal) not valid;
  end if; end $$;
alter table public.fact_station_30min validate constraint fact_station_30min_tanggal_fkey;

create table if not exists public.etl_validasi (
  id bigserial primary key, dicek_pada timestamptz not null default now(), bulan text not null,
  tahap text not null check (tahap in ('sebelum','sesudah')), kategori text not null, aturan text not null,
  pelanggaran bigint not null, hasil text not null, keterangan text
);
create table if not exists public.etl_profil_missing (
  id bigserial primary key, dicek_pada timestamptz not null default now(), bulan text not null, kolom text not null,
  baris_sebelum bigint, missing_sebelum bigint, pct_sebelum real, baris_sesudah bigint, missing_sesudah bigint, pct_sesudah real
);
alter table public.dim_date enable row level security;
alter table public.etl_validasi enable row level security;
alter table public.etl_profil_missing enable row level security;


-- durasi run yang diukur jam Python (kolom selesai lama memakai now() = awal transaksi, sehingga terlalu kecil)
alter table public.etl_log_run add column if not exists durasi_detik real;
do $$ begin if to_regclass('public.ml_hasil') is not null then alter table public.ml_hasil enable row level security; end if; end $$;

-- tabel dashboard pembanding ETL vs ELT (diisi tambahan/banding/kumpulkan.py)
create schema if not exists dash;
create table if not exists dash.banding (
  id bigserial primary key, bagian text not null, kelompok text, metrik text not null, satuan text, pipeline text,
  dimensi text, urutan real, tanggal date, nilai real, nilai_etl real, nilai_elt real, pemenang text, catatan text,
  diperbarui timestamptz not null default now()
);
do $$ begin if exists (select 1 from pg_roles where rolname = 'looker_ro') then grant select on dash.banding to looker_ro; end if; end $$;
reset lock_timeout;
