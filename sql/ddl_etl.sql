-- DDL lengkap warehouse ETL (dihasilkan pg_dump --schema-only dari sql/001, 003, dan 004).
COMMENT ON SCHEMA public IS 'standard public schema';
CREATE TABLE public.dim_date (
    tanggal date NOT NULL,
    tahun smallint NOT NULL,
    kuartal smallint NOT NULL,
    bulan smallint NOT NULL,
    nama_bulan text NOT NULL,
    minggu_iso smallint NOT NULL,
    hari smallint NOT NULL,
    nama_hari text NOT NULL,
    akhir_pekan boolean NOT NULL,
    CONSTRAINT dim_date_hari_check CHECK (((hari >= 0) AND (hari <= 6)))
);
CREATE TABLE public.dim_station (
    station_id text NOT NULL,
    live_station_id text,
    station_name text NOT NULL,
    wilayah text NOT NULL,
    capacity integer,
    lat double precision,
    lng double precision,
    in_live_feed boolean DEFAULT false NOT NULL,
    metode_pemetaan text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    wilayah_kode smallint,
    CONSTRAINT dim_station_capacity_check CHECK ((capacity >= 0)),
    CONSTRAINT dim_station_wilayah_check CHECK ((wilayah = ANY (ARRAY['Jersey City'::text, 'Hoboken'::text])))
);
CREATE TABLE public.etl_batch_loaded (
    file_name text NOT NULL,
    bulan text NOT NULL,
    baris_mentah integer,
    baris_bersih integer,
    baris_load integer,
    loaded_at timestamp with time zone DEFAULT now() NOT NULL
);
CREATE TABLE public.etl_extract_log (
    id bigint NOT NULL,
    sumber text NOT NULL,
    file_raw text,
    baris integer,
    kolom integer,
    ukuran_bytes bigint,
    mulai timestamp with time zone NOT NULL,
    selesai timestamp with time zone NOT NULL,
    durasi_detik real,
    github_run_id text
);
CREATE SEQUENCE public.etl_extract_log_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.etl_extract_log_id_seq OWNED BY public.etl_extract_log.id;
CREATE TABLE public.etl_log_run (
    id bigint NOT NULL,
    job text NOT NULL,
    mulai timestamp with time zone NOT NULL,
    selesai timestamp with time zone,
    status text NOT NULL,
    baris_extract integer,
    baris_transform integer,
    baris_load integer,
    pesan text,
    github_run_id text,
    durasi_detik real,
    CONSTRAINT etl_log_run_status_check CHECK ((status = ANY (ARRAY['sukses'::text, 'gagal'::text, 'dilewati'::text])))
);
CREATE SEQUENCE public.etl_log_run_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.etl_log_run_id_seq OWNED BY public.etl_log_run.id;
CREATE TABLE public.etl_profil_missing (
    id bigint NOT NULL,
    dicek_pada timestamp with time zone DEFAULT now() NOT NULL,
    bulan text NOT NULL,
    kolom text NOT NULL,
    baris_sebelum bigint,
    missing_sebelum bigint,
    pct_sebelum real,
    baris_sesudah bigint,
    missing_sesudah bigint,
    pct_sesudah real
);
CREATE SEQUENCE public.etl_profil_missing_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.etl_profil_missing_id_seq OWNED BY public.etl_profil_missing.id;
CREATE TABLE public.etl_quality_check (
    id bigint NOT NULL,
    dicek_pada timestamp with time zone DEFAULT now() NOT NULL,
    nama_cek text NOT NULL,
    lolos boolean NOT NULL,
    nilai text,
    keterangan text
);
CREATE SEQUENCE public.etl_quality_check_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.etl_quality_check_id_seq OWNED BY public.etl_quality_check.id;
CREATE TABLE public.etl_validasi (
    id bigint NOT NULL,
    dicek_pada timestamp with time zone DEFAULT now() NOT NULL,
    bulan text NOT NULL,
    tahap text NOT NULL,
    kategori text NOT NULL,
    aturan text NOT NULL,
    pelanggaran bigint NOT NULL,
    hasil text NOT NULL,
    keterangan text,
    CONSTRAINT etl_validasi_tahap_check CHECK ((tahap = ANY (ARRAY['sebelum'::text, 'sesudah'::text])))
);
CREATE SEQUENCE public.etl_validasi_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.etl_validasi_id_seq OWNED BY public.etl_validasi.id;
CREATE TABLE public.fact_station_30min (
    station_id text NOT NULL,
    waktu timestamp without time zone NOT NULL,
    tanggal date NOT NULL,
    jam smallint NOT NULL,
    hari smallint NOT NULL,
    akhir_pekan boolean NOT NULL,
    suhu_c real,
    hujan_mm real,
    angin_kmh real,
    trips_keluar integer,
    trips_masuk integer,
    net_flow_trip integer,
    sepeda_awal integer,
    sepeda_tersedia integer,
    ebike_tersedia integer,
    dok_tersedia integer,
    sepeda_rusak integer,
    dok_rusak integer,
    sepeda_rata2 real,
    dok_rata2 real,
    net_flow_status integer,
    kosong boolean,
    penuh boolean,
    n_snapshot integer,
    snapshot_terakhir timestamp with time zone,
    sumber text GENERATED ALWAYS AS (
CASE
    WHEN ((trips_keluar IS NOT NULL) AND (n_snapshot IS NOT NULL)) THEN 'keduanya'::text
    WHEN (trips_keluar IS NOT NULL) THEN 'historical'::text
    ELSE 'streaming'::text
END) STORED,
    loaded_at timestamp with time zone DEFAULT now() NOT NULL,
    trips_total integer,
    jam_sibuk boolean,
    kategori_waktu text,
    kategori_waktu_kode smallint,
    suhu_norm real,
    angin_norm real,
    hujan_norm real,
    trips_keluar_norm real,
    durasi_rata2_menit real,
    trips_member integer,
    trips_ebike integer,
    trips_outlier integer,
    rasio_isi real,
    CONSTRAINT fact_station_30min_angin_norm_check CHECK (((angin_norm >= (0)::double precision) AND (angin_norm <= (1)::double precision))),
    CONSTRAINT fact_station_30min_dok_rusak_check CHECK ((dok_rusak >= 0)),
    CONSTRAINT fact_station_30min_dok_tersedia_check CHECK ((dok_tersedia >= 0)),
    CONSTRAINT fact_station_30min_ebike_tersedia_check CHECK ((ebike_tersedia >= 0)),
    CONSTRAINT fact_station_30min_hari_check CHECK (((hari >= 0) AND (hari <= 6))),
    CONSTRAINT fact_station_30min_hujan_norm_check CHECK (((hujan_norm >= (0)::double precision) AND (hujan_norm <= (1)::double precision))),
    CONSTRAINT fact_station_30min_jam_check CHECK (((jam >= 0) AND (jam <= 23))),
    CONSTRAINT fact_station_30min_n_snapshot_check CHECK ((n_snapshot > 0)),
    CONSTRAINT fact_station_30min_sepeda_rusak_check CHECK ((sepeda_rusak >= 0)),
    CONSTRAINT fact_station_30min_sepeda_tersedia_check CHECK ((sepeda_tersedia >= 0)),
    CONSTRAINT fact_station_30min_suhu_norm_check CHECK (((suhu_norm >= (0)::double precision) AND (suhu_norm <= (1)::double precision))),
    CONSTRAINT fact_station_30min_trips_keluar_check CHECK ((trips_keluar >= 0)),
    CONSTRAINT fact_station_30min_trips_keluar_norm_check CHECK (((trips_keluar_norm >= (0)::double precision) AND (trips_keluar_norm <= (1)::double precision))),
    CONSTRAINT fact_station_30min_trips_masuk_check CHECK ((trips_masuk >= 0))
);
CREATE TABLE public.ml_hasil (
    id integer NOT NULL,
    dijalankan timestamp with time zone DEFAULT now(),
    sumber text,
    algoritma text,
    baris_latih integer,
    baris_uji integer,
    mae real,
    rmse real,
    r2 real,
    mae_baseline real,
    rmse_baseline real,
    r2_baseline real,
    detik_latih real,
    puncak_memori_mb real,
    rincian jsonb
);
CREATE SEQUENCE public.ml_hasil_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE public.ml_hasil_id_seq OWNED BY public.ml_hasil.id;
CREATE TABLE public.ml_prediksi (
    station_id text NOT NULL,
    waktu timestamp without time zone NOT NULL,
    prediksi real NOT NULL,
    dibuat timestamp with time zone DEFAULT now() NOT NULL
);
CREATE TABLE public.weather_hourly (
    hour_ts timestamp without time zone NOT NULL,
    suhu_c real,
    hujan_mm real,
    angin_kmh real,
    sumber_api text NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() NOT NULL
);
ALTER TABLE ONLY public.etl_extract_log ALTER COLUMN id SET DEFAULT nextval('public.etl_extract_log_id_seq'::regclass);
ALTER TABLE ONLY public.etl_log_run ALTER COLUMN id SET DEFAULT nextval('public.etl_log_run_id_seq'::regclass);
ALTER TABLE ONLY public.etl_profil_missing ALTER COLUMN id SET DEFAULT nextval('public.etl_profil_missing_id_seq'::regclass);
ALTER TABLE ONLY public.etl_quality_check ALTER COLUMN id SET DEFAULT nextval('public.etl_quality_check_id_seq'::regclass);
ALTER TABLE ONLY public.etl_validasi ALTER COLUMN id SET DEFAULT nextval('public.etl_validasi_id_seq'::regclass);
ALTER TABLE ONLY public.ml_hasil ALTER COLUMN id SET DEFAULT nextval('public.ml_hasil_id_seq'::regclass);
ALTER TABLE ONLY public.dim_date
    ADD CONSTRAINT dim_date_pkey PRIMARY KEY (tanggal);
ALTER TABLE ONLY public.dim_station
    ADD CONSTRAINT dim_station_pkey PRIMARY KEY (station_id);
ALTER TABLE ONLY public.etl_batch_loaded
    ADD CONSTRAINT etl_batch_loaded_pkey PRIMARY KEY (file_name);
ALTER TABLE ONLY public.etl_extract_log
    ADD CONSTRAINT etl_extract_log_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.etl_log_run
    ADD CONSTRAINT etl_log_run_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.etl_profil_missing
    ADD CONSTRAINT etl_profil_missing_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.etl_quality_check
    ADD CONSTRAINT etl_quality_check_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.etl_validasi
    ADD CONSTRAINT etl_validasi_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.fact_station_30min
    ADD CONSTRAINT fact_station_30min_pkey PRIMARY KEY (station_id, waktu);
ALTER TABLE ONLY public.ml_hasil
    ADD CONSTRAINT ml_hasil_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.ml_prediksi
    ADD CONSTRAINT ml_prediksi_pkey PRIMARY KEY (station_id, waktu);
ALTER TABLE ONLY public.weather_hourly
    ADD CONSTRAINT weather_hourly_pkey PRIMARY KEY (hour_ts);
CREATE INDEX etl_extract_log_mulai_idx ON public.etl_extract_log USING btree (mulai);
CREATE INDEX etl_log_run_mulai_idx ON public.etl_log_run USING btree (mulai DESC);
CREATE INDEX fact_station_30min_waktu_idx ON public.fact_station_30min USING btree (waktu);
ALTER TABLE ONLY public.fact_station_30min
    ADD CONSTRAINT fact_station_30min_station_id_fkey FOREIGN KEY (station_id) REFERENCES public.dim_station(station_id);
ALTER TABLE ONLY public.fact_station_30min
    ADD CONSTRAINT fact_station_30min_tanggal_fkey FOREIGN KEY (tanggal) REFERENCES public.dim_date(tanggal);
CREATE POLICY "baca publik" ON public.dim_station FOR SELECT TO anon USING (true);
CREATE POLICY "baca publik" ON public.fact_station_30min FOR SELECT TO anon USING (true);
CREATE POLICY "baca publik" ON public.weather_hourly FOR SELECT TO anon USING (true);
ALTER TABLE public.dim_date ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.dim_station ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.etl_batch_loaded ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.etl_extract_log ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.etl_log_run ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.etl_profil_missing ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.etl_quality_check ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.etl_validasi ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.fact_station_30min ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.ml_prediksi ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.weather_hourly ENABLE ROW LEVEL SECURITY;
