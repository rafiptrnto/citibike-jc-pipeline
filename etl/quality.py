"""Uji kualitas data SETELAH load. Hasil setiap cek disimpan ke tabel
etl_quality_check; job gagal (dan GitHub mengirim email) jika ada cek kritis
yang tidak lolos."""
from . import config, load

# (nama, query yang mengembalikan satu angka, syarat lolos, kritis?, keterangan)
CEK = [
    ("tidak_ada_duplikat_kunci",
     "select count(*) - count(distinct (station_id, waktu)) from public.fact_station_30min",
     lambda v: v == 0, True, "Satu baris per stasiun per slot"),
    ("slot_30_menit_valid",
     "select count(*) from public.fact_station_30min "
     "where extract(minute from waktu) not in (0, 30) or extract(second from waktu) <> 0",
     lambda v: v == 0, True, "Semua waktu tepat di awal slot 30 menit (R3)"),
    ("stasiun_hanya_jc_hb",
     "select count(*) from public.dim_station where station_id !~ '^(JC|HB)'",
     lambda v: v == 0, True, "Hanya stasiun Jersey City/Hoboken (R1)"),
    ("fakta_punya_stasiun",
     "select count(*) from public.fact_station_30min f left join public.dim_station d using (station_id) "
     "where d.station_id is null",
     lambda v: v == 0, True, "Setiap baris fakta terhubung ke dim_station (R2)"),
    ("net_flow_trip_konsisten",
     "select count(*) from public.fact_station_30min where net_flow_trip <> trips_masuk - trips_keluar",
     lambda v: v == 0, True, "net_flow_trip = trips_masuk - trips_keluar (R6)"),
    ("kosong_penuh_konsisten",
     "select count(*) from public.fact_station_30min "
     "where n_snapshot is not null and (kosong <> (sepeda_tersedia = 0) or penuh <> (dok_tersedia = 0))",
     lambda v: v == 0, True, "Penanda kosong/penuh sesuai jumlah sepeda/dok (R6)"),
    ("nilai_tidak_negatif",
     "select count(*) from public.fact_station_30min "
     "where sepeda_tersedia < 0 or dok_tersedia < 0 or trips_keluar < 0 or trips_masuk < 0",
     lambda v: v == 0, True, "Tidak ada jumlah negatif"),
    ("kalender_terisi",
     "select count(*) from public.fact_station_30min "
     "where tanggal is null or jam is null or hari is null or akhir_pekan is null",
     lambda v: v == 0, True, "Kolom tanggal, jam, hari, akhir_pekan terisi"),
    ("data_streaming_segar_menit",
     "select coalesce(extract(epoch from now() - max(snapshot_terakhir)) / 60, 99999)::int "
     "from public.fact_station_30min",
     lambda v: v <= config.BATAS_SEGAR_MENIT, False,
     f"Snapshot GBFS terakhir kurang dari {config.BATAS_SEGAR_MENIT} menit lalu"),
    ("cakupan_cuaca_persen",
     "select coalesce(round(100.0 * count(suhu_c) / nullif(count(*), 0)), 0)::int "
     "from public.fact_station_30min where waktu < now() at time zone 'America/New_York'",
     lambda v: v >= 95, False, "Persentase baris fakta yang sudah punya data cuaca (R7)"),
    ("bulan_trip_dimuat",
     "select count(*) from public.etl_batch_loaded",
     lambda v: v >= 1, False, "Jumlah file trip bulanan yang sudah dimuat"),
    # ---- null check
    ("dim_stasiun_tidak_null",
     "select count(*) from public.dim_station where station_name is null or lat is null or lng is null "
     "or wilayah is null or wilayah_kode is null",
     lambda v: v == 0, True, "Nama, koordinat, wilayah, dan kode wilayah stasiun terisi"),
    ("fitur_turunan_tidak_null",
     "select count(*) from public.fact_station_30min "
     "where kategori_waktu is null or kategori_waktu_kode is null or jam_sibuk is null",
     lambda v: v == 0, True, "Kolom kelompok waktu dan jam sibuk terisi di semua baris"),
    ("normalisasi_terisi_bila_sumber_ada",
     "select count(*) from public.fact_station_30min where (suhu_c is not null and suhu_norm is null) "
     "or (angin_kmh is not null and angin_norm is null) or (trips_keluar is not null and trips_keluar_norm is null)",
     lambda v: v == 0, True, "Kolom normalisasi terisi bila nilai asalnya ada"),
    # ---- range check
    ("suhu_dalam_rentang",
     "select count(*) from public.fact_station_30min where suhu_c < -30 or suhu_c > 50 or angin_kmh < 0 "
     "or angin_kmh > 150 or hujan_mm < 0 or hujan_mm > 100",
     lambda v: v == 0, True, "Suhu -30..50 C, angin 0..150 km/jam, hujan 0..100 mm"),
    ("normalisasi_dalam_0_1",
     "select count(*) from public.fact_station_30min where suhu_norm not between 0 and 1 "
     "or angin_norm not between 0 and 1 or hujan_norm not between 0 and 1 or trips_keluar_norm not between 0 and 1 "
     "or rasio_isi not between 0 and 1",
     lambda v: v == 0, True, "Nilai normalisasi dan rasio isi berada di 0..1"),
    ("jam_hari_dalam_rentang",
     "select count(*) from public.fact_station_30min where jam not between 0 and 23 or hari not between 0 and 6",
     lambda v: v == 0, True, "Jam 0..23 dan hari 0..6"),
    ("sepeda_tidak_melebihi_kapasitas",
     "select count(*) from public.fact_station_30min f join public.dim_station d using (station_id) "
     "where f.sepeda_tersedia > d.capacity and d.capacity > 0",
     lambda v: v == 0, False, "Sepeda tersedia tidak melebihi kapasitas stasiun"),
    # ---- datatype consistency
    ("tipe_data_konsisten",
     "select count(*) from (values ('station_id','text'),('waktu','timestamp without time zone'),"
     "('tanggal','date'),('jam','smallint'),('hari','smallint'),('akhir_pekan','boolean'),('suhu_c','real'),"
     "('trips_keluar','integer'),('sepeda_tersedia','integer'),('n_snapshot','integer'),"
     "('snapshot_terakhir','timestamp with time zone'),('kategori_waktu','text'),('kategori_waktu_kode','smallint'),"
     "('suhu_norm','real'),('jam_sibuk','boolean')) v(kolom, tipe) "
     "left join information_schema.columns c on c.table_schema = 'public' and c.table_name = 'fact_station_30min' "
     "and c.column_name = v.kolom where c.data_type is distinct from v.tipe",
     lambda v: v == 0, True, "Tipe data kolom utama tabel fakta sesuai rancangan skema"),
    # ---- distribusi data
    ("proporsi_akhir_pekan_wajar",
     "select round(100.0 * count(*) filter (where akhir_pekan) / count(*))::int from public.fact_station_30min",
     lambda v: 24 <= v <= 34, False, "Persentase baris akhir pekan wajar (sekitar 28,6 persen)"),
    ("proporsi_kelompok_waktu_wajar",
     "select count(*) from (select kategori_waktu, 100.0 * count(*) / sum(count(*)) over () p "
     "from public.fact_station_30min group by 1) x where p < 12 or p > 30",
     lambda v: v == 0, False, "Setiap kelompok waktu memiliki 12..30 persen baris (dini hari dan pagi sekitar 25 persen)"),
    ("rata2_suhu_wajar",
     "select coalesce(round(avg(suhu_c)), -99)::int from public.fact_station_30min",
     lambda v: 0 <= v <= 30, False, "Rata-rata suhu seluruh data berada di 0..30 C"),
    ("extract_dicatat_2_hari_terakhir",
     "select count(*) from public.etl_extract_log where mulai > now() - interval '2 days'",
     lambda v: v >= 1, False, "Log extract tercatat dalam 2 hari terakhir"),
]

# Pemetaan ke enam kategori validasi pada panduan tugas besar (uniqueness, null, range, datatype,
# referential integrity, distribusi). Dipakai sebagai awalan keterangan di etl_quality_check.
KATEGORI = {
    "tidak_ada_duplikat_kunci": "uniqueness", "fakta_punya_stasiun": "referential integrity",
    "stasiun_hanya_jc_hb": "referential integrity",
    "kalender_terisi": "null", "dim_stasiun_tidak_null": "null", "fitur_turunan_tidak_null": "null",
    "normalisasi_terisi_bila_sumber_ada": "null",
    "nilai_tidak_negatif": "range", "slot_30_menit_valid": "range", "suhu_dalam_rentang": "range",
    "normalisasi_dalam_0_1": "range", "jam_hari_dalam_rentang": "range", "sepeda_tidak_melebihi_kapasitas": "range",
    "tipe_data_konsisten": "datatype",
    "proporsi_akhir_pekan_wajar": "distribusi", "proporsi_kelompok_waktu_wajar": "distribusi",
    "rata2_suhu_wajar": "distribusi",
}


def jalankan(conn):
    gagal_kritis, hasil = [], []
    with conn.cursor() as cur:
        cur.execute("set local statement_timeout = '600s'")
        for nama, sql, syarat, kritis, ket in CEK:
            cur.execute(sql)
            nilai = cur.fetchone()[0]
            nilai = int(nilai) if nilai is not None else None
            lolos = bool(nilai is not None and syarat(nilai))
            cur.execute("insert into public.etl_quality_check (nama_cek, lolos, nilai, keterangan) "
                        "values (%s, %s, %s, %s)",
                        (nama, lolos, str(nilai), f"[{KATEGORI[nama]}] {ket}" if nama in KATEGORI else ket))
            hasil.append((nama, lolos, nilai, kritis))
            if kritis and not lolos:
                gagal_kritis.append(f"{nama}={nilai}")
    conn.commit()
    return hasil, gagal_kritis


if __name__ == "__main__":
    c = load.connect()
    for row in jalankan(c)[0]:
        print(row)
