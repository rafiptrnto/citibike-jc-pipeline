"""Mengisi dash.banding di warehouse ETL: sumber tunggal dashboard pembanding "ETL vs ELT: pipeline mana yang lebih baik".

Angka diambil dari (1) eksperimen terkontrol (tambahan/eksperimen/hasil/ringkasan.csv), (2) log produksi kedua warehouse,
(3) metrik ML, (4) hasil validasi, dan (5) isi tabel fakta. Tidak ada angka yang ditulis tangan, kecuali jumlah baris
kode per fitur (dihitung dari repo, lihat KODE_PER_FITUR).

  DATABASE_URL=... DATABASE_URL_ELT=... python -m tambahan.banding.kumpulkan
"""
import os
from pathlib import Path

import pandas as pd
import psycopg2

RINGKASAN = Path(__file__).resolve().parent.parent / "eksperimen" / "hasil" / "ringkasan.csv"
SERI = 0.02          # selisih relatif sampai 2 persen dianggap seri
HARI = 7
MULAI_STATUS = "2026-10-23"      # hari penuh pertama data status slot rutin
SLOT_PER_HARI = 48
# baris kode untuk menambah fitur jam_sibuk. ETL: config 1, transform 4, load 3, DDL 1. ELT: satu ekspresi di 03_features.sql.
KODE_PER_FITUR = {"ETL": 9, "ELT": 1}
KOLOM = ["bagian", "kelompok", "metrik", "satuan", "pipeline", "dimensi", "urutan", "tanggal", "nilai", "nilai_etl",
         "nilai_elt", "pemenang", "catatan"]


def pemenang(etl, elt, kecil_lebih_baik=True):
    if etl is None or elt is None or pd.isna(etl) or pd.isna(elt):
        return "Belum ada data"
    if abs(etl - elt) <= SERI * max(abs(etl), abs(elt)):
        return "Seri"
    return "ETL" if (etl < elt) == kecil_lebih_baik else "ELT"


def _angka(v):
    return None if v is None or pd.isna(v) else float(v)


class Kumpulan:
    def __init__(self):
        self.baris = []

    def tambah(self, **k):
        self.baris.append({c: k.get(c) for c in KOLOM})

    def pasangan(self, bagian, kelompok, metrik, satuan, etl, elt, kecil=True, urutan=0, catatan=None, putuskan=True):
        for p, v in (("ETL", etl), ("ELT", elt)):
            self.tambah(bagian=bagian, kelompok=kelompok, metrik=metrik, satuan=satuan, pipeline=p, nilai=v,
                        urutan=urutan, catatan=catatan)
        if putuskan:
            self.tambah(bagian="keputusan", kelompok=kelompok, metrik=metrik, satuan=satuan, nilai=1, nilai_etl=etl,
                        nilai_elt=elt, pemenang=pemenang(etl, elt, kecil), urutan=urutan, catatan=catatan)


def dari_eksperimen(k, df):
    p = df[df["skala"] == 1.0].set_index("pendekatan")
    sumber = "Eksperimen terkontrol, 100% data, rata-rata 3 ulangan"
    g = lambda kol: (float(p.loc["etl", kol]), float(p.loc["elt", kol]))
    k.pasangan("eksperimen", "Batch besar", "Waktu total", "detik", *g("detik_total_rata"), urutan=1, catatan=sumber)
    k.pasangan("eksperimen", "Batch besar", "Memori puncak total", "MB", *g("memori_puncak_total_mb_rata"), urutan=2, catatan=sumber)
    k.pasangan("eksperimen", "Penyimpanan", "Ukuran tabel", "MB", *g("ukuran_mb_rata"), urutan=3, catatan=sumber)
    for i, t in enumerate(("extract", "transform", "load")):
        k.pasangan("tahap", "Batch besar", t.capitalize(), "detik", *g(f"detik_{t}_rata"), urutan=i, catatan=sumber, putuskan=False)
    if "cpu_total_detik_rata" in df.columns:
        for i, (kol, nama) in enumerate((("memori_puncak_python_mb_rata", "RAM Python"), ("memori_puncak_postgres_mb_rata", "RAM PostgreSQL"),
                                         ("memori_puncak_total_mb_rata", "RAM total"))):
            k.pasangan("sd_ram", "Sumber daya", nama, "MB", *g(kol), urutan=i, catatan=sumber, putuskan=False)
        for i, (kol, nama) in enumerate((("cpu_python_detik_rata", "CPU Python"), ("cpu_postgres_detik_rata", "CPU PostgreSQL"))):
            k.pasangan("sd_cpu", "Sumber daya", nama, "detik", *g(kol), urutan=i, catatan=sumber, putuskan=False)
        k.pasangan("sd_cpu", "Sumber daya", "CPU total", "detik", *g("cpu_total_detik_rata"), urutan=2, catatan=sumber)
        k.pasangan("sd_io", "Sumber daya", "Tulis disk", "MB", *g("disk_tulis_mb_rata"), urutan=3, catatan=sumber)
        k.pasangan("sd_io", "Sumber daya", "Jaringan Python-database", "MB", *g("jaringan_mb_rata"), urutan=3.5, catatan=sumber)
        # throughput = baris / waktu total, jadi tidak ikut dihitung sebagai kemenangan terpisah
        k.pasangan("sd_throughput", "Sumber daya", "Throughput", "baris/detik", *g("throughput_baris_per_detik_rata"), kecil=False, urutan=4,
                   catatan=sumber, putuskan=False)
    skala = lambda r: f"{round(r['baris_bersih_rata'] / 1000)} ribu ({int(r['skala'] * 100)}%)"
    for _, r in df.iterrows():
        k.tambah(bagian="skala_ram", metrik="RAM total", satuan="MB", pipeline=r["pendekatan"].upper(), dimensi=skala(r),
                 urutan=r["baris_bersih_rata"], nilai=r["memori_puncak_total_mb_rata"])
        k.tambah(bagian="skala", metrik="Waktu total", satuan="detik", pipeline=r["pendekatan"].upper(),
                 dimensi=skala(r), urutan=r["baris_bersih_rata"], nilai=r["detik_total_rata"],
                 catatan=f"simpangan baku {r['detik_total_std']} detik")


SQL_LOG = """select (mulai at time zone 'Asia/Jakarta')::date tanggal, count(*) filter (where status = 'sukses') sukses,
                    count(*) filter (where status = 'gagal') gagal, avg(durasi_detik) filter (where status = 'sukses') detik,
                    count(durasi_detik) filter (where status = 'sukses') n_detik
             from {t} where job = '{j}' and mulai > now() - interval '{h} days' group by 1 order by 1"""


def dari_produksi(k, q_etl, q_elt):
    a = q_etl(SQL_LOG.format(t="public.etl_log_run", j="stream", h=HARI))
    b = q_elt(SQL_LOG.format(t="elt.run_log", j="elt_stream", h=HARI))
    for p, d in (("ETL", a), ("ELT", b)):
        for r in d.itertuples():
            k.tambah(bagian="produksi_harian", metrik="Run sukses", satuan="run", pipeline=p, tanggal=r.tanggal, nilai=r.sukses)
            k.tambah(bagian="produksi_harian", metrik="Run gagal", satuan="run", pipeline=p, tanggal=r.tanggal, nilai=r.gagal)
    def rata(d):
        n = d["n_detik"].sum()
        return float((d["detik"].astype(float).fillna(0) * d["n_detik"]).sum() / n) if n else None
    andal = lambda d: float(100 * d["sukses"].sum() / max(d["sukses"].sum() + d["gagal"].sum(), 1))
    ket = f"Log produksi {HARI} hari terakhir"
    k.pasangan("produksi", "Streaming kecil", "Waktu per snapshot", "detik", rata(a), rata(b), urutan=4,
               catatan=ket + "; diukur dari awal extract sampai data tersimpan")
    k.pasangan("produksi", "Keandalan", "Run streaming sukses", "%", andal(a), andal(b), kecil=False, urutan=5, catatan=ket)
    uk = "select pg_database_size(current_database()) / 1048576.0 mb"
    k.pasangan("produksi", "Penyimpanan", "Ukuran database produksi", "MB", float(q_etl(uk)["mb"][0]), float(q_elt(uk)["mb"][0]),
               urutan=6, catatan="Termasuk ruang kosong bekas update; raw streaming ELT hanya disimpan 2 hari", putuskan=False)


def dari_ml(k, q_etl, q_elt):
    s = "select mae, rmse, r2, mae_baseline, detik_latih from {} order by id desc limit 1"
    a, b = q_etl(s.format("public.ml_hasil")).iloc[0], q_elt(s.format("elt.ml_hasil")).iloc[0]
    for i, (kol, nama, kecil) in enumerate((("mae", "MAE", True), ("rmse", "RMSE", True), ("r2", "R2", False))):
        k.pasangan("ml", "Machine learning", nama, "trip" if kecil else "", float(a[kol]), float(b[kol]), kecil, 7 + i,
                   "Model yang sama, dilatih dari warehouse masing-masing", putuskan=kol == "mae")
    k.tambah(bagian="ml", metrik="MAE", satuan="trip", pipeline="Baseline", nilai=float(a["mae_baseline"]), urutan=7,
             catatan="Rata-rata per stasiun dan jam")


def dari_kualitas(k, q_etl, q_elt):
    a = q_etl("select nama_cek, lolos from public.etl_quality_check where dicek_pada > (select max(dicek_pada) from public.etl_quality_check) - interval '10 minutes'")
    b = q_elt("select aturan, hasil from meta.validasi where dicek_pada = (select max(dicek_pada) from meta.validasi)")
    k.pasangan("kualitas", "Kualitas data", "Aturan validasi lolos", "%", 100.0 * a["lolos"].mean(), 100.0 * (b["hasil"] == "PASS").mean(),
               kecil=False, urutan=10, catatan=f"ETL {int(a['lolos'].sum())}/{len(a)}, ELT {int((b['hasil'] == 'PASS').sum())}/{len(b)}; jumlah aturan berbeda", putuskan=False)
    s = """select count(*) filter (where trips_keluar is not null) baris_trip, sum(trips_keluar) trip,
                  count(n_snapshot) slot, 100.0 * avg(kosong::int) kosong from {}"""
    x, y = q_etl(s.format("public.fact_station_30min")).iloc[0], q_elt(s.format("elt.fact_station_30min")).iloc[0]
    k.pasangan("hasil", "Kualitas data", "Total trip", "trip", float(x["trip"]), float(y["trip"]), kecil=False, urutan=11, catatan="Kesamaan hasil")
    k.pasangan("hasil", "Kelengkapan streaming", "Slot stasiun terisi", "baris", _angka(x["slot"]), _angka(y["slot"]), kecil=False, urutan=12,
               catatan="Seluruh periode", putuskan=False)
    k.pasangan("hasil", "Kualitas data", "Slot kosong", "%", _angka(x["kosong"]), _angka(y["kosong"]), urutan=13, catatan="Kesamaan hasil", putuskan=False)


# (kategori, aturan, kunci ETL, aturan ELT). Kunci ETL: v: = etl_validasi (trip mentah dan bersih), q: = etl_quality_check (warehouse).
ATURAN_BERSAMA = [
    ("Uniqueness", "Satu baris per stasiun per slot", ["q:tidak_ada_duplikat_kunci"], "kunci_fakta_unik"),
    ("Uniqueness", "ride_id unik", ["v:ride_id_unik"], "ride_id_unik"),
    ("Null", "Kolom kalender fakta terisi", ["q:kalender_terisi"], "kolom_wajib_terisi"),
    ("Range", "Durasi trip 1 menit sampai 24 jam", ["v:durasi_wajar"], "durasi_trip_wajar"),
    ("Range", "Jumlah, jam, dan cuaca dalam rentang", ["q:nilai_tidak_negatif", "q:suhu_dalam_rentang", "q:jam_hari_dalam_rentang"], "nilai_dalam_rentang"),
    ("Datatype", "Tipe kolom sesuai rancangan", ["q:tipe_data_konsisten"], "tipe_kolom_sesuai"),
    ("Referential integrity", "Setiap fakta punya stasiun", ["q:fakta_punya_stasiun"], "fakta_punya_stasiun"),
    ("Distribusi", "Median durasi berubah paling banyak 5%", ["v:median_durasi_stabil"], "median_durasi_stabil"),
]
SQL_KAPASITAS = """select count(*) n from {0}.fact_station_30min f join {0}.dim_station d using (station_id)
                   where f.sepeda_tersedia > d.capacity and d.capacity > 0"""
SQL_LENGKAP = """select tanggal, count(distinct waktu) n from {}.fact_station_30min where n_snapshot is not null
                 and tanggal >= '{}' and tanggal < (now() at time zone 'America/New_York')::date group by 1 order by 1"""


def status(etl, elt):
    if pd.isna(etl) or pd.isna(elt):
        return "Belum ada data"
    gagal = [p for p, n in (("ETL", etl), ("ELT", elt)) if n > 0]
    return "FAIL (" + " dan ".join(gagal) + ")" if gagal else "PASS"


def dari_validasi(k, q_etl, q_elt):
    """Aturan yang diperiksa di kedua pipeline, berisi jumlah pelanggaran. nilai = pelanggaran pada data mentah (bila diukur)."""
    v = q_etl("""select tahap, aturan, sum(pelanggaran) n from (select distinct on (bulan, tahap, aturan) * from public.etl_validasi
                 order by bulan, tahap, aturan, dicek_pada desc) x group by 1, 2""")
    q = q_etl("select distinct on (nama_cek) nama_cek, nilai from public.etl_quality_check order by nama_cek, dicek_pada desc")
    e = q_elt("select aturan, pelanggaran from meta.validasi where dicek_pada = (select max(dicek_pada) from meta.validasi)")
    etl = {"v:" + r.aturan: float(r.n) for r in v[v["tahap"] == "sesudah"].itertuples()}
    etl.update({"q:" + r.nama_cek: float(r.nilai) for r in q.itertuples()})
    mentah = {"v:" + r.aturan: float(r.n) for r in v[v["tahap"] == "sebelum"].itertuples()}
    elt = {r.aturan: float(r.pelanggaran) for r in e.itertuples()}
    for i, (kat, nama, kunci, aturan) in enumerate(ATURAN_BERSAMA, 1):
        a = sum(etl.get(x, float("nan")) for x in kunci)
        b = elt.get(aturan, float("nan"))
        k.tambah(bagian="validasi", kelompok=kat, metrik=nama, satuan="pelanggaran", urutan=i, nilai=mentah.get(kunci[0]),
                 nilai_etl=a, nilai_elt=b, pemenang=status(a, b))
    a, b = (float(f(SQL_KAPASITAS.format(s))["n"][0]) for f, s in ((q_etl, "public"), (q_elt, "elt")))
    k.tambah(bagian="validasi", kelompok="Range", metrik="Sepeda tidak melebihi kapasitas stasiun", satuan="pelanggaran",
             urutan=len(ATURAN_BERSAMA) + 1, nilai_etl=a, nilai_elt=b, pemenang=status(a, b),
             catatan="Berasal dari laporan sumber GBFS, bukan dari pipeline; dibiarkan dan ditandai")


def dari_tahap_baris(k, q_etl, q_elt):
    a = q_etl("""select sum(baris_mentah) mentah, sum(baris_bersih) bersih from public.etl_batch_loaded
                 where bulan >= (select to_char(min(tanggal), 'YYYYMM') from public.fact_station_30min)""").iloc[0]
    b = q_elt("select (select count(*) from raw_elt.trips) mentah, (select count(*) from staging.trips) bersih").iloc[0]
    s = "select sum(trips_keluar) trip, count(*) baris from {}.fact_station_30min"
    x, y = q_etl(s.format("public")).iloc[0], q_elt(s.format("elt")).iloc[0]
    for i, (nama, m, n) in enumerate((("1. Trip mentah (extract)", a["mentah"], b["mentah"]), ("2. Trip bersih (transform)", a["bersih"], b["bersih"]),
                                      ("3. Trip terhitung di tabel fakta", x["trip"], y["trip"]), ("4. Baris tabel fakta (stasiun x slot)", x["baris"], y["baris"])), 1):
        k.tambah(bagian="baris", kelompok="Baris per tahap", metrik=nama, satuan="baris", urutan=i, nilai_etl=float(m), nilai_elt=float(n))


def dari_kelengkapan(k, q_etl, q_elt):
    """Persentase slot 30 menit yang punya snapshot. Seluruh periode status rutin, supaya rentang tidak dipilih-pilih."""
    rata = []
    for p, f, s in (("ETL", q_etl, "public"), ("ELT", q_elt, "elt")):
        d = f(SQL_LENGKAP.format(s, MULAI_STATUS))
        n = {str(r.tanggal)[:10]: int(r.n) for r in d.itertuples()}
        hari = pd.date_range(MULAI_STATUS, max(n)) if n else []
        for h in hari:
            k.tambah(bagian="kelengkapan", metrik="Slot dengan snapshot", satuan="%", pipeline=p, tanggal=h.date(),
                     nilai=100.0 * n.get(str(h.date()), 0) / SLOT_PER_HARI)
        rata.append(100.0 * sum(n.values()) / (SLOT_PER_HARI * len(hari)) if len(hari) else None)
    k.pasangan("kelengkapan_total", "Keandalan", "Kelengkapan snapshot", "%", *rata, kecil=False, urutan=5.5,
               catatan=f"Slot 30 menit yang terisi sejak {MULAI_STATUS}")


def simpulkan(k):
    """Satu baris rekomendasi yang disusun dari baris keputusan."""
    d = pd.DataFrame([b for b in k.baris if b["bagian"] == "keputusan"])
    n = d["pemenang"].value_counts()
    menang = lambda p: ", ".join(d.loc[d["pemenang"] == p, "metrik"].str.lower()) or "-"
    a, b = int(n.get("ETL", 0)), int(n.get("ELT", 0))
    juara = "ELT" if b > a else "ETL" if a > b else "Seri"
    k.tambah(bagian="kesimpulan", metrik="Pipeline yang lebih baik", nilai=max(a, b), nilai_etl=a, nilai_elt=b, pemenang=juara,
             catatan=f"ELT unggul pada: {menang('ELT')}. ETL unggul pada: {menang('ETL')}. Seri: {menang('Seri')}.")


def kumpulkan(q_etl, q_elt):
    k = Kumpulan()
    dari_eksperimen(k, pd.read_csv(RINGKASAN))
    dari_produksi(k, q_etl, q_elt)
    dari_ml(k, q_etl, q_elt)
    dari_kualitas(k, q_etl, q_elt)
    dari_validasi(k, q_etl, q_elt)
    dari_tahap_baris(k, q_etl, q_elt)
    dari_kelengkapan(k, q_etl, q_elt)
    k.pasangan("kode", "Kemudahan perubahan", "Baris kode per fitur baru", "baris", KODE_PER_FITUR["ETL"], KODE_PER_FITUR["ELT"], urutan=14,
               catatan="Dihitung dari fitur jam_sibuk di repo")
    simpulkan(k)
    return k.baris


def main():
    from etl.load import query_df
    a, b = (psycopg2.connect(os.environ[v], connect_timeout=30) for v in ("DATABASE_URL", "DATABASE_URL_ELT"))
    try:
        baris = kumpulkan(lambda s: query_df(a, s), lambda s: query_df(b, s))
        with a.cursor() as cur:
            cur.execute("delete from dash.banding")
            for r in baris:
                v = [None if r[c] is None or (isinstance(r[c], float) and pd.isna(r[c])) else r[c].item() if hasattr(r[c], "item") else r[c] for c in KOLOM]
                cur.execute(f"insert into dash.banding ({', '.join(KOLOM)}) values ({', '.join(['%s'] * len(KOLOM))})", v)
        a.commit()
        print(f"{len(baris)} baris; {baris[-1]['pemenang']}: {baris[-1]['catatan']}")
    finally:
        a.close(); b.close()


if __name__ == "__main__":
    main()
