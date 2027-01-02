"""Eksperimen ETL vs ELT (Bagian IV tugas besar) di PostgreSQL lokal yang terisolasi (tidak menyentuh Supabase).

Beban kerja : trip data Citi Bike Jersey City Oktober-November 2026 (sama dengan cakupan warehouse) + cuaca.
Skala       : 25%, 50%, 75%, 100% baris trip (sampel acak tetap, SAMA untuk ETL dan ELT).
Ulangan     : 3 kali per kombinasi; hasil dilaporkan sebagai rata-rata dan simpangan baku.
Tahap       : ETL  = Extract (baca file) -> Transform (Python/pandas) -> Load (upsert ke fakta)
              ELT  = Extract (baca file) -> Load (COPY ke raw) -> Transform (SQL di database)
Metrik      : waktu per tahap, waktu end-to-end, memori puncak (proses Python + server PostgreSQL, PSS),
              CPU (detik, Python + PostgreSQL), tulis disk PostgreSQL, lalu lintas jaringan Python-database (loopback),
              throughput, ukuran penyimpanan, kualitas (baris bersih/dibuang), kesamaan hasil (checksum tabel fakta).
Cuaca dan dimensi stasiun disiapkan sama untuk keduanya dan tidak ikut diukur.

  python -m tambahan.eksperimen.bandingkan --siapkan      # unduh trip + cuaca sekali
  python -m tambahan.eksperimen.bandingkan --semua        # seluruh eksperimen -> tambahan/eksperimen/hasil/*.csv
"""
import argparse
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent
DATA, HASIL = ROOT / "data", ROOT / "hasil"
BULAN = ["202610", "202611"]
SKALA = [0.25, 0.5, 0.75, 1.0]
ULANG = 3
PORT = os.environ.get("EXP_PGPORT", "5433")
BIN = next(Path("/usr/lib/postgresql").glob("*/bin"), None)


# ------------------------------------------------------------------ memori (PSS) proses Python + server PostgreSQL
def _pss_mb(pid):
    try:
        for baris in open(f"/proc/{pid}/smaps_rollup"):
            if baris.startswith("Pss:"):
                return int(baris.split()[1]) / 1024
    except OSError:
        pass
    return 0.0


def _pids_pg():
    out = []
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                cmd = open(f"/proc/{d}/cmdline", "rb").read().decode(errors="ignore")
                if "postgres" in cmd and os.stat(f"/proc/{d}").st_uid == os.getuid():
                    out.append(int(d))
            except OSError:
                pass
    return out


# ------------------------------------------------------------------ CPU, disk, dan jaringan (dibaca dari /proc)
def _cpu_dari_stat(teks, dengan_anak):
    """Detik CPU dari isi /proc/PID/stat. dengan_anak: tambahkan proses anak yang sudah selesai (cutime, cstime)."""
    k = teks.rsplit(")", 1)[1].split()                 # nama proses bisa memuat spasi, jadi dipotong setelah ')'
    tik = int(k[11]) + int(k[12]) + (int(k[13]) + int(k[14]) if dengan_anak else 0)
    return tik / os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else tik / 100


def _cpu_pg():
    total, pids = 0.0, set(_pids_pg())
    for p in pids:
        try:
            teks = open(f"/proc/{p}/stat").read()
            induk = int(teks.rsplit(")", 1)[1].split()[1])
            total += _cpu_dari_stat(teks, dengan_anak=induk not in pids)       # hanya postmaster yang menampung anak
        except OSError:
            pass
    return total


def _tulis_disk_pg():
    total = 0
    for p in _pids_pg():
        try:
            for b in open(f"/proc/{p}/io"):
                if b.startswith("write_bytes:"):
                    total += int(b.split()[1])
        except OSError:
            pass
    return total / 1e6


def _jaringan_lo():
    """MB yang lewat loopback; di eksperimen ini hanya komunikasi Python dengan PostgreSQL."""
    try:
        for b in open("/proc/net/dev"):
            if b.strip().startswith("lo:"):
                return int(b.split(":")[1].split()[0]) / 1e6
    except OSError:
        pass
    return 0.0


class Pemantau(threading.Thread):
    """Mengambil sampel memori tiap 0,1 detik; menyimpan puncak Python, puncak PostgreSQL, dan puncak gabungan."""
    def __init__(self):
        super().__init__(daemon=True)
        self.stop, self.py, self.pg, self.total = False, 0.0, 0.0, 0.0
        self.cpu_sendiri = 0.0          # CPU milik pemantau, dikurangkan dari CPU Python

    def run(self):
        while not self.stop:
            p, g = _pss_mb(os.getpid()), sum(_pss_mb(x) for x in _pids_pg())
            self.py, self.pg, self.total = max(self.py, p), max(self.pg, g), max(self.total, p + g)
            self.cpu_sendiri = time.thread_time()
            time.sleep(0.1)


# ------------------------------------------------------------------ persiapan data
def baca_cuaca_tersimpan():
    """Cuaca Open-Meteo Okt-Nov 2026 dari repo (API membatasi IP runner GitHub, HTTP 429; sekaligus agar bisa diulang persis)."""
    teks = pd.read_csv(ROOT / "cuaca_okt_nov_2026.csv", dtype=str)
    angka = teks.copy()
    angka["hour_ts"] = pd.to_datetime(angka["hour_ts"])
    for c in ("temperature_2m", "precipitation", "wind_speed_10m"):
        angka[c] = pd.to_numeric(angka[c])
    return angka, teks


def siapkan():
    from etl import extract as x
    DATA.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    os.environ["RAW_DIR"] = str(DATA / "raw_zip")
    x.RAW_DIR = Path(os.environ["RAW_DIR"])
    for b in BULAN:
        df = x.extract_etl_source1(b)
        df.to_csv(DATA / f"JC-{b}.csv", index=False)
        print(f"{b}: {len(df):,} baris")
    json.dump({"detik_unduh_s3": round(time.time() - t0, 2)}, open(DATA / "unduh.json", "w"))
    cuaca_etl, cuaca_elt = baca_cuaca_tersimpan()
    cuaca_etl.to_pickle(DATA / "cuaca_etl.pkl")
    cuaca_elt.to_pickle(DATA / "cuaca_elt.pkl")
    for skala in SKALA:
        for b in BULAN:
            d = pd.read_csv(DATA / f"JC-{b}.csv", dtype=str, keep_default_na=False)
            d.sample(frac=skala, random_state=7).sort_index().to_csv(DATA / f"JC-{b}-{int(skala * 100)}.csv", index=False)


# ------------------------------------------------------------------ database lokal
def _sh(*args):
    subprocess.run(args, check=True, capture_output=True)


def mulai_server(pgdata="/tmp/exp_pgdata"):
    _sh(str(BIN / "initdb"), "-D", pgdata, "-A", "trust", "-U", "postgres")
    _sh(str(BIN / "pg_ctl"), "-D", pgdata, "-o", f"-p {PORT} -k /tmp -c fsync=off", "-l", "/tmp/exp_pg.log", "-w", "start")
    subprocess.run(["psql", "-q", "-c", "create role anon nologin", url("postgres")], check=True, capture_output=True)  # role bawaan Supabase dipakai skema
    return pgdata


def hentikan_server(pgdata):
    _sh(str(BIN / "pg_ctl"), "-D", pgdata, "-m", "fast", "stop")


def url(db):
    return f"postgresql://postgres@127.0.0.1:{PORT}/{db}"


def sql_file(db, *files):
    for f in files:
        r = subprocess.run(["psql", "-v", "ON_ERROR_STOP=1", "-q", "-f", str(f), url(db)], capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError(f"psql gagal pada {f}: {r.stderr[-800:]}")


# ------------------------------------------------------------------ satu eksperimen
def satu(pendekatan, skala, ulangan):
    db = f"exp_{pendekatan}"
    os.environ["DATABASE_URL"] = url(db)
    subprocess.run(["psql", "-q", "-c", f"drop database if exists {db}", "-c", f"create database {db}", url("postgres")],
                   check=True, capture_output=True)
    repo = ROOT.parent.parent
    sql_file(db, *( [repo / "sql/001_etl_schema.sql", repo / "sql/003_etl_fitur.sql", repo / "sql/004_etl_validasi_dim_date.sql"] if pendekatan == "etl"
                  else [repo / "sql/002_elt_schema.sql", repo / "sql/elt/00_ddl_staging_mart_meta.sql", repo / "sql/elt/03_features.sql"]))
    from etl import config, load
    from etl import transform as T
    conn = load.connect()
    # ---- persiapan yang sama untuk keduanya (tidak diukur): cuaca
    if pendekatan == "etl":
        w = T.transform_weather(pd.read_pickle(DATA / "cuaca_etl.pkl"))
        for kol, norm in (("suhu_c", "suhu_norm"), ("angin_kmh", "angin_norm"), ("hujan_mm", "hujan_norm")):
            w[norm] = T.minmax(w[kol], kol)
        load.load_weather(conn, w)
    else:
        from elt import load as eload
        from elt import mart
        from elt import transform as et
        eload.load_weather_raw(conn, pd.read_pickle(DATA / "cuaca_elt.pkl"), config.ARCHIVE_URL)
        et.transform_cuaca(conn)
    conn.commit()

    mem = Pemantau()
    mem.start()
    t = {"extract": 0.0, "transform": 0.0, "load": 0.0}
    r = {"mentah": 0, "bersih": 0}
    cpu_py0, cpu_pg0, disk0, net0 = time.process_time(), _cpu_pg(), _tulis_disk_pg(), _jaringan_lo()
    tot0 = time.time()
    for bulan in BULAN:
        os.environ["TRIP_FILE_LOKAL"] = str(DATA / f"JC-{bulan}-{int(skala * 100)}.csv")
        if pendekatan == "etl":
            from etl import extract
            a = time.time(); raw = extract.extract_etl_source1(bulan); t["extract"] += time.time() - a
            a = time.time()
            dim = load.baca_dim(conn)
            bersih, ringkas = T.bersihkan_trips(raw, bulan)
            bersih, dim_baru = T.petakan_stasiun_trip(bersih, dim)
            fakta = T.agregasi_trips(bersih, bulan)
            awal = pd.Timestamp(f"{bulan[:4]}-{bulan[4:]}-01"); akhir = awal + pd.offsets.MonthBegin(1)
            cuaca = load.baca_cuaca(conn, awal.to_pydatetime(), akhir.to_pydatetime())
            cuaca["hour_ts"] = pd.to_datetime(cuaca["hour_ts"])
            for c in cuaca.columns.drop("hour_ts"):
                if cuaca[c].dtype == object:
                    cuaca[c] = pd.to_numeric(cuaca[c], errors="coerce")      # numeric PostgreSQL -> Decimal -> float
            fakta = T.tambah_fitur(T.tambah_kalender(T.gabung_cuaca(fakta, cuaca)))
            t["transform"] += time.time() - a
            a = time.time(); load.load_dim_historical(conn, dim_baru); load.load_fact_trips(conn, fakta); conn.commit()
            t["load"] += time.time() - a
            r["mentah"] += ringkas["baris_mentah"]; r["bersih"] += ringkas["baris_bersih"]
        else:
            from elt import extract
            a = time.time(); trips, src = extract.extract_trips_raw(bulan); t["extract"] += time.time() - a
            a = time.time(); batch, n, _ = eload.load_trips_raw(conn, trips, bulan, src); conn.commit(); t["load"] += time.time() - a
            a = time.time(); ringkas = et.transform_trips(conn, bulan, batch, lambda *x: None); mart.proses_bulan(conn, bulan); conn.commit(); t["transform"] += time.time() - a
            r["mentah"] += ringkas["mentah"]; r["bersih"] += ringkas["bersih"]
    ujung = time.time() - tot0
    cpu_py = time.process_time() - cpu_py0 - mem.cpu_sendiri
    cpu_pg, disk, net = _cpu_pg() - cpu_pg0, _tulis_disk_pg() - disk0, _jaringan_lo() - net0
    time.sleep(0.3)
    mem.stop = True
    fakta_t = "public.fact_station_30min" if pendekatan == "etl" else "mart.fakta_fitur"
    with conn.cursor() as cur:
        cur.execute(f"select count(*), coalesce(sum(trips_keluar),0), coalesce(sum(trips_masuk),0), "
                    f"md5(string_agg(station_id||waktu::text||trips_keluar||'/'||trips_masuk||'/'||trips_member||'/'||trips_ebike||'/'||trips_outlier||'/'||jam_sibuk||'/'||kategori_waktu_kode, ',' order by station_id, waktu)) from {fakta_t}")
        n_fakta, s_k, s_m, md5 = cur.fetchone()
        cur.execute("select coalesce(sum(pg_total_relation_size(c.oid)),0) from pg_class c join pg_namespace n on n.oid=c.relnamespace "
                    "where c.relkind='r' and n.nspname in ('public','raw_elt','elt','staging','mart')")
        ukuran = cur.fetchone()[0]
    conn.close()
    return {"pendekatan": pendekatan, "skala": skala, "ulangan": ulangan, "baris_mentah": r["mentah"],
            "baris_bersih": r["bersih"], "dibuang": r["mentah"] - r["bersih"], "baris_fakta": int(n_fakta),
            "trips_keluar": int(s_k), "trips_masuk": int(s_m), "checksum": md5,
            "detik_extract": round(t["extract"], 2), "detik_transform": round(t["transform"], 2),
            "detik_load": round(t["load"], 2), "detik_total": round(ujung, 2),
            "memori_puncak_python_mb": round(mem.py, 1), "memori_puncak_postgres_mb": round(mem.pg, 1),
            "memori_puncak_total_mb": round(mem.total, 1), "ukuran_mb": round(float(ukuran) / 1e6, 1),
            "cpu_python_detik": round(cpu_py, 2), "cpu_postgres_detik": round(cpu_pg, 2), "cpu_total_detik": round(cpu_py + cpu_pg, 2),
            "cpu_rata_persen": round(100 * (cpu_py + cpu_pg) / ujung, 1), "disk_tulis_mb": round(disk, 1),
            "jaringan_mb": round(net, 1), "throughput_baris_per_detik": round(r["bersih"] / ujung, 1)}


def semua():
    HASIL.mkdir(parents=True, exist_ok=True)
    pgdata = mulai_server()
    baris = []
    try:
        for ulangan in range(1, ULANG + 1):
            for skala in SKALA:
                for p in ("etl", "elt"):
                    out = subprocess.run([sys.executable, "-m", "tambahan.eksperimen.bandingkan", "--satu", p, str(skala), str(ulangan)],
                                         capture_output=True, text=True, cwd=ROOT.parent.parent, env=os.environ.copy())
                    if out.returncode:
                        raise RuntimeError(out.stderr[-2000:])
                    h = json.loads(out.stdout.strip().splitlines()[-1])
                    baris.append(h)
                    print(p, skala, ulangan, h["detik_total"], "s", h["memori_puncak_total_mb"], "MB", flush=True)
    finally:
        hentikan_server(pgdata)
    df = pd.DataFrame(baris)
    df.to_csv(HASIL / "mentah.csv", index=False)
    kunci = ["pendekatan", "skala"]
    angka = [c for c in df.columns if c.startswith(("detik", "memori", "ukuran", "cpu", "disk", "jaringan", "throughput")) or c in ("baris_fakta", "baris_bersih", "dibuang")]
    rata, std = df.groupby(kunci)[angka].mean().round(2), df.groupby(kunci)[angka].std().round(2)
    ringkas = rata.join(std, lsuffix="_rata", rsuffix="_std").reset_index()
    ringkas.to_csv(HASIL / "ringkasan.csv", index=False)
    sama = df.groupby(["skala", "ulangan"])["checksum"].nunique().eq(1)
    json.dump({"hasil_fakta_identik": bool(sama.all()), "jumlah_perbandingan": int(len(sama)),
               "cpu": os.cpu_count()}, open(HASIL / "kesamaan.json", "w"))
    print("=== ringkasan.csv")
    print(ringkas.to_csv(index=False))
    print("Hasil fakta ETL = ELT pada semua skala/ulangan:", bool(sama.all()))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--siapkan", action="store_true")
    ap.add_argument("--semua", action="store_true")
    ap.add_argument("--satu", nargs=3, metavar=("PENDEKATAN", "SKALA", "ULANGAN"))
    a = ap.parse_args()
    if a.siapkan:
        siapkan()
    elif a.semua:
        semua()
    else:
        print(json.dumps(satu(a.satu[0], float(a.satu[1]), int(a.satu[2]))))
