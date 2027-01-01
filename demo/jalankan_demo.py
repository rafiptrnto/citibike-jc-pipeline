"""Peragaan: memasukkan file trip dummy lewat fungsi ETL dan ELT yang SAMA dengan pipeline asli.

  python -m demo.jalankan_demo --dry-run     # hanya Extract+Transform di memori, tanpa database
  python -m demo.jalankan_demo --etl         # muat ke warehouse ETL  (butuh DATABASE_URL)
  python -m demo.jalankan_demo --elt         # muat ke warehouse ELT  (butuh DATABASE_URL)

File yang dibaca adalah satu-satunya .csv di demo/data/ (--dry-run memakai demo/contoh/ bila folder itu kosong).
Data dummy sebelumnya selalu dihapus dulu, jadi file boleh diganti dan di-upload berulang kali.
"""
import argparse
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from demo.bersihkan_demo import BULAN, hapus_dummy, total_trip

SINI = Path(__file__).parent
AWAL, AKHIR = pd.Timestamp("2027-01-01"), pd.Timestamp("2027-02-01")
MAKS_BARIS = 20_000                           # agar database gratis tidak terbebani
KOLOM = ["ride_id", "rideable_type", "started_at", "ended_at", "start_station_name", "start_station_id",
         "end_station_name", "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng", "member_casual"]


def cari_file(contoh=False):
    f = sorted((SINI / "data").glob("*.csv")) or (sorted((SINI / "contoh").glob("*.csv")) if contoh else [])
    if len(f) != 1:
        raise SystemExit(f"Harus ada tepat satu file .csv di demo/data/, ditemukan {len(f)}: {[x.name for x in f]}")
    return f[0]


def periksa(file):
    """Menolak file yang salah bentuk sebelum database disentuh. Mengembalikan (slot awal, slot akhir eksklusif)."""
    d = pd.read_csv(file, dtype=str)
    kurang = [k for k in KOLOM if k not in d.columns]
    if kurang:
        raise SystemExit(f"Kolom tidak lengkap: {kurang}. Simpan file dengan pemisah koma (Excel Indonesia memakai titik koma).")
    if not 1 <= len(d) <= MAKS_BARIS:
        raise SystemExit(f"Jumlah baris {len(d)}; batasnya 1 sampai {MAKS_BARIS}.")
    t = pd.to_datetime(d["started_at"], errors="coerce", format="%Y-%m-%d %H:%M:%S").dropna()
    if t.empty:
        raise SystemExit("Kolom started_at harus berformat YYYY-MM-DD HH:MM:SS, misalnya 2027-01-20 08:15:00.")
    if t.min() < AWAL or t.max() >= AKHIR:
        raise SystemExit(f"Tanggal harus di Januari 2027; file berisi {t.min()} sampai {t.max()}.")
    return t.min().normalize(), t.max().normalize() + pd.Timedelta(days=1)


def periksa_stasiun(file, dikenal):
    d = pd.read_csv(file, dtype=str)
    asing = (set(d["start_station_id"].dropna()) | set(d["end_station_id"].dropna())) - set(dikenal)
    if asing:
        raise SystemExit(f"ID stasiun tidak dikenal: {sorted(asing)[:10]}. Pakai ID yang ada di file contoh.")


def lapor(baris):
    """Cetak ke log dan, bila di GitHub Actions, ke halaman ringkasan."""
    print("\n".join(baris), flush=True)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write("\n\n".join(baris) + "\n\n")


def _selesai(conn, jalur, sebelum, t0):
    with conn.cursor() as cur:
        cur.execute("select dash.refresh_all()")
    sesudah = total_trip(conn)
    conn.commit()
    lapor([f"[{jalur}] DASHBOARD : total trip {sebelum:,} -> {sesudah:,} (+{sesudah - sebelum:,}), selesai {time.time() - t0:.1f} detik"])


def dry_run():
    from etl import extract
    from etl import transform as T
    from demo.buat_data_dummy import STASIUN
    file = cari_file(contoh=True)
    awal, batas = periksa(file)
    periksa_stasiun(file, [s[0] for s in STASIUN])
    os.environ["DEMO_TRIP_FILE"] = str(file)
    dim = pd.DataFrame([{"station_id": i, "station_name": n} for i, n, _, _ in STASIUN])
    raw = extract.extract_etl_source1(BULAN)
    bersih, r = T.bersihkan_trips(raw, BULAN)
    bersih, _ = T.petakan_stasiun_trip(bersih, dim)
    fakta = T.agregasi_trips(bersih, BULAN)
    fakta = fakta[(fakta["waktu"] >= awal) & (fakta["waktu"] < batas)]
    lapor([f"[uji] {file.name}: {len(raw)} baris mentah -> {len(bersih)} bersih "
           f"(duplikat {r['duplikat_ride_id']}, durasi tidak wajar {r['durasi_tidak_wajar']}) -> {len(fakta)} baris fakta",
           "[uji] tidak ada yang ditulis ke database"])
    return fakta


def etl():
    from etl import extract, load
    from etl import transform as T
    file = cari_file()
    awal, batas = periksa(file)
    os.environ["DEMO_TRIP_FILE"] = str(file)
    mulai, t0 = datetime.now(timezone.utc), time.time()
    conn = load.connect()
    try:
        dim = load.baca_dim(conn)
        periksa_stasiun(file, dim["station_id"])
        hapus_dummy(conn, "etl")
        with conn.cursor() as cur:
            cur.execute("select dash.refresh_all()")
        sebelum = total_trip(conn)
        raw = extract.extract_etl_source1(BULAN)                                  # E
        lapor([f"[ETL] EXTRACT   : {len(raw):,} baris, {raw.shape[1]} kolom dari {file.name}"])
        bersih, r = T.bersihkan_trips(raw, BULAN)                                 # T (pandas, di luar database)
        bersih, dim_baru = T.petakan_stasiun_trip(bersih, dim)
        fakta = T.agregasi_trips(bersih, BULAN)
        fakta = fakta[(fakta["waktu"] >= awal) & (fakta["waktu"] < batas)]
        cuaca = load.baca_cuaca(conn, awal.to_pydatetime(), batas.to_pydatetime())
        cuaca["hour_ts"] = pd.to_datetime(cuaca["hour_ts"])
        fakta = T.tambah_fitur(T.tambah_kalender(T.gabung_cuaca(fakta, cuaca)))
        lapor([f"[ETL] TRANSFORM : {len(bersih):,} baris bersih (duplikat {r['duplikat_ride_id']}, durasi tidak wajar "
               f"{r['durasi_tidak_wajar']} dibuang) -> {len(fakta):,} baris fakta, dikerjakan pandas"])
        load.load_dim_historical(conn, dim_baru)                                  # L
        n = load.load_fact_trips(conn, fakta)
        load.catat_batch(conn, f"DEMO-{file.name}", "DEMO", r, n)
        load.catat_log(conn, "demo_trips", mulai, "sukses", len(raw), len(fakta), n, "data dummy peragaan")
        lapor([f"[ETL] LOAD      : {n:,} baris ke public.fact_station_30min"])
        _selesai(conn, "ETL", sebelum, t0)
    finally:
        conn.close()


def elt():
    from elt import extract, load, transform
    from elt.run_elt import _catat
    file = cari_file()
    awal, batas = periksa(file)
    os.environ["DEMO_TRIP_FILE"] = str(file)
    mulai, t0 = datetime.now(timezone.utc), time.time()
    conn = load.connect()
    try:
        periksa_stasiun(file, load.query_df(conn, "select station_id from elt.dim_station")["station_id"])
        hapus_dummy(conn, "elt")
        with conn.cursor() as cur:
            cur.execute("select dash.refresh_all()")
        sebelum = total_trip(conn)
        trips, sumber = extract.extract_trips_raw(BULAN)                          # E
        lapor([f"[ELT] EXTRACT   : {len(trips):,} baris, {trips.shape[1]} kolom dari {file.name}"])
        batch, n, _ = load.load_trips_raw(conn, trips, BULAN, sumber)             # L (mentah, semua kolom teks)
        lapor([f"[ELT] LOAD      : {n:,} baris mentah ke raw_elt.trips, termasuk baris yang rusak"])
        r = transform.transform_trips(conn, BULAN, batch, print, batas=batas.to_pydatetime(),   # T (SQL di database)
                                      awal=awal.to_pydatetime())
        lapor([f"[ELT] TRANSFORM : {r['bersih']:,} baris bersih (duplikat {r['waktu_valid'] - r['tanpa_duplikat']}, durasi tidak wajar "
               f"{r['tanpa_duplikat'] - r['durasi_wajar']} dibuang) -> {r['fact_trips']:,} baris fakta, dikerjakan SQL di PostgreSQL"])
        _catat(conn, "demo_trips", mulai, "sukses", len(trips), n, r["fact_trips"], "data dummy peragaan")
        _selesai(conn, "ELT", sebelum, t0)
    finally:
        conn.close()                                                              # tanpa commit = semua dibatalkan


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--dry-run", action="store_true")
    g.add_argument("--etl", action="store_true")
    g.add_argument("--elt", action="store_true")
    a = ap.parse_args()
    dry_run() if a.dry_run else etl() if a.etl else elt()
