"""Demo presentasi: memasukkan file trip dummy lewat jalur ETL dan ELT yang SAMA dengan pipeline asli.

  python -m demo.jalankan_demo --dry-run     # hanya Extract+Transform di memori, tanpa database
  python -m demo.jalankan_demo --etl         # muat ke warehouse ETL  (butuh DATABASE_URL)
  python -m demo.jalankan_demo --elt         # muat ke warehouse ELT  (butuh DATABASE_URL)
Setelah memuat, dashboard otomatis refresh (dash.refresh_all). Bersihkan dengan demo.bersihkan_demo.
Fakta hanya dibuat untuk 1-14 Des 2026 (BATAS) agar tidak membebani database atau mencemari bulan berjalan.
"""
import argparse
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

BULAN = "202612"
BATAS = pd.Timestamp("2026-12-15")            # grid fakta demo: 1-14 Desember saja
FILE = Path(__file__).parent / "data" / "JC-202612-DEMO-tripdata.csv"
os.environ.setdefault("DEMO_TRIP_FILE", str(FILE))


def _dim_dari_file():
    from demo.buat_data_dummy import STASIUN
    return pd.DataFrame([{"station_id": i, "live_station_id": i, "station_name": n, "wilayah":
                          "Hoboken" if i.startswith("HB") else "Jersey City", "capacity": 20, "lat": la,
                          "lng": lo, "in_live_feed": True, "metode_pemetaan": "id", "wilayah_kode": 0}
                         for i, n, la, lo in STASIUN])


def dry_run():
    from etl import extract
    from etl import transform as T
    t0 = time.time()
    raw = extract.extract_etl_source1(BULAN)
    print(f"[dry-run] Extract : {len(raw)} baris, {raw.shape[1]} kolom")
    bersih, ringkas = T.bersihkan_trips(raw, BULAN)
    print(f"[dry-run] Transform: bersih {len(bersih)} baris; ringkasan {ringkas}")
    bersih, _ = T.petakan_stasiun_trip(bersih, _dim_dari_file())
    fakta = T.agregasi_trips(bersih, BULAN)
    fakta = fakta[fakta["waktu"] < BATAS]
    print(f"[dry-run] Fakta   : {len(fakta)} baris grid, total trip keluar {int(fakta['trips_keluar'].sum())}"
          f", masuk {int(fakta['trips_masuk'].sum())}")
    print(f"[dry-run] selesai {time.time() - t0:.1f} detik. Tidak ada yang ditulis ke database.")


def etl():
    from etl import config, extract, load, run_etl
    from etl import transform as T
    mulai = datetime.now(timezone.utc)
    conn = load.connect()
    try:
        dim = run_etl._pastikan_dim(conn)
        raw = extract.extract_etl_source1(BULAN)                                  # E
        bersih, ringkas = T.bersihkan_trips(raw, BULAN)                           # T
        bersih, dim_baru = T.petakan_stasiun_trip(bersih, dim)
        fakta = T.agregasi_trips(bersih, BULAN)
        fakta = fakta[fakta["waktu"] < BATAS]
        awal = pd.Timestamp("2026-12-01")
        cuaca = load.baca_cuaca(conn, awal.to_pydatetime(), BATAS.to_pydatetime())
        cuaca["hour_ts"] = pd.to_datetime(cuaca["hour_ts"])
        fakta = T.tambah_fitur(T.tambah_kalender(T.gabung_cuaca(fakta, cuaca)))
        load.load_dim_historical(conn, dim_baru)                                  # L
        n = load.load_fact_trips(conn, fakta)
        load.catat_batch(conn, "DEMO-JC-202612-tripdata.csv", "DEMO", ringkas, n)
        load.catat_log(conn, "demo_trips", mulai, "sukses", len(raw), len(fakta), n, "data dummy demo presentasi")
        conn.commit()
        with conn.cursor() as cur:
            cur.execute("select dash.refresh_all()")
        conn.commit()
        print(f"[ETL] extract {len(raw)} -> fakta {len(fakta)} -> load {n}; dashboard di-refresh")
    finally:
        conn.close()


def elt():
    from elt import extract, load, transform
    from elt.run_elt import _catat
    mulai = datetime.now(timezone.utc)
    conn = load.connect()
    try:
        trips, sumber = extract.extract_trips_raw(BULAN)                         # E
        batch, n, dilewati = load.load_trips_raw(conn, trips, BULAN, sumber)     # L (raw)
        if dilewati:
            raise SystemExit("Batch trip 202612 sudah ada di raw_elt; jalankan demo.bersihkan_demo dulu.")
        conn.commit()
        r = transform.transform_trips(conn, BULAN, batch, print, batas=BATAS.to_pydatetime())   # T (SQL)
        _catat(conn, "demo_trips", mulai, "sukses", len(trips), n, r["fact_trips"], "data dummy demo presentasi")
        conn.commit()
        with conn.cursor() as cur:
            cur.execute("select dash.refresh_all()")
        conn.commit()
        print(f"[ELT] raw {n} -> bersih {r['bersih']} -> fakta {r['fact_trips']}; dashboard di-refresh")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--dry-run", action="store_true")
    g.add_argument("--etl", action="store_true")
    g.add_argument("--elt", action="store_true")
    a = ap.parse_args()
    dry_run() if a.dry_run else etl() if a.etl else elt()
