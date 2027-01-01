"""Extract dan Load ELT: memuat data mentah ke schema raw_elt TANPA transformasi.

    python -m elt.extract_load 202610 202611

Isinya hanya memanggil elt/extract.py dan elt/load.py, dua modul yang juga dipakai elt/run_elt.py.
Transformasi dijalankan terpisah oleh SQL (elt/transform.py dan sql/elt/). Bulan yang sudah termuat lengkap dilewati.
Memerlukan DATABASE_URL yang mengarah ke database ELT.
"""
import sys

import pandas as pd

from etl import config
from . import extract, load


def _cocok(nama, diambil, tersimpan):
    if diambil != tersimpan:
        raise RuntimeError(f"Jumlah raw {nama} tidak cocok: ekstraksi {diambil} vs tersimpan {tersimpan}")
    print(f"{nama}: {tersimpan:,} baris mentah tersimpan", flush=True)


def muat_bulan(conn, bulan):
    trips, sumber = extract.extract_trips_raw(bulan)
    if trips is None:
        print(f"{bulan}: berkas belum terbit, dilewati")
        return
    awal = pd.Timestamp(f"{bulan[:4]}-{bulan[4:]}-01")
    cuaca = extract.extract_weather_raw(awal.date(), (awal + pd.offsets.MonthEnd(0)).date())
    _, n, sudah_ada = load.load_trips_raw(conn, trips, bulan, sumber)
    _cocok(f"trips {bulan}" + (" (sudah ada, dilewati)" if sudah_ada else ""), len(trips), n)
    _, n = load.load_weather_raw(conn, cuaca, config.ARCHIVE_URL)
    _cocok(f"cuaca {bulan}", len(cuaca), n)
    conn.commit()


def main(daftar_bulan):
    if not daftar_bulan:
        print(__doc__)
        return 2
    conn = load.connect()
    try:
        info, status, snapshot, feeds = extract.extract_gbfs_raw(("JC", "HB"))
        (_, n_info), (_, n_status) = load.load_gbfs_raw(conn, info, status, snapshot, feeds)
        _cocok("gbfs_station_information", len(info), n_info)
        _cocok("gbfs_station_status", len(status), n_status)
        conn.commit()
        for bulan in daftar_bulan:
            muat_bulan(conn, bulan)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
