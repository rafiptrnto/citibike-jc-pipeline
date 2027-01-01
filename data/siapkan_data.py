"""Mengunduh data mentah ke data/raw/ dan menyimpan hasil transform ETL ke data/processed/, tanpa database.

    python data/siapkan_data.py 202610 202611

Memakai fungsi yang sama dengan pipeline ETL (etl/extract.py dan etl/transform.py), jadi hasilnya sama
dengan baris perjalanan pada fact_station_30min. Kolom status sepeda tidak ada karena berasal dari streaming.
"""
import os
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))

from etl import extract  # noqa: E402
from etl import transform as T  # noqa: E402

KELUAR = ROOT / "data" / "processed"


def siapkan(bulan, dim):
    raw = extract.extract_etl_source1(bulan)
    if raw is None:
        print(f"{bulan}: berkas belum terbit, dilewati")
        return
    awal = pd.Timestamp(f"{bulan[:4]}-{bulan[4:]}-01")
    akhir = awal + pd.offsets.MonthEnd(0)
    cuaca = T.transform_weather(extract.extract_etl_source3(awal.date(), akhir.date()))
    bersih, ringkasan = T.bersihkan_trips(raw, bulan)
    bersih, _ = T.petakan_stasiun_trip(bersih, dim)
    fakta = T.tambah_fitur(T.tambah_kalender(T.gabung_cuaca(T.agregasi_trips(bersih, bulan), cuaca)))
    fakta.to_csv(KELUAR / f"fakta_{bulan}.csv.gz", index=False)
    print(f"{bulan}: {ringkasan['baris_mentah']:,} mentah -> {ringkasan['baris_bersih']:,} bersih -> {len(fakta):,} baris fakta")


def main(daftar_bulan):
    if not daftar_bulan:
        print(__doc__)
        return 2
    KELUAR.mkdir(parents=True, exist_ok=True)
    info, _, _ = extract.extract_etl_source2()
    dim = T.transform_station_info(info)
    dim.to_csv(KELUAR / "dim_station.csv", index=False)
    for bulan in daftar_bulan:
        siapkan(bulan, dim)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
