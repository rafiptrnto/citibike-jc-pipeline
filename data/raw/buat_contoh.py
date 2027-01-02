"""Membuat potongan data mentah di data/raw/contoh/ dari berkas asli yang sudah diunduh (python data/siapkan_data.py 202610 202611).

Isi baris tidak diubah. Hanya potongan yang di-commit karena NYCBS Data Use Policy melarang penyebaran datanya sebagai
dataset utuh, tetapi mengizinkan penyertaannya dalam laporan nonkomersial.
"""
import gzip
import json
import sys
import zipfile
from pathlib import Path

SINI = Path(__file__).resolve().parent
MENTAH, KELUAR = SINI / "etl", SINI / "contoh"


def potong_trip(n=200):
    berkas = sorted((MENTAH / "trips").glob("JC-202611*.zip"))[-1]
    with zipfile.ZipFile(berkas) as z:
        nama = next(m for m in z.namelist() if m.endswith(".csv") and not m.startswith("__MACOSX"))
        with z.open(nama) as f:
            (KELUAR / "trip_202611_200_baris.csv").write_bytes(b"".join(f.readline() for _ in range(n + 1)))


def potong_gbfs(n=5):
    """Lima stasiun pertama berkode JC dari kedua feed; objek JSON utuh."""
    info = json.load(gzip.open(sorted((MENTAH / "gbfs").rglob("station_information*.gz"))[-1]))
    status = json.load(gzip.open(sorted((MENTAH / "gbfs").rglob("station_status*.gz"))[-1]))
    info["data"]["stations"] = [s for s in info["data"]["stations"] if str(s.get("short_name", "")).startswith("JC")][:n]
    ids = {s["station_id"] for s in info["data"]["stations"]}
    status["data"]["stations"] = [s for s in status["data"]["stations"] if s["station_id"] in ids]
    for nama, js in (("gbfs_station_information", info), ("gbfs_station_status", status)):
        (KELUAR / f"{nama}_5_stasiun.json").write_text(json.dumps(js, ensure_ascii=False, indent=1), encoding="utf-8", newline="\n")


def potong_cuaca():
    """Respons Open-Meteo November 2026 secara utuh (CC BY 4.0)."""
    berkas = MENTAH / "weather" / "open_meteo_archive_2026-11-01_2026-11-30.json.gz"
    (KELUAR / "open_meteo_202611.json").write_bytes(gzip.open(berkas).read())


if __name__ == "__main__":
    KELUAR.mkdir(exist_ok=True)
    potong_trip()
    potong_gbfs()
    potong_cuaca()
    sys.stdout.write("".join(f"{p.name}: {p.stat().st_size / 1024:.1f} kB\n" for p in sorted(KELUAR.iterdir())))
