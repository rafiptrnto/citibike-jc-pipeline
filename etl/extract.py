"""EXTRACT: mengambil data dari tiga sumber tanpa mengubah isinya.

- GBFS (streaming): station_information + station_status, kondisi saat ini.
- Trip data S3 (batch bulanan): file ZIP berisi CSV perjalanan.
- Open-Meteo (batch harian): cuaca per jam.
"""
import gzip
import io
import hashlib
import json
import re
import os
import shutil
import time
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

from . import config

# ---------------------------------------------------------------- data lake (direktori data mentah)
# Setiap hasil extract disimpan apa adanya di sini sebelum diolah, dan dicatat di log extract.
RAW_DIR = Path(os.environ.get("RAW_DIR", "data/raw/etl"))
MASUK_DIR = Path(__file__).resolve().parent.parent / "data" / "masuk"
KOLOM_TRIP = {"ride_id", "rideable_type", "started_at", "ended_at", "start_station_name", "start_station_id",
              "end_station_name", "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng", "member_casual"}
LOG_EXTRACT = []          # dikosongkan setelah ditulis ke database (run_etl.catat_extract)


def _catat_extract(sumber, file_raw, baris, kolom, ukuran, mulai):
    """Catat satu pengambilan data: nama sumber, baris, kolom, ukuran, waktu eksekusi."""
    selesai = datetime.now(timezone.utc)
    entri = {"sumber": sumber, "file_raw": str(file_raw) if file_raw else None, "baris": int(baris),
             "kolom": int(kolom), "ukuran_bytes": int(ukuran), "mulai": mulai, "selesai": selesai,
             "durasi_detik": round((selesai - mulai).total_seconds(), 2)}
    LOG_EXTRACT.append(entri)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    jalur = RAW_DIR / "extract_log.csv"
    baru = not jalur.exists()
    with open(jalur, "a", encoding="utf-8") as f:
        if baru:
            f.write("sumber,file_raw,baris,kolom,ukuran_bytes,mulai,selesai,durasi_detik\n")
        f.write(",".join(str(entri[k]) for k in ("sumber", "file_raw", "baris", "kolom", "ukuran_bytes",
                                                   "mulai", "selesai", "durasi_detik")) + "\n")
    return entri


def ambil_log_extract():
    """Ambil dan kosongkan log extract yang menunggu ditulis ke database."""
    hasil = list(LOG_EXTRACT)
    LOG_EXTRACT.clear()
    return hasil


def _simpan_json_gz(subdir, nama, objek):
    jalur = RAW_DIR / subdir / nama
    jalur.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(jalur, "wt", encoding="utf-8") as f:
        json.dump(objek, f)
    return jalur


def get_json(url, params=None, timeout=90, percobaan=6):
    """GET JSON dengan percobaan ulang (jeda 5, 15, 45, 60, 60 detik; HTTP 429 mengikuti Retry-After) untuk galat sementara."""
    for i in range(percobaan):
        try:
            r = requests.get(url, params=params, headers=config.HTTP_HEADERS, timeout=timeout)
            if r.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {r.status_code}", response=r)
            r.raise_for_status()
            return r.json()
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            sementara = not isinstance(e, requests.HTTPError) or (
                e.response is not None and e.response.status_code in (429, 500, 502, 503, 504))
            if not sementara or i == percobaan - 1:
                raise
            jeda = min(5 * 3 ** i, 60)
            if isinstance(e, requests.HTTPError) and e.response is not None:
                ra = e.response.headers.get("Retry-After", "")
                if ra.isdigit():
                    jeda = min(max(jeda, int(ra)), 120)
            time.sleep(jeda)


# ---------------------------------------------------------------- GBFS (streaming)
def _gbfs_json():
    discovery = get_json(config.GBFS_DISCOVERY)
    feeds = {f["name"]: f["url"] for f in discovery["data"]["en"]["feeds"]}
    return get_json(feeds["station_information"]), get_json(feeds["station_status"])


def extract_gbfs(simpan_raw=False):
    """Satu snapshot seluruh sistem. Mengembalikan (info, status, waktu_snapshot_utc).
    simpan_raw=True menyimpan respons JSON asli ke direktori data lake dan mencatat log extract."""
    mulai = datetime.now(timezone.utc)
    info_js, status_js = _gbfs_json()

    if simpan_raw:
        epoch = int(status_js["last_updated"])
        jam = datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y%m%d_%H")
        ada_jam_ini = any((RAW_DIR / "gbfs").glob(f"station_status_{jam}*.json.gz"))
        # penyimpanan dibatasi satu snapshot per jam (snapshot 10 menit terlalu besar untuk artifact gratis)
        if not ada_jam_ini:
            f1 = _simpan_json_gz("gbfs", f"station_information_{jam}.json.gz", info_js)
            f2 = _simpan_json_gz("gbfs", f"station_status_{jam}_{epoch}.json.gz", status_js)
            for sumber, js, f in (("GBFS station_information", info_js, f1), ("GBFS station_status", status_js, f2)):
                df0 = pd.DataFrame(js["data"]["stations"])
                _catat_extract(sumber, f, len(df0), df0.shape[1], f.stat().st_size, mulai)

    info = pd.DataFrame(info_js["data"]["stations"])
    status = pd.DataFrame(status_js["data"]["stations"])
    snapshot_utc = pd.Timestamp(status_js["last_updated"], unit="s", tz="UTC")
    status["snapshot_time"] = int(status_js["last_updated"])
    return info, status, snapshot_utc


# ---------------------------------------------------------------- Trip data (batch)
def nama_file_trip(bulan):
    return f"JC-{bulan}-citibike-tripdata.csv"


def daftar_bulan(dari, sampai):
    """['202607', '202608', ...] dari bulan `dari` sampai `sampai` (inklusif)."""
    p = pd.Period(f"{dari[:4]}-{dari[4:]}", freq="M")
    q = pd.Period(f"{sampai[:4]}-{sampai[4:]}", freq="M")
    out = []
    while p <= q:
        out.append(p.strftime("%Y%m"))
        p += 1
    return out


def extract_trip_month(bulan):
    """Unduh trip data satu bulan. None jika file belum dipublikasikan di S3."""
    csv_name = nama_file_trip(bulan)
    # Nama zip di bucket tidak selalu konsisten (.csv.zip atau .zip)
    for zip_name in (f"{csv_name}.zip", f"JC-{bulan}-citibike-tripdata.zip"):
        r = requests.get(f"{config.S3_BASE}/{zip_name}", headers=config.HTTP_HEADERS, timeout=300)
        if r.status_code == 200:
            break
    else:
        return None
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        members = [m for m in z.namelist() if m.endswith(".csv") and not m.startswith("__MACOSX")]
        frames = [pd.read_csv(z.open(m), dtype={"start_station_id": "string", "end_station_id": "string"})
                  for m in members]
    return pd.concat(frames, ignore_index=True)


# ---------------------------------------------------------------- Cuaca (batch)
def _to_df(js, sumber):
    w = pd.DataFrame(js["hourly"]).rename(columns={"time": "hour_ts"})
    w["hour_ts"] = pd.to_datetime(w["hour_ts"])
    w["sumber_api"] = sumber
    return w


def extract_weather(start, end, today=None, simpan_raw=False):
    """Cuaca per jam [start, end] (tanggal lokal). Arsip untuk tanggal lama,
    forecast (dengan past_days) untuk beberapa hari terakhir. simpan_raw=True menyimpan respons JSON asli."""
    def simpan(js, jenis):
        if simpan_raw:
            _simpan_json_gz("weather", f"open_meteo_{jenis}_{start}_{end}.json.gz", js)
        return _to_df(js, jenis)

    today = today or date.today()
    archive_end = min(end, today - timedelta(days=config.ARCHIVE_LAG_DAYS))
    parts = []
    if start <= archive_end:
        parts.append(simpan(get_json(config.ARCHIVE_URL, params={
            "latitude": config.LAT, "longitude": config.LON,
            "start_date": str(start), "end_date": str(archive_end),
            "hourly": config.WEATHER_VARS, "timezone": config.TZ}), "archive"))
    if end > archive_end:
        past_days = min(92, max(1, (today - max(start, archive_end)).days + 1))
        parts.append(simpan(get_json(config.FORECAST_URL, params={
            "latitude": config.LAT, "longitude": config.LON,
            "past_days": past_days, "forecast_days": 2,
            "hourly": config.WEATHER_VARS, "timezone": config.TZ}), "forecast"))
    return pd.concat(parts, ignore_index=True)


# ================================================================ folder masuk: file trip yang ditaruh manual
def berkas_masuk():
    """File trip bulanan di data/masuk/ sebagai {bulan: (jalur, tanda)}. Nama file sama dengan di S3,
    yaitu JC-YYYYMM-citibike-tripdata.csv. Tanda memuat sidik isi, sehingga file yang diganti isinya dikenali."""
    hasil = {}
    for f in sorted(MASUK_DIR.glob("*.csv")):
        cocok = re.fullmatch(r"JC-(20\d{2}(?:0[1-9]|1[0-2]))-citibike-tripdata\.csv", f.name)
        if not cocok:
            raise ValueError(f"Nama file {f.name} tidak sesuai; gunakan JC-YYYYMM-citibike-tripdata.csv")
        kolom = set(pd.read_csv(f, nrows=0).columns)
        if not KOLOM_TRIP <= kolom:
            raise ValueError(f"Kolom {f.name} tidak lengkap (kurang {sorted(KOLOM_TRIP - kolom)}); pemisah harus koma")
        hasil[cocok.group(1)] = (f, f"masuk/{f.name}#{hashlib.md5(f.read_bytes()).hexdigest()[:8]}")
    return hasil


# ================================================================ fungsi extract bertanda sumber (Bagian I tugas besar)
def extract_etl_source1(bulan, lokal=None):
    """Sumber 1: trip data bulanan Citi Bike (file ZIP berisi CSV, S3).
    File ZIP asli disimpan ke direktori data lake sebelum dibaca. Tanpa cleaning. None jika belum terbit.
    lokal: jalur CSV yang dibaca sebagai pengganti S3 (folder data/masuk/ atau berkas sampel eksperimen)."""
    mulai = datetime.now(timezone.utc)
    if lokal:                                                     # salinan asli tetap masuk ke data lake
        (RAW_DIR / "trips").mkdir(parents=True, exist_ok=True)
        shutil.copy(lokal, RAW_DIR / "trips")
    lokal = lokal or os.environ.get("TRIP_FILE_LOKAL")
    if lokal:
        df = pd.read_csv(lokal, dtype={"start_station_id": "string", "end_station_id": "string"})
        _catat_extract(f"Trip data lokal {bulan}", lokal, len(df), df.shape[1], os.path.getsize(lokal), mulai)
        return df
    csv_name = nama_file_trip(bulan)
    for zip_name in (f"{csv_name}.zip", f"JC-{bulan}-citibike-tripdata.zip"):
        r = requests.get(f"{config.S3_BASE}/{zip_name}", headers=config.HTTP_HEADERS, timeout=300)
        if r.status_code == 200:
            break
    else:
        return None
    jalur = RAW_DIR / "trips" / zip_name
    jalur.parent.mkdir(parents=True, exist_ok=True)
    jalur.write_bytes(r.content)
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        members = [m for m in z.namelist() if m.endswith(".csv") and not m.startswith("__MACOSX")]
        frames = [pd.read_csv(z.open(m), dtype={"start_station_id": "string", "end_station_id": "string"})
                  for m in members]
    df = pd.concat(frames, ignore_index=True)
    _catat_extract(f"Trip data S3 {bulan}", jalur, len(df), df.shape[1], len(r.content), mulai)
    return df


def extract_etl_source2(simpan_raw=True):
    """Sumber 2: GBFS Citi Bike (API JSON, kondisi stasiun saat ini).
    Mengembalikan (info, status, waktu_snapshot_utc). Respons JSON asli disimpan ke data lake."""
    return extract_gbfs(simpan_raw=simpan_raw)


def extract_etl_source3(start, end, today=None):
    """Sumber 3 (pelengkap): cuaca per jam Open-Meteo (API JSON). Respons JSON asli disimpan, ditambah tabel CSV-nya."""
    mulai = datetime.now(timezone.utc)
    df = extract_weather(start, end, today=today, simpan_raw=True)
    jalur = RAW_DIR / "weather" / f"cuaca_{start}_{end}.csv"
    jalur.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(jalur, index=False)
    _catat_extract(f"Open-Meteo cuaca {start}..{end}", jalur, len(df), df.shape[1], jalur.stat().st_size, mulai)
    return df
