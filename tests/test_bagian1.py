"""Uji unit Bagian I tugas besar: missing value, outlier IQR, normalisasi, encoding, fitur, log extract."""
import numpy as np
import pandas as pd

from etl import extract, transform as T


def trips_contoh():
    n = 40
    mulai = pd.Timestamp("2026-10-05 08:00") + pd.to_timedelta(np.arange(n) * 7, unit="m")
    durasi = np.r_[np.full(n - 2, 10.0), 300.0, 600.0]       # dua perjalanan sangat panjang (outlier)
    t = pd.DataFrame({
        "ride_id": [f"r{i}" for i in range(n)],
        "rideable_type": ["electric_bike", "classic_bike"] * (n // 2),
        "started_at": mulai, "ended_at": mulai + pd.to_timedelta(durasi, unit="m"),
        "start_station_name": ["Grove St"] * n, "start_station_id": ["JC001"] * n,
        "end_station_name": ["Exchange Pl"] * n, "end_station_id": ["JC002"] * n,
        "start_lat": [40.71] * n, "start_lng": [-74.04] * n, "end_lat": [40.72] * n, "end_lng": [-74.03] * n,
        "member_casual": ["member", "casual"] * (n // 2)})
    return t


def test_batas_iqr_dan_outlier():
    q1, q3, bawah, atas = T.batas_iqr([10] * 38 + [300, 600])
    assert (q1, q3) == (10.0, 10.0) and atas == 10.0           # IQR 0: semua nilai di atas 10 dianggap outlier
    q1, q3, bawah, atas = T.batas_iqr(range(1, 101))
    assert round(atas, 2) == round(q3 + 1.5 * (q3 - q1), 2)


def test_minmax_dipotong_0_1():
    s = T.minmax(pd.Series([-50, -5, 20, 45, 99]), "suhu_c")
    assert s.min() == 0 and s.max() == 1 and abs(s.iloc[2] - 0.5) < 1e-9


def test_kategori_waktu_encoding_ordinal():
    nama, kode = T.kategori_waktu([0, 5, 6, 11, 12, 15, 16, 19, 20, 23])
    assert list(nama) == ["dini_hari"] * 2 + ["pagi"] * 2 + ["siang"] * 2 + ["sore"] * 2 + ["malam"] * 2
    assert list(kode) == [0, 0, 1, 1, 2, 2, 3, 3, 4, 4]


def test_tambah_fitur():
    d = pd.DataFrame({"station_id": ["JC001", "JC001"], "jam": [8, 21], "hari": [1, 5], "suhu_c": [20.0, 50.0],
                      "angin_kmh": [0.0, 30.0], "hujan_mm": [0.0, 30.0], "trips_keluar": [4, 0], "trips_masuk": [1, 2],
                      "sepeda_tersedia": [5, 0]})
    f = T.tambah_fitur(d, kapasitas=pd.Series({"JC001": 10}))
    assert list(f["jam_sibuk"]) == [True, False]                 # jam 8 hari kerja sibuk; sabtu malam tidak
    assert list(f["trips_total"]) == [5, 2]
    assert list(f["suhu_norm"]) == [0.5, 1.0]                    # 50 C dipotong ke 1
    assert list(f["rasio_isi"]) == [0.5, 0.0]
    assert f["kategori_waktu_kode"].tolist() == [1, 4]


def test_tangani_missing_trips():
    t = trips_contoh()
    t.loc[0, "member_casual"] = None
    t.loc[1, "start_station_name"] = None
    t.loc[2, "start_lat"] = np.nan
    hasil, terisi = T.tangani_missing_trips(t)
    assert hasil.loc[0, "member_casual"] == "tidak_diketahui"
    assert hasil.loc[1, "start_station_name"] == "Grove St"
    assert hasil.loc[2, "start_lat"] == 40.71
    assert terisi["member_casual"] == 1 and terisi["start_station_name"] == 1 and terisi["start_lat"] == 1


def test_bersihkan_trips_iqr_dan_fitur_agregasi():
    t = trips_contoh()
    bersih, ring = T.bersihkan_trips(t, "202610")
    assert ring["outlier_iqr"] == 2 and ring["iqr_pagar_atas_menit"] == 10.0
    assert bersih["durasi_menit_wins"].max() == 10.0             # winsorizing: dipotong ke pagar atas
    dim = pd.DataFrame({"station_id": ["JC001", "JC002"], "station_name": ["Grove St", "Exchange Pl"]})
    bersih, _ = T.petakan_stasiun_trip(bersih, dim)
    fakta = T.agregasi_trips(bersih, "202610")
    for c in ("durasi_rata2_menit", "trips_member", "trips_ebike", "trips_outlier"):
        assert c in fakta.columns
    assert fakta["trips_outlier"].sum() == 2 and fakta["trips_member"].sum() == 20
    assert fakta["trips_ebike"].sum() == 20


def test_cuaca_interpolasi_missing():
    raw = pd.DataFrame({"hour_ts": pd.date_range("2026-10-01", periods=5, freq="h"),
                        "temperature_2m": [10, np.nan, 14, 16, 18], "precipitation": [0] * 5,
                        "wind_speed_10m": [5] * 5, "sumber_api": ["archive"] * 5})
    w = T.transform_weather(raw)
    assert w["suhu_c"].tolist()[1] == 12.0


def test_log_extract_ditulis(tmp_path, monkeypatch):
    monkeypatch.setattr(extract, "RAW_DIR", tmp_path)
    extract.ambil_log_extract()
    extract._catat_extract("Sumber uji", tmp_path / "x.csv", 10, 3, 123, pd.Timestamp.now(tz="UTC").to_pydatetime())
    log = extract.ambil_log_extract()
    assert log[0]["baris"] == 10 and log[0]["kolom"] == 3 and log[0]["ukuran_bytes"] == 123
    assert (tmp_path / "extract_log.csv").read_text().startswith("sumber,file_raw,baris,kolom")
