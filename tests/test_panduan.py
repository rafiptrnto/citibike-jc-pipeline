"""Uji unit bagian tambahan panduan: validasi sebelum/sesudah, mart ELT, ML, dan pembanding. Tanpa database."""
import re
from pathlib import Path

import pandas as pd
import pytest

from etl import transform as T
from etl import validate

SQL = Path(__file__).resolve().parent.parent / "sql"


def _mentah():
    n = 40
    mulai = pd.date_range("2026-10-05 08:00", periods=n, freq="7min")
    d = pd.DataFrame({"ride_id": [f"r{i}" for i in range(n)], "rideable_type": "classic_bike", "started_at": mulai.astype(str),
                      "ended_at": (mulai + pd.Timedelta("8min")).astype(str), "start_station_name": "A", "start_station_id": "JC001",
                      "end_station_name": "B", "end_station_id": "JC002", "start_lat": 40.7, "start_lng": -74.0, "end_lat": 40.7,
                      "end_lng": -74.0, "member_casual": "member"})
    d.loc[1, "ride_id"] = "r0"
    d.loc[2, "ended_at"] = d.loc[2, "started_at"]
    d.loc[3, "end_station_name"] = None
    return d


def test_validasi_gagal_sebelum_dan_lolos_sesudah():
    raw = _mentah()
    bersih, _ = T.bersihkan_trips(raw, "202610")
    a = {h[1]: h for h in validate.validasi_trips(raw, "202610", {"JC001"})}
    b = {h[1]: h for h in validate.validasi_trips(bersih, "202610", {"JC001"})}
    for aturan in ("ride_id_unik", "durasi_wajar", "nama_stasiun_terisi_bila_id_ada", "waktu_bertipe_datetime"):
        assert a[aturan][3] == "FAIL" and b[aturan][3] == "PASS", aturan
    assert {h[0] for h in a.values()} == {"uniqueness", "null", "range", "datatype", "referential integrity", "distribusi"}


def test_validasi_mendeteksi_orphan():
    h = {x[1]: x for x in validate.validasi_trips(_mentah(), "202610", {"JC999"})}
    assert h["stasiun_awal_ada_di_dimensi"][2] == 40


def test_sql_mart_tidak_mengubah_raw():
    for f in (SQL / "elt").glob("0[1-6]*.sql"):
        assert not re.search(r"(update|delete from|truncate|insert into)\s+raw_elt", f.read_text(encoding="utf-8").lower()), f.name


def test_bulan_belum_lengkap_dibuang_dan_prediksi_tidak_negatif():
    pytest.importorskip("sklearn")
    from tambahan.ml import latih_model as M
    d = M.data_sintetis(n_hari=75)                      # 1 Okt s.d. 14 Des: Desember belum lengkap
    x = M.bulan_lengkap(d)
    assert str(max(x["tanggal"])) == "2026-11-30"
    cuaca = pd.DataFrame({"hour_ts": pd.date_range("2026-12-01", periods=24, freq="h"), "suhu_c": 5.0, "hujan_mm": 0.0, "angin_kmh": 9.0})
    p = M.prediksi_24_jam(x, cuaca)
    assert len(p) == 12 * 48 and (p["prediksi"] >= 0).all() and not p.duplicated(["station_id", "waktu"]).any()


def test_pemenang():
    from tambahan.banding.kumpulkan import pemenang
    assert pemenang(15.0, 7.0) == "ELT" and pemenang(0.6, 7.0) == "ETL" and pemenang(0.505, 0.502) == "Seri"
    assert pemenang(99.0, 90.0, kecil_lebih_baik=False) == "ETL" and pemenang(None, 1.0) == "Belum ada data"


def test_cpu_dari_stat_nama_proses_berspasi():
    from tambahan.eksperimen.bandingkan import _cpu_dari_stat
    #        pid (nama)                 S ppid pgrp sess tty tpgid flags minflt cminflt majflt cmajflt utime stime cutime cstime
    teks = "42 (postgres: a b) c) S 7 1 1 0 -1 0 0 0 0 0 150 50 300 100 20 0"
    assert _cpu_dari_stat(teks, False) == 2.0 and _cpu_dari_stat(teks, True) == 6.0


def test_kelengkapan_dan_validasi_pembanding():
    from tambahan.banding import kumpulkan as B
    k = B.Kumpulan()
    def q(n):
        return lambda s: pd.DataFrame({"tanggal": pd.to_datetime(["2026-10-23", "2026-10-25"]).date, "n": n})   # 24 Okt hilang = 0%
    B.dari_kelengkapan(k, q([48, 24]), q([48, 48]))
    harian = [b["nilai"] for b in k.baris if b["bagian"] == "kelengkapan" and b["pipeline"] == "ETL"]
    assert harian == [100.0, 0.0, 50.0]
    putusan = next(b for b in k.baris if b["bagian"] == "keputusan")
    assert putusan["nilai_etl"] == 50.0 and round(putusan["nilai_elt"], 1) == 66.7 and putusan["pemenang"] == "ELT"
    assert B.status(0, 0) == "PASS" and B.status(3, 0) == "FAIL (ETL)" and B.status(1, 2) == "FAIL (ETL dan ELT)"
    assert B.status(float("nan"), 0) == "Belum ada data"
