"""Machine learning: prediksi jumlah trip keluar per stasiun per slot 30 menit.

MODEL YANG SAMA dilatih terpisah dari warehouse ETL dan warehouse ELT, lalu metriknya dibandingkan.
Fitur  : jam, hari, akhir_pekan, suhu_c, hujan_mm, angin_kmh, stasiun (kode), wilayah, kapasitas.
Target : trips_keluar. Pembagian data berdasarkan waktu (latih: sebelum TANGGAL_UJI, uji: sesudahnya).
Baseline: rata-rata per (stasiun, jam). Metrik: MAE, RMSE, R2 pada data uji.
Hasil disimpan ke tabel ml_hasil di warehouse yang bersangkutan (dibaca dashboard) dan dicetak.

  DATABASE_URL=... python -m ml.latih_model --sumber etl|elt
  python -m ml.latih_model --sinkron   # uji lokal dengan data sintetis (tanpa database)
"""
import argparse
import json
import time
import tracemalloc
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

TANGGAL_UJI = "2026-11-16"
SEED = 42
FITUR = ["jam", "hari", "akhir_pekan", "suhu_c", "hujan_mm", "angin_kmh", "stasiun_kode", "wilayah_kode", "capacity"]
TABEL = {"etl": ("public.fact_station_30min", "public.dim_station", "public.ml_hasil"),
         "elt": ("elt.fact_station_30min", "elt.dim_station", "elt.ml_hasil")}


def ambil(conn, sumber):
    fakta, dim, _ = TABEL[sumber]
    q = f"""select f.station_id, f.waktu, f.tanggal, f.jam, f.hari, f.akhir_pekan::int as akhir_pekan,
                   f.suhu_c, f.hujan_mm, f.angin_kmh, f.trips_keluar, d.wilayah, d.capacity
            from {fakta} f join {dim} d using (station_id)
            where f.trips_keluar is not null and f.suhu_c is not null and f.waktu < '2026-12-01'"""
    return pd.read_sql(q, conn)


def siapkan(df):
    df = df.copy()
    df["stasiun_kode"] = df["station_id"].astype("category").cat.codes
    df["wilayah_kode"] = (df["wilayah"] == "Hoboken").astype(int)
    df["capacity"] = df["capacity"].fillna(df["capacity"].median())
    return df


def latih_dan_uji(df):
    df = siapkan(df)
    tr, te = df[df["tanggal"] < pd.Timestamp(TANGGAL_UJI).date()], df[df["tanggal"] >= pd.Timestamp(TANGGAL_UJI).date()]
    if len(tr) < 1000 or len(te) < 100:
        raise RuntimeError(f"Data tidak cukup (latih {len(tr)}, uji {len(te)})")
    tracemalloc.start()
    t0 = time.time()
    model = HistGradientBoostingRegressor(max_iter=200, learning_rate=0.1, random_state=SEED,
                                          categorical_features=[FITUR.index("stasiun_kode")])
    model.fit(tr[FITUR], tr["trips_keluar"])
    detik_latih = time.time() - t0
    _, puncak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    pred = np.clip(model.predict(te[FITUR]), 0, None)
    base = tr.groupby(["station_id", "jam"])["trips_keluar"].mean().rename("b").reset_index()
    pb = te.merge(base, on=["station_id", "jam"], how="left")["b"].fillna(tr["trips_keluar"].mean()).to_numpy()
    y = te["trips_keluar"].to_numpy()
    f = lambda p: {"mae": float(mean_absolute_error(y, p)), "rmse": float(mean_squared_error(y, p) ** 0.5),
                   "r2": float(r2_score(y, p))}
    return {"baris_latih": len(tr), "baris_uji": len(te), "model": f(pred), "baseline": f(pb),
            "detik_latih": round(detik_latih, 2), "puncak_memori_mb": round(puncak / 1e6, 1)}


def simpan(conn, sumber, hasil):
    tabel = TABEL[sumber][2]
    with conn.cursor() as cur:
        cur.execute(f"""create table if not exists {tabel} (id serial primary key, dijalankan timestamptz default now(),
                        sumber text, algoritma text, baris_latih int, baris_uji int, mae real, rmse real, r2 real,
                        mae_baseline real, rmse_baseline real, r2_baseline real, detik_latih real,
                        puncak_memori_mb real, rincian jsonb)""")
        cur.execute(f"""insert into {tabel} (sumber, algoritma, baris_latih, baris_uji, mae, rmse, r2, mae_baseline,
                        rmse_baseline, r2_baseline, detik_latih, puncak_memori_mb, rincian)
                        values (%s,'HistGradientBoosting',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (sumber, hasil["baris_latih"], hasil["baris_uji"], hasil["model"]["mae"], hasil["model"]["rmse"],
                     hasil["model"]["r2"], hasil["baseline"]["mae"], hasil["baseline"]["rmse"], hasil["baseline"]["r2"],
                     hasil["detik_latih"], hasil["puncak_memori_mb"], json.dumps(hasil)))
    conn.commit()


def data_sintetis(n_hari=60, stasiun=12, seed=1):
    rng = np.random.default_rng(seed)
    w = pd.date_range("2026-10-01", periods=n_hari * 48, freq="30min")
    d = pd.DataFrame([(s, t) for s in range(stasiun) for t in w], columns=["sid", "waktu"])
    d["station_id"] = "JC" + d["sid"].astype(str)
    d["tanggal"] = d["waktu"].dt.date
    d["jam"] = d["waktu"].dt.hour
    d["hari"] = d["waktu"].dt.dayofweek
    d["akhir_pekan"] = (d["hari"] >= 5).astype(int)
    d["suhu_c"] = 12 - 0.1 * (d["waktu"] - w[0]).dt.days + rng.normal(0, 2, len(d))
    d["hujan_mm"] = rng.exponential(0.2, len(d))
    d["angin_kmh"] = rng.uniform(0, 20, len(d))
    lam = np.clip(0.3 + 0.08 * d["suhu_c"] + np.where(d["jam"].isin([8, 17, 18]), 1.2, 0) - 0.6 * d["hujan_mm"], 0.02, None)
    d["trips_keluar"] = rng.poisson(lam)
    d["wilayah"] = np.where(d["sid"] % 3 == 0, "Hoboken", "Jersey City")
    d["capacity"] = 20
    return d


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sumber", choices=["etl", "elt"])
    ap.add_argument("--sinkron", action="store_true")
    a = ap.parse_args()
    if a.sinkron:
        print(json.dumps(latih_dan_uji(data_sintetis()), indent=1))
    else:
        from etl import load
        conn = load.connect()
        try:
            hasil = latih_dan_uji(ambil(conn, a.sumber))
            simpan(conn, a.sumber, hasil)
            print(json.dumps(hasil, indent=1))
        finally:
            conn.close()
