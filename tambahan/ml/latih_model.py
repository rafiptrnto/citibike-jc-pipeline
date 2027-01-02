"""Machine learning: prediksi jumlah trip keluar per stasiun per slot 30 menit.

MODEL YANG SAMA dilatih terpisah dari warehouse ETL dan warehouse ELT, lalu metriknya dibandingkan.
Fitur  : jam, hari, akhir_pekan, suhu_c, hujan_mm, angin_kmh, stasiun (kode), wilayah, kapasitas.
Target : trips_keluar. Pembagian data berdasarkan waktu: 15 hari terakhir dari bulan trip lengkap terbaru
menjadi data uji, sisanya data latih. Batasnya ikut maju otomatis saat file bulan baru terbit.
Baseline: rata-rata per (stasiun, jam). Metrik: MAE, RMSE, R2 pada data uji.
Hasil disimpan ke tabel ml_hasil di warehouse yang bersangkutan (dibaca dashboard) dan dicetak.

  DATABASE_URL=... python -m tambahan.ml.latih_model --sumber etl|elt
  python -m tambahan.ml.latih_model --sinkron   # uji lokal dengan data sintetis (tanpa database)
"""
import argparse
import json
import time
import tracemalloc
from datetime import timedelta

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

HARI_UJI = 15
SEED = 42
FITUR = ["jam", "hari", "akhir_pekan", "suhu_c", "hujan_mm", "angin_kmh", "stasiun_kode", "wilayah_kode", "capacity"]
TABEL = {"etl": ("public.fact_station_30min", "public.dim_station", "public.ml_hasil"),
         "elt": ("elt.fact_station_30min", "elt.dim_station", "elt.ml_hasil")}
TABEL_PREDIKSI = {"etl": ("public.weather_hourly", "public.ml_prediksi"), "elt": ("elt.weather_hourly", "elt.ml_prediksi")}


def ambil(conn, sumber):
    fakta, dim, _ = TABEL[sumber]
    q = f"""select f.station_id, f.waktu, f.tanggal, f.jam, f.hari, f.akhir_pekan::int as akhir_pekan,
                   f.suhu_c, f.hujan_mm, f.angin_kmh, f.trips_keluar, d.wilayah, d.capacity
            from {fakta} f join {dim} d using (station_id)
            where f.trips_keluar is not null and f.suhu_c is not null
            order by f.station_id, f.waktu"""
    return pd.read_sql(q, conn)


def bulan_lengkap(df):
    """Buang bulan terakhir bila belum lengkap (mis. file trip yang baru berisi sebagian hari)."""
    akhir = max(df["tanggal"])
    if (akhir + timedelta(days=1)).day != 1:
        df = df[df["tanggal"] < akhir.replace(day=1)]
    return df


def siapkan(df):
    df = df.copy()
    df["stasiun_kode"] = df["station_id"].astype("category").cat.codes
    df["wilayah_kode"] = (df["wilayah"] == "Hoboken").astype(int)
    df["capacity"] = df["capacity"].fillna(df["capacity"].median())
    return df


def buat_model():
    return HistGradientBoostingRegressor(max_iter=200, learning_rate=0.1, random_state=SEED,
                                         categorical_features=[FITUR.index("stasiun_kode")])


def latih_dan_uji(df):
    df = siapkan(df)
    batas = max(df["tanggal"]) - timedelta(days=HARI_UJI - 1)
    tr, te = df[df["tanggal"] < batas], df[df["tanggal"] >= batas]
    if len(tr) < 1000 or len(te) < 100:
        raise RuntimeError(f"Data tidak cukup (latih {len(tr)}, uji {len(te)})")
    tracemalloc.start()
    t0 = time.time()
    model = buat_model()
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
            "uji_mulai": str(batas), "uji_akhir": str(max(df["tanggal"])), "detik_latih": round(detik_latih, 2), "puncak_memori_mb": round(puncak / 1e6, 1)}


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


def prediksi_24_jam(df, cuaca):
    """Latih ulang pada seluruh data, lalu prediksi trip keluar tiap stasiun untuk slot yang cuacanya tersedia."""
    df = siapkan(df)
    model = buat_model().fit(df[FITUR], df["trips_keluar"])
    stasiun = df.drop_duplicates("station_id")[["station_id", "stasiun_kode", "wilayah_kode", "capacity"]]
    c = cuaca.copy()
    c["hour_ts"] = pd.to_datetime(c["hour_ts"])
    slot = pd.concat([c.assign(waktu=c["hour_ts"]), c.assign(waktu=c["hour_ts"] + pd.Timedelta("30min"))])
    slot["jam"], slot["hari"] = slot["waktu"].dt.hour, slot["waktu"].dt.day_of_week
    slot["akhir_pekan"] = (slot["hari"] >= 5).astype(int)
    p = stasiun.merge(slot, how="cross")
    for k in ("suhu_c", "hujan_mm", "angin_kmh"):
        p[k] = pd.to_numeric(p[k])
    p["prediksi"] = np.clip(model.predict(p[FITUR]), 0, None).round(3)
    return p[["station_id", "waktu", "prediksi"]]


def simpan_prediksi(conn, sumber, df):
    from psycopg2.extras import execute_values
    tabel_cuaca, tabel = TABEL_PREDIKSI[sumber]
    cuaca = pd.read_sql(f"""select hour_ts, suhu_c, hujan_mm, angin_kmh from {tabel_cuaca}
        where hour_ts >= date_trunc('hour', now() at time zone 'America/New_York')
          and hour_ts < date_trunc('hour', now() at time zone 'America/New_York') + interval '24 hours'""", conn)
    if cuaca.empty:
        print("[ml] prakiraan cuaca belum tersedia; prediksi dilewati")
        return 0
    p = prediksi_24_jam(df, cuaca)
    with conn.cursor() as cur:
        cur.execute(f"""create table if not exists {tabel} (station_id text not null, waktu timestamp not null, prediksi real not null,
                        dibuat timestamptz not null default now(), primary key (station_id, waktu))""")
        cur.execute(f"alter table {tabel} enable row level security")
        cur.execute(f"delete from {tabel}")                     # hanya prediksi terbaru yang disimpan
        execute_values(cur, f"insert into {tabel} (station_id, waktu, prediksi) values %s",
                       list(p.astype(object).itertuples(index=False, name=None)), page_size=2000)
    conn.commit()
    return len(p)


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
            data = bulan_lengkap(ambil(conn, a.sumber))
            hasil = latih_dan_uji(data)
            simpan(conn, a.sumber, hasil)
            print(f"prediksi 24 jam: {simpan_prediksi(conn, a.sumber, data)} baris")
            print(json.dumps(hasil, indent=1))
        finally:
            conn.close()
