"""Membuat file trip dummy (skema Citi Bike asli) untuk peragaan.

Isi: 1.000 perjalanan sah pada 20-21 Januari 2027 antar stasiun Jersey City/Hoboken yang nyata, ditambah 10 baris
yang sengaja rusak (4 duplikat, 3 durasi negatif, 3 lebih dari 24 jam). Data FIKTIF, dihapus lagi setelah peragaan.
Penggunaan: python demo/buat_data_dummy.py [jumlah_baris_sah]
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

STASIUN = [  # (id, nama, lat, lng) - stasiun nyata dari dim_station
    ("JC115", "Grove St PATH", 40.71941, -74.04309), ("JC009", "Hamilton Park", 40.727595966, -74.044247311),
    ("JC066", "Newport PATH", 40.7272235, -74.0337589), ("JC008", "Newport Pkwy", 40.7287448, -74.0321082),
    ("JC032", "Newark Ave", 40.72152515, -74.046304543), ("JC014", "Columbus Drive", 40.7183551982321, -74.0389144420624),
    ("JC003", "City Hall", 40.7177325, -74.043845), ("JC002", "Paulus Hook", 40.7141454, -74.0335519),
    ("JC006", "Warren St", 40.7211236, -74.03805095), ("JC035", "Van Vorst Park", 40.71848892, -74.047726625),
    ("JC013", "Marin Light Rail", 40.7145840353589, -74.042817056179), ("JC116", "Exchange Pl", 40.7163659618508, -74.034343957901),
    ("JC098", "Washington St", 40.7242941, -74.0354826), ("JC027", "Jersey & 6th St", 40.7252891078113, -74.0455716848373),
    ("JC074", "Jersey & 3rd", 40.7233315864644, -74.0459525585174), ("JC103", "Journal Square", 40.73367, -74.0625),
    ("HB101", "Hoboken Terminal - Hudson St & Hudson Pl", 40.7359375844633, -74.0303045511246),
    ("HB105", "City Hall - Washington St & 1 St", 40.73736, -74.03097),
    ("HB302", "6 St & Grand St", 40.7443978330956, -74.0345008671284),
    ("HB603", "8 St & Washington St", 40.7459838829156, -74.0281990170479),
]


def buat(n=1000, kotor=True, seed=2027):
    """n perjalanan sah pada 20-21 Januari 2027; bila kotor=True ditambah 10 baris rusak untuk memperagakan cleaning."""
    rng = np.random.default_rng(seed)
    jam = rng.choice(24, n, p=_bobot_jam())
    mulai = pd.to_datetime("2027-01-20") + pd.to_timedelta(rng.integers(0, 2, n), "D") + pd.to_timedelta(jam, "h") \
        + pd.to_timedelta(rng.integers(0, 3600, n), "s")
    durasi = np.clip(rng.lognormal(6.3, 0.55, n), 90, 3 * 3600).astype(int)
    a = rng.integers(0, len(STASIUN), n)
    b = (a + rng.integers(1, len(STASIUN), n)) % len(STASIUN)
    df = pd.DataFrame({
        "ride_id": [f"DEMO{i:012d}" for i in range(1, n + 1)],
        "rideable_type": rng.choice(["classic_bike", "electric_bike"], n, p=[0.45, 0.55]),
        "started_at": mulai, "ended_at": mulai + pd.to_timedelta(durasi, "s"),
        "start_station_name": [STASIUN[i][1] for i in a], "start_station_id": [STASIUN[i][0] for i in a],
        "end_station_name": [STASIUN[i][1] for i in b], "end_station_id": [STASIUN[i][0] for i in b],
        "start_lat": [STASIUN[i][2] for i in a], "start_lng": [STASIUN[i][3] for i in a],
        "end_lat": [STASIUN[i][2] for i in b], "end_lng": [STASIUN[i][3] for i in b],
        "member_casual": rng.choice(["member", "casual"], n, p=[0.8, 0.2]),
    })
    if kotor:
        duplikat = df.iloc[:4].copy()                                            # 4 baris ganda
        negatif = df.iloc[4:7].copy()                                            # 3 selesai sebelum mulai
        negatif["ended_at"] = negatif["started_at"] - pd.Timedelta(minutes=10)
        lama = df.iloc[7:10].copy()                                              # 3 lebih dari 24 jam
        lama["ended_at"] = lama["started_at"] + pd.Timedelta(hours=30)
        rusak = pd.concat([negatif, lama])
        rusak["ride_id"] = [f"DEMORUSAK{i:07d}" for i in range(1, 7)]
        df = pd.concat([df, duplikat, rusak], ignore_index=True)
    for c in ("started_at", "ended_at"):
        df[c] = df[c].dt.strftime("%Y-%m-%d %H:%M:%S")
    return df


def _bobot_jam():
    w = np.array([1, 1, 1, 1, 1, 2, 4, 9, 12, 8, 5, 6, 7, 6, 6, 7, 10, 13, 10, 6, 4, 3, 2, 1], float)
    return w / w.sum()


if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
    out = Path(__file__).parent / "contoh" / "data_dummy_januari.csv"
    out.parent.mkdir(exist_ok=True)
    d = buat(n)
    d.to_csv(out, index=False)
    print(f"{len(d)} baris ({n} sah, {len(d) - n} sengaja rusak) -> {out}")
