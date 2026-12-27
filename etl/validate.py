"""Validasi kualitas data trip SEBELUM dan SESUDAH transformasi (enam kategori pada panduan, Bagian 6.2d).

Fungsi di sini hanya membaca DataFrame, sehingga bisa diuji tanpa database. etl/quality.py memeriksa warehouse setelah load.
"""
import pandas as pd

from . import config

WAJIB = ["ride_id", "started_at", "ended_at"]
KATEGORIKAL = ["rideable_type", "member_casual"]
PROFIL = ["ride_id", "rideable_type", "started_at", "ended_at", "start_station_name", "start_station_id",
          "end_station_name", "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng", "member_casual"]
BATAS_MEDIAN = 0.05      # perubahan median durasi yang masih diterima


def _durasi_menit(df):
    a = pd.to_datetime(df["started_at"], errors="coerce", format="mixed")
    b = pd.to_datetime(df["ended_at"], errors="coerce", format="mixed")
    return (b - a).dt.total_seconds() / 60


def validasi_trips(df, bulan, stasiun_dim, median_acuan=None):
    """Mengembalikan daftar (kategori, aturan, pelanggaran, hasil, keterangan)."""
    mulai = pd.to_datetime(df["started_at"], errors="coerce", format="mixed")
    durasi = _durasi_menit(df)
    awal = pd.Timestamp(f"{bulan[:4]}-{bulan[4:]}-01")
    akhir = awal + pd.offsets.MonthBegin(1)
    sid = df["start_sid"] if "start_sid" in df.columns else df["start_station_id"]
    ukur = df["durasi_menit_wins"] if "durasi_menit_wins" in df.columns else durasi
    q1, q3 = durasi.quantile(0.25), durasi.quantile(0.75)
    pagar = q3 + config.IQR_K * (q3 - q1)
    median = float(ukur.median())
    acuan = median if median_acuan is None else median_acuan
    aturan = [
        ("uniqueness", "ride_id_unik", int(df["ride_id"].duplicated().sum()), "Satu baris per perjalanan"),
        ("null", "kolom_wajib_terisi", int(df[WAJIB].isna().any(axis=1).sum()), "ride_id, waktu mulai, waktu selesai"),
        ("null", "nama_stasiun_terisi_bila_id_ada",
         int(sum((df[f"{s}_station_id"].notna() & df[f"{s}_station_name"].isna()).sum() for s in ("start", "end"))),
         "Nama stasiun ada untuk setiap ID stasiun"),
        ("range", "durasi_wajar", int((~durasi.between(config.DURASI_MIN_DETIK / 60, config.DURASI_MAX_DETIK / 60)).sum()),
         "Durasi 1 menit sampai 24 jam"),
        ("range", "tanggal_dalam_bulan_file", int((~((mulai >= awal) & (mulai < akhir))).sum()), "Waktu mulai di dalam bulan file"),
        ("range", "durasi_analisis_dalam_pagar_iqr", int((ukur > pagar * 1.0001).sum()),
         "Durasi untuk rata-rata tidak melebihi Q3 + 1,5 x IQR"),
        ("datatype", "waktu_bertipe_datetime",
         int(sum(not pd.api.types.is_datetime64_any_dtype(df[c]) for c in ("started_at", "ended_at"))), "Jumlah kolom waktu yang belum datetime"),
        ("referential integrity", "stasiun_awal_ada_di_dimensi", int((~sid.isin(stasiun_dim)).sum()), "Stasiun awal terdaftar di dim_station"),
        ("distribusi", "median_durasi_stabil", int(abs(median - acuan) > BATAS_MEDIAN * acuan),
         f"Median durasi {median:.2f} menit (acuan mentah {acuan:.2f}), batas perubahan 5 persen"),
    ]
    return [(k, a, n, "PASS" if n == 0 else "FAIL", ket) for k, a, n, ket in aturan]


def profil_missing(sebelum, sesudah):
    """Persentase missing per kolom sebelum dan sesudah pembersihan."""
    out = []
    for c in PROFIL:
        a, b = int(sebelum[c].isna().sum()), int(sesudah[c].isna().sum())
        out.append((c, len(sebelum), a, round(100 * a / max(len(sebelum), 1), 4),
                    len(sesudah), b, round(100 * b / max(len(sesudah), 1), 4)))
    return out


def simpan(conn, bulan, sebelum, sesudah, profil):
    with conn.cursor() as cur:
        for tahap, hasil in (("sebelum", sebelum), ("sesudah", sesudah)):
            for h in hasil:
                cur.execute("insert into public.etl_validasi (bulan, tahap, kategori, aturan, pelanggaran, hasil, keterangan) "
                            "values (%s,%s,%s,%s,%s,%s,%s)", (bulan, tahap, *h))
        for p in profil:
            cur.execute("insert into public.etl_profil_missing (bulan, kolom, baris_sebelum, missing_sebelum, pct_sebelum, "
                        "baris_sesudah, missing_sesudah, pct_sesudah) values (%s,%s,%s,%s,%s,%s,%s,%s)", (bulan, *p))
