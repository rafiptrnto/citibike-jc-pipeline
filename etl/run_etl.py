"""Integrasi pipeline ETL: Extract -> Transform -> Load dalam satu perintah.

    python -m etl.run_etl stream            # tiap 10 menit (GitHub Actions)
    python -m etl.run_etl daily             # harian: cuaca + trip bulanan + uji kualitas
    python -m etl.run_etl trips|weather|quality
    python -m etl.run_etl backfill-stream FILE.csv   # snapshot yang dikumpulkan sebelum pipeline aktif
    python -m etl.run_etl trips-ulang 202607 ...     # proses ulang bulan trip (aturan transformasi baru)
    python -m etl.run_etl perkaya                    # isi fitur/normalisasi/encoding pada baris lama
    python -m etl.run_etl potong YYYY-MM-DD          # buang fakta + cuaca sebelum tanggal (batas penyimpanan)

Setiap job mencatat waktu, jumlah baris per tahap, dan status ke tabel etl_log_run.
"""
import sys
import traceback
from datetime import date, timedelta

import pandas as pd

from . import config, extract, load, quality, transform as T, validate


def _jalankan(conn, job, fungsi):
    mulai = load.sekarang()
    try:
        hasil = fungsi(conn)
        load.catat_extract(conn, extract.ambil_log_extract())
        status = hasil.pop("status", "sukses")
        load.catat_log(conn, job, mulai, status, hasil.get("extract"), hasil.get("transform"),
                       hasil.get("load"), hasil.get("pesan"))
        conn.commit()
        print(f"[{job}] {status}: {hasil}")
        return hasil
    except Exception as e:
        conn.rollback()
        load.catat_log(conn, job, mulai, "gagal", pesan=f"{type(e).__name__}: {e}\n{traceback.format_exc()}")
        conn.commit()
        raise


def _cuaca_untuk(waktu_min, waktu_maks):
    hari_ini = pd.Timestamp.now(tz=config.TZ).date()
    raw = extract.extract_weather(pd.Timestamp(waktu_min).date(), pd.Timestamp(waktu_maks).date(), today=hari_ini)  # dipakai tiap 10 menit: tidak dicatat sebagai extract terpisah
    return T.transform_weather(raw)


def _pastikan_dim(conn):
    dim = load.baca_dim(conn)
    if dim["in_live_feed"].fillna(False).astype(bool).any():
        return dim
    info, _, _ = extract.extract_etl_source2(simpan_raw=False)
    load.load_dim_live(conn, T.transform_station_info(info))
    conn.commit()
    return load.baca_dim(conn)


# ================================================================ job: streaming
def job_stream(conn):
    info, status, snap_utc = extract.extract_etl_source2()                # E
    dim_live = T.transform_station_info(info)                             # T
    snaps = T.transform_status_snapshot(status, dim_live)
    agg = T.aggregate_snapshots(snaps)
    slot = sorted(agg["waktu"].unique())
    tersimpan = load.baca_slot(conn, slot + [pd.Timestamp(s) - T.SLOT for s in slot])
    tersimpan["waktu"] = pd.to_datetime(tersimpan["waktu"])
    lama = tersimpan[tersimpan["waktu"].isin(slot)]
    sebelumnya = tersimpan[~tersimpan["waktu"].isin(slot)]
    baris = T.gabung_status(agg, lama, sebelumnya)
    if len(baris) == 0:
        return {"status": "dilewati", "extract": len(status), "transform": 0, "load": 0,
                "pesan": f"snapshot {snap_utc} sudah pernah diproses"}
    try:
        cuaca = _cuaca_untuk(min(slot), max(slot))
    except Exception as e:  # cuaca gagal tidak boleh menghentikan data streaming; job harian mengisinya nanti
        print(f"[stream] cuaca belum tersedia: {type(e).__name__}")
        cuaca = pd.DataFrame(columns=["hour_ts", "suhu_c", "hujan_mm", "angin_kmh"])
    baris = T.tambah_fitur(T.tambah_kalender(T.gabung_cuaca(baris, cuaca)),
                           kapasitas=dim_live.set_index("station_id")["capacity"])
    load.load_dim_live(conn, dim_live)                                    # L
    n = load.load_fact_status(conn, baris)
    return {"extract": len(status), "transform": len(baris), "load": n,
            "pesan": f"snapshot {snap_utc}, {len(dim_live)} stasiun JC/HB"}


# ================================================================ job: trip data bulanan
def job_trips(conn, ulang=(), masuk=False):
    """ulang: bulan (YYYYMM) yang diproses ulang walau sudah pernah dimuat (mis. setelah aturan transformasi berubah).
    masuk: ikut membaca file di data/masuk/. Hanya dipakai job harian, bukan loop, karena loop berjalan berjam-jam
    dengan salinan repository lama."""
    dim = _pastikan_dim(conn)
    berkas = extract.berkas_masuk() if masuk else {}
    ditarik = []
    if masuk:
        for bulan, tanda in load.batch_masuk(conn).items():               # file diganti isinya atau dihapus
            if berkas.get(bulan, (None, None))[1] != tanda:
                print(f"[trips] {bulan}: file lama ditarik, {load.tarik_bulan(conn, bulan):,} baris fakta dibersihkan")
                ditarik.append(bulan)
        conn.commit()
    sudah = load.bulan_sudah_dimuat(conn) - set(ulang)
    bulan_lalu = (pd.Timestamp.now(tz=config.TZ).to_period("M") - 1).strftime("%Y%m")
    target = [b for b in sorted({*extract.daftar_bulan(config.BULAN_AWAL, bulan_lalu), *berkas}) if b not in sudah]
    tot_e = tot_t = tot_l = 0
    dimuat, belum = [], []
    for bulan in target:
        jalur, tanda = berkas.get(bulan, (None, extract.nama_file_trip(bulan)))
        raw = extract.extract_etl_source1(bulan, jalur)                   # E
        if raw is None:
            belum.append(bulan)
            continue
        print(f"[trips] {bulan} EXTRACT: {len(raw):,} baris mentah, {raw.shape[1]} kolom dari {jalur.name if jalur else 'S3'}")
        bersih, ringkas = T.bersihkan_trips(raw, bulan)                   # T
        bersih, dim_baru = T.petakan_stasiun_trip(bersih, dim)
        fakta = T.agregasi_trips(bersih, bulan)
        awal = pd.Timestamp(f"{bulan[:4]}-{bulan[4:]}-01")
        akhir = awal + pd.offsets.MonthBegin(1)
        # cuaca bulan itu biasanya sudah dimuat job cuaca; ambil dari API hanya jika belum lengkap
        cuaca = load.baca_cuaca(conn, awal.to_pydatetime(), akhir.to_pydatetime())
        if len(cuaca) < (akhir - awal) / pd.Timedelta(hours=1):
            cuaca = _cuaca_untuk(awal, akhir - pd.Timedelta(days=1))
            load.load_weather(conn, cuaca)
        else:
            cuaca["hour_ts"] = pd.to_datetime(cuaca["hour_ts"])
        fakta = T.tambah_fitur(T.tambah_kalender(T.gabung_cuaca(fakta, cuaca)))
        print(f"[trips] {bulan} TRANSFORM: {len(bersih):,} baris bersih (duplikat {ringkas['duplikat_ride_id']}, "
              f"durasi tidak wajar {ringkas['durasi_tidak_wajar']}) -> {len(fakta):,} baris fakta")
        stasiun = set(dim["station_id"]) | set(dim_baru["station_id"])     # validasi sebelum dan sesudah transform
        v_sebelum = validate.validasi_trips(raw, bulan, stasiun)
        v_sesudah = validate.validasi_trips(bersih, bulan, stasiun, float(validate._durasi_menit(raw).median()))
        load.load_dim_historical(conn, dim_baru)                          # L
        n = load.load_fact_trips(conn, fakta)
        validate.simpan(conn, bulan, v_sebelum, v_sesudah, validate.profil_missing(raw, bersih))
        load.catat_batch(conn, tanda, bulan, ringkas, n)
        for sebelum, sesudah in zip(v_sebelum, v_sesudah):
            print(f"[trips] {bulan} VALIDASI {sebelum[1]}: {sebelum[3]} ({sebelum[2]}) -> {sesudah[3]} ({sesudah[2]})")
        print(f"[trips] {bulan} LOAD: {n:,} baris ke fact_station_30min")
        conn.commit()
        dim = load.baca_dim(conn)
        tot_e, tot_t, tot_l = tot_e + len(raw), tot_t + len(fakta), tot_l + n
        dimuat.append(f"{bulan} ({ringkas})")
    status = "sukses" if dimuat or ditarik else "dilewati"
    return {"status": status, "extract": tot_e, "transform": tot_t, "load": tot_l,
            "pesan": f"dimuat: {dimuat or '-'}; ditarik: {ditarik or '-'}; belum tersedia di S3: {belum or '-'}"}


# ================================================================ job: cuaca
def job_weather(conn):
    ada = load.query_df(conn, "select count(*) as n from public.weather_hourly")["n"].iloc[0]
    hari_ini = pd.Timestamp.now(tz=config.TZ).date()
    mulai = hari_ini - timedelta(days=config.CUACA_ULANG_HARI) if ada else \
        date(int(config.BULAN_AWAL[:4]), int(config.BULAN_AWAL[4:]), 1)
    raw = extract.extract_etl_source3(mulai, hari_ini, today=hari_ini)  # E
    w = T.transform_weather(raw)                                          # T
    for kol, norm in (("suhu_c", "suhu_norm"), ("angin_kmh", "angin_norm"), ("hujan_mm", "hujan_norm")):
        w[norm] = T.minmax(w[kol], kol)
    n = load.load_weather(conn, w)                                        # L
    sampai_kini = w[w["hour_ts"] <= pd.Timestamp.now(tz=config.TZ).tz_localize(None)]
    diperbarui = load.perbarui_cuaca_fakta(conn, sampai_kini)
    return {"extract": len(raw), "transform": len(w), "load": n,
            "pesan": f"{mulai} s.d. {hari_ini}; kolom cuaca fakta diperbarui untuk {len(sampai_kini)} jam"}


# ================================================================ job: uji kualitas
def job_quality(conn):
    hasil, gagal = quality.jalankan(conn)
    lolos = sum(1 for h in hasil if h[1])
    if gagal:
        raise RuntimeError(f"Uji kualitas kritis gagal: {gagal}")
    return {"load": lolos, "pesan": f"{lolos}/{len(hasil)} cek lolos"}


# ================================================================ backfill sekali jalan
def job_backfill_stream(conn, path, chunk_hari=7):
    """Muat snapshot lama (CSV dari polling Apps Script/notebook) lewat transform yang sama."""
    dim = _pastikan_dim(conn)
    dim_live = dim[dim["in_live_feed"].astype(bool)]
    raw = pd.read_csv(path, dtype={"station_id": "string"})
    snaps = T.transform_status_snapshot(raw, dim_live)
    agg = T.aggregate_snapshots(snaps)
    # slot yang sudah diisi job live tidak ditimpa (snapshot yang lebih baru menang)
    tersimpan = load.query_df(conn, """
        select station_id, waktu, sepeda_awal, n_snapshot, sepeda_rata2, dok_rata2, snapshot_terakhir
        from public.fact_station_30min where n_snapshot is not null and waktu between %s and %s""",
                              (agg["waktu"].min().to_pydatetime(), agg["waktu"].max().to_pydatetime()))
    hasil = T.gabung_status(agg, tersimpan)
    cuaca = load.baca_cuaca(conn, hasil["waktu"].min(), hasil["waktu"].max() + pd.Timedelta(hours=1))
    if len(cuaca) == 0:
        cuaca = _cuaca_untuk(hasil["waktu"].min(), hasil["waktu"].max())
    hasil = T.tambah_fitur(T.tambah_kalender(T.gabung_cuaca(hasil, cuaca)),
                           kapasitas=dim_live.set_index("station_id")["capacity"])
    n = 0
    for _, potong in hasil.groupby(pd.to_datetime(hasil["waktu"]).dt.floor(f"{chunk_hari}D")):
        n += load.load_fact_status(conn, potong)
        conn.commit()
    return {"extract": len(raw), "transform": len(hasil), "load": n,
            "pesan": f"backfill {path}: {snaps['snapshot_dt'].min()} s.d. {snaps['snapshot_dt'].max()}"}


def job_perkaya(conn, ukuran=200_000):
    """Isi fitur, normalisasi, dan encoding pada baris fakta lama yang belum memilikinya (sekali jalan)."""
    dim = load.baca_dim(conn)
    kapasitas = dim.set_index("station_id")["capacity"]
    total = 0
    while True:
        d = load.query_df(conn, """
            select station_id, waktu, tanggal, jam, hari, akhir_pekan, suhu_c, hujan_mm, angin_kmh,
                   trips_keluar, trips_masuk, sepeda_tersedia
            from public.fact_station_30min f where kategori_waktu is null
               or (rasio_isi is null and sepeda_tersedia is not null and exists (
                   select 1 from public.dim_station d where d.station_id = f.station_id and d.capacity > 0))
            order by waktu limit %s""", (ukuran,))
        if d.empty:
            break
        d["waktu"] = pd.to_datetime(d["waktu"])
        for c in ("suhu_c", "hujan_mm", "angin_kmh", "trips_keluar", "trips_masuk", "sepeda_tersedia"):
            d[c] = pd.to_numeric(d[c], errors="coerce")
        n = load.load_fitur_turunan(conn, T.tambah_fitur(d, kapasitas=kapasitas))
        conn.commit()
        total += n
        print(f"[perkaya] {total:,} baris")
    return {"load": total, "pesan": f"{total} baris fakta diperkaya dengan fitur turunan"}


def job_potong(conn, sejak):
    """Buang data historis sebelum `sejak` dari fakta dan cuaca.
    Dihapus per stasiun lewat indeks kunci utama (station_id, waktu) dalam potongan kecil dengan jeda,
    agar database gratis yang IO-nya terbatas tidak terbebani dan streaming tetap berjalan.
    Batas waktu dipasang per transaksi (set local) supaya tetap berlaku lewat pooler. Potongan yang gagal
    dilewati lalu dicoba lagi (maks. 3 putaran). Catatan etl_batch_loaded sengaja dibiarkan."""
    import time
    import psycopg2
    batas = date.fromisoformat(sejak)

    def jalan(sql, args=()):
        with conn.cursor() as cur:
            cur.execute("set local statement_timeout = '600s'")
            cur.execute(sql, args)
            n = cur.rowcount
        conn.commit()
        return n

    try:
        stasiun = []
        with conn.cursor() as cur:
            cur.execute("set local statement_timeout = '600s'")
            cur.execute("select station_id from dim_station order by station_id")
            stasiun = [r[0] for r in cur.fetchall()]
        conn.commit()
    except psycopg2.Error:
        conn.rollback()
        raise
    total, sisa = 0, list(stasiun)
    for putaran in range(1, 4):
        gagal = []
        for sid in sisa:
            try:
                total += jalan("delete from fact_station_30min where station_id = %s and waktu < %s", (sid, batas))
            except psycopg2.Error as e:
                conn.rollback()
                gagal.append(sid)
                print(f"[potong] {sid} gagal (putaran {putaran}): {str(e).strip()[:80]}", flush=True)
                time.sleep(10)
            time.sleep(2)
        print(f"[potong] putaran {putaran}: {len(sisa) - len(gagal)}/{len(sisa)} stasiun beres, {total} baris dibuang", flush=True)
        sisa = gagal
        if not sisa:
            break
    cuaca = jalan("delete from weather_hourly where hour_ts < %s", (batas,))
    if sisa:
        raise RuntimeError(f"{len(sisa)} stasiun belum terpotong: {sisa[:5]}")
    return {"load": total, "pesan": f"dibuang {total} baris fakta dan {cuaca} baris cuaca sebelum {batas}"}


JOBS = {"stream": job_stream, "trips": job_trips, "weather": job_weather, "quality": job_quality}


def main(argv):
    if not argv:
        print(__doc__)
        return 2
    perintah = argv[0]
    conn = load.connect()
    try:
        if perintah == "daily":
            gagal = []
            for nama in ("weather", "trips", "quality"):   # satu job gagal tidak menghentikan yang lain
                try:
                    _jalankan(conn, nama, (lambda c: job_trips(c, masuk=True)) if nama == "trips" else JOBS[nama])
                except Exception as e:
                    gagal.append(f"{nama}: {e}")
            print(f"[dashboard] ringkasan diperbarui, total trip {load.segarkan_dashboard(conn):,}")
            if gagal:
                raise RuntimeError("; ".join(gagal))
        elif perintah == "trips-ulang":
            _jalankan(conn, "trips_ulang", lambda c: job_trips(c, ulang=argv[1:]))
        elif perintah == "perkaya":
            _jalankan(conn, "perkaya", job_perkaya)
        elif perintah == "potong":
            _jalankan(conn, "potong", lambda c: job_potong(c, argv[1]))
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("vacuum (analyze) fact_station_30min")
                cur.execute("vacuum (analyze) weather_hourly")
        elif perintah == "backfill-stream":
            _jalankan(conn, "backfill_stream", lambda c: job_backfill_stream(c, argv[1]))
        else:
            _jalankan(conn, perintah, JOBS[perintah])
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
