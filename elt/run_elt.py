"""Integrasi pipeline ELT: Extract -> Load (raw) -> Transform (SQL di database) dalam satu perintah.

    python -m elt.run_elt batch 202610        # trip bulan itu + cuaca + satu snapshot GBFS
    python -m elt.run_elt stream [KEEP_DAYS]  # satu snapshot GBFS stasiun JC/HB (retensi raw 7 hari)
    python -m elt.run_elt harian              # cuaca terbaru + bulan trip baru bila file sudah terbit

Urutan dijaga: Transform hanya berjalan jika raw sudah tersimpan lengkap dan jumlahnya cocok
dengan hasil ekstraksi. Raw tidak diubah oleh Transform. Setiap eksekusi dicatat di elt.run_log.
"""
import sys
import traceback
from datetime import datetime, timezone

import pandas as pd

from etl import config
from etl.extract import berkas_masuk
from etl.load import segarkan_dashboard
from . import extract, load, mart, transform


def _say(msg):
    print(f"[{datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


def _hash_raw(conn, batch_id):
    """Sidik jari isi raw trips satu batch (untuk membuktikan raw tidak berubah setelah Transform)."""
    with conn.cursor() as cur:
        cur.execute("""select count(*), md5(string_agg(concat_ws('|', row_no, ride_id, started_at, ended_at,
                              start_station_id, end_station_id), ',' order by row_no))
                       from raw_elt.trips where batch_id = %s""", (batch_id,))
        return cur.fetchone()


def _catat(conn, job, mulai, status, ext=None, ld=None, tr=None, pesan=None):
    with conn.cursor() as cur:
        cur.execute("""insert into elt.run_log (job, mulai, selesai, status, baris_extract, baris_load,
                       baris_transform, pesan, github_run_id, durasi_detik) values (%s,%s,clock_timestamp(),%s,%s,%s,%s,%s,%s,%s)""",
                    (job, mulai, status, ext, ld, tr, pesan, config.GITHUB_RUN_ID,
                     (datetime.now(timezone.utc) - mulai).total_seconds()))


def elt_batch(conn, bulan, say=_say, berkas=None):
    """ELT lengkap untuk satu bulan trip data. Mengembalikan ringkasan jumlah baris tiap tahap.
    berkas: (jalur, tanda) bila file trip berasal dari data/masuk/."""
    mulai = datetime.now(timezone.utc)
    r = {"bulan": bulan}
    try:
        # ---------------- EXTRACT
        say(f"Proses Extract dimulai ({bulan})")
        trips, sumber_trips = extract.extract_trips_raw(bulan, berkas)
        if trips is None:
            _catat(conn, "elt_batch", mulai, "dilewati", pesan=f"file {bulan} belum tersedia")
            conn.commit()
            say(f"File trip {bulan} belum tersedia; dilewati")
            return {"status": "dilewati"}
        awal = pd.Timestamp(f"{bulan[:4]}-{bulan[4:]}-01").date()
        akhir = (pd.Timestamp(awal) + pd.offsets.MonthEnd(0)).date()
        cuaca = extract.extract_weather_raw(awal, akhir)
        info, status, snap, feeds = extract.extract_gbfs_raw()
        r.update(extract_trips=len(trips), extract_cuaca=len(cuaca), extract_gbfs_info=len(info),
                 extract_gbfs_status=len(status))
        say(f"Data berhasil diekstraksi: {len(trips):,} perjalanan, {len(cuaca):,} baris cuaca, "
            f"{len(info):,} stasiun GBFS (tanpa cleaning)")

        # ---------------- LOAD (raw)
        say("Proses Load dimulai: memuat data mentah ke schema raw_elt")
        b_trips, n_trips, dilewati = load.load_trips_raw(conn, trips, bulan, sumber_trips)
        b_w, n_w = load.load_weather_raw(conn, cuaca, config.ARCHIVE_URL)
        (b_i, n_i), (b_s, n_s) = load.load_gbfs_raw(conn, info, status, snap, feeds)
        conn.commit()
        for nama, a, b in (("trips", len(trips), n_trips), ("cuaca", len(cuaca), n_w),
                           ("gbfs_information", len(info), n_i), ("gbfs_status", len(status), n_s)):
            if a != b:
                raise RuntimeError(f"Jumlah raw {nama} tidak cocok: ekstraksi {a} vs tersimpan {b}")
        r.update(load_trips=n_trips, load_cuaca=n_w, load_gbfs_info=n_i, load_gbfs_status=n_s)
        say("Raw data berhasil dimuat ke storage" + (" (trip bulan ini sudah ada, tidak dimuat ulang)" if dilewati else "")
            + f": trips {n_trips:,}, cuaca {n_w:,}, gbfs {n_i:,}+{n_s:,} baris")
        sebelum = _hash_raw(conn, b_trips)

        # ---------------- TRANSFORM (SQL di dalam database)
        say("Proses Transform dimulai: SQL dijalankan di PostgreSQL terhadap raw yang tersimpan")
        r["trips"] = transform.transform_trips(conn, bulan, b_trips, say)
        r["gbfs"] = transform.transform_gbfs(conn, say)
        conn.commit()
        say(f"Data berhasil ditransformasi: {r['trips']['bersih']:,} perjalanan bersih -> "
            f"{r['trips']['fact_trips']:,} baris fakta")
        sesudah = _hash_raw(conn, b_trips)
        r["raw_tidak_berubah"] = sebelum == sesudah
        if not r["raw_tidak_berubah"]:
            raise RuntimeError("Raw data berubah setelah Transform!")
        say("Data hasil transformasi berhasil disimpan ke schema elt; raw data tetap utuh")
        r.update(batch_trips=b_trips)
        _catat(conn, "elt_batch", mulai, "sukses", len(trips), n_trips, r["trips"]["fact_trips"], f"bulan {bulan}")
        conn.commit()
        say("ELT Pipeline selesai dijalankan")
        return r
    except Exception as e:
        conn.rollback()
        _catat(conn, "elt_batch", mulai, "gagal", pesan=f"{type(e).__name__}: {e}\n{traceback.format_exc()}"[:4000])
        conn.commit()
        raise


AWALAN_STREAM = ("JC", "HB")      # ruang lingkup studi kasus: stasiun Jersey City dan Hoboken
KEEP_DAYS_STREAM = 2              # retensi raw+silver status GBFS (kuota gratis Supabase 500 MB; fact menyimpan agregatnya)
JAM_FACT_STREAM = 6               # hanya slot 6 jam terakhir yang dihitung ulang tiap snapshot


def elt_stream(conn, keep_days=KEEP_DAYS_STREAM, say=_say):
    """ELT satu snapshot GBFS: Extract (stasiun JC/HB) -> Load raw -> Transform SQL (slot terbaru)."""
    mulai = datetime.now(timezone.utc)
    try:
        say("Proses Extract dimulai (GBFS)")
        info, status, snap, feeds = extract.extract_gbfs_raw(AWALAN_STREAM)
        say(f"Data berhasil diekstraksi: {len(info):,} stasiun JC/HB, {len(status):,} status (tanpa cleaning)")
        say("Proses Load dimulai")
        muat_info = not load.info_sudah_dimuat(conn)          # data stasiun cukup dimuat sekali sehari
        (b_i, n_i), (b_s, n_s) = load.load_gbfs_raw(conn, info if muat_info else None, status, snap, feeds)
        if (muat_info and n_i != len(info)) or n_s != len(status):
            raise RuntimeError("Jumlah raw GBFS tidak cocok dengan hasil ekstraksi")
        conn.commit()
        say(f"Raw data berhasil dimuat ke storage: status {n_s:,}" + (f", information {n_i:,}" if muat_info else ""))
        say("Proses Transform dimulai")
        h = transform.transform_gbfs(conn, say, jam_terakhir=JAM_FACT_STREAM)
        if keep_days:
            say(f"Retensi: {load.purge_gbfs_raw(conn, keep_days):,} baris raw status lama dihapus")
        conn.commit()
        say("Data hasil transformasi berhasil disimpan")
        _catat(conn, "elt_stream", mulai, "sukses", len(status), n_s, h["fact_status"], f"snapshot {snap}")
        conn.commit()
        say("ELT Pipeline selesai dijalankan")
        return h
    except Exception as e:
        conn.rollback()
        _catat(conn, "elt_stream", mulai, "gagal", pesan=f"{type(e).__name__}: {e}"[:4000])
        conn.commit()
        raise


def elt_cuaca(conn, hari_ke_belakang=7, say=_say):
    """ELT cuaca harian: Extract (arsip + prakiraan) -> Load raw -> Transform SQL ke elt.weather_hourly."""
    from datetime import date, timedelta
    mulai = datetime.now(timezone.utc)
    try:
        hari = date.today()
        df = extract.extract_weather_raw(hari - timedelta(days=hari_ke_belakang), hari + timedelta(days=1))
        b, n = load.load_weather_raw(conn, df, config.ARCHIVE_URL)
        if n != len(df):
            raise RuntimeError("Jumlah raw cuaca tidak cocok dengan hasil ekstraksi")
        conn.commit()
        t = transform.transform_cuaca(conn)
        conn.commit()
        say(f"Cuaca: {len(df):,} baris dimuat ke raw, {t:,} jam diperbarui di elt.weather_hourly")
        _catat(conn, "elt_cuaca", mulai, "sukses", len(df), n, t)
        conn.commit()
    except Exception as e:
        conn.rollback()
        _catat(conn, "elt_cuaca", mulai, "gagal", pesan=f"{type(e).__name__}: {e}"[:4000])
        conn.commit()
        raise


def elt_trip_bulan_baru(conn, say=_say, masuk=False):
    """Jalankan ELT batch untuk bulan sebelumnya dan bulan berjalan bila file barunya sudah terbit dan belum termuat.
    masuk: ikut membaca file di data/masuk/ (hanya job harian, lihat etl/run_etl.py). Mengembalikan bulan yang gagal."""
    berkas = berkas_masuk() if masuk else {}
    gagal = []
    if masuk:
        for bulan, tanda in load.batch_masuk(conn).items():
            if berkas.get(bulan, (None, None))[1] != tanda:
                say(f"Bulan {bulan}: file lama ditarik, {load.tarik_bulan(conn, bulan):,} baris fakta dibersihkan")
        conn.commit()
    hari = datetime.now(timezone.utc).date()
    bulan_ini = hari.replace(day=1)
    sebelumnya = (bulan_ini - pd.Timedelta(days=1)).replace(day=1)
    for bulan in sorted({f"{sebelumnya:%Y%m}", f"{bulan_ini:%Y%m}", *berkas}):
        with conn.cursor() as cur:
            cur.execute("select exists (select 1 from raw_elt.load_batch where sumber = 'trips' and bulan = %s "
                        "and baris_load = baris_extract)", (bulan,))
            ada = cur.fetchone()[0]
        if ada:
            continue
        try:
            hasil = elt_batch(conn, bulan, say, berkas.get(bulan))
            say(f"Bulan {bulan}: {hasil.get('status', 'diproses')}")
        except Exception as e:
            say(f"Bulan {bulan} gagal (tercatat di elt.run_log): {type(e).__name__}")
            gagal.append(bulan)
    return gagal


def elt_backfill_stream(conn, paths, say=_say):
    """Muat ulang snapshot GBFS lama (CSV polling Drive) ke raw -> silver -> fact, satu kali.
    Isi CSV dimuat apa adanya sebagai objek JSON per stasiun (hanya stasiun JC/HB live)."""
    import json
    mulai = datetime.now(timezone.utc)
    try:
        with conn.cursor() as cur:
            cur.execute(transform.SQL_DIM_LIVE)
            cur.execute("select live_station_id from elt.dim_station where in_live_feed")
            live = {r[0] for r in cur.fetchall()}
        say(f"Extract: {len(paths)} file CSV, {len(live)} stasiun JC/HB dipertahankan")
        potong = []
        dilewati = []
        std = ["snapshot_time", "station_id", "num_bikes_available", "num_ebikes_available", "num_docks_available",
               "num_bikes_disabled", "num_docks_disabled", "is_installed", "is_renting", "is_returning",
               "last_reported"]
        for p in paths:
            try:
                bagian = pd.read_csv(p, dtype=str, chunksize=500_000)
                for ch in bagian:
                    ch.columns = [c.strip().replace("\\_", "_") for c in ch.columns]
                    if not {"station_id", "snapshot_time"} <= set(ch.columns):
                        if len(ch.columns) == len(std) and ch.columns[0].isdigit():   # file tanpa header
                            say(f"Header hilang, dipulihkan: {p}")
                            ch = pd.read_csv(p, dtype=str, header=None, names=std)
                            potong.append(ch[ch["station_id"].isin(live)])
                        else:
                            dilewati.append((p, list(ch.columns)[:6]))
                        break
                    potong.append(ch[ch["station_id"].isin(live)])
            except pd.errors.EmptyDataError:
                dilewati.append((p, "kosong"))
        for p, k in dilewati:
            say(f"DILEWATI {p}: kolom {k}")
        df = pd.concat(potong, ignore_index=True).drop_duplicates(["snapshot_time", "station_id"])
        say(f"Data berhasil diekstraksi: {len(df):,} status stasiun JC/HB (tanpa cleaning)")
        pakai = ["station_id", "num_bikes_available", "num_ebikes_available", "num_docks_available",
                 "num_bikes_disabled", "num_docks_disabled", "is_installed", "is_renting", "is_returning",
                 "last_reported"]
        pakai = [c for c in pakai if c in df.columns]
        df["_t"] = pd.to_numeric(df["snapshot_time"], errors="coerce")
        df = df.dropna(subset=["_t"]).sort_values("_t")
        batas_hapus = datetime.now(timezone.utc).timestamp() - 7 * 86400
        n_raw = n_fact = 0
        for _, ptg in df.groupby((df["_t"] // (7 * 86400)).astype(int)):   # potongan 7 hari: hemat storage
            t0, t1 = int(ptg["_t"].min()), int(ptg["_t"].max())
            b = load.buat_batch(conn, "gbfs_station_status", f"backfill {len(paths)} file", None, len(ptg))
            rows = ((b, i + 1, r[0], json.dumps({k: v for k, v in zip(pakai, r[1:]) if isinstance(v, str)}))
                    for i, r in enumerate(ptg[["snapshot_time"] + pakai].itertuples(index=False, name=None)))
            load._copy(conn, "gbfs_station_status", ["batch_id", "row_no", "snapshot_time", "payload"], rows)
            n = load._selesai(conn, b, "gbfs_station_status")
            if n != len(ptg):
                raise RuntimeError("Jumlah raw backfill tidak cocok dengan hasil ekstraksi")
            conn.commit()
            h = transform.transform_gbfs_potongan(conn, t0)
            conn.commit()
            n_raw += n; n_fact += h["fact_status"]
            say(f"Potongan {datetime.fromtimestamp(t0, timezone.utc):%Y-%m-%d} s.d. "
                f"{datetime.fromtimestamp(t1, timezone.utc):%Y-%m-%d}: raw {n:,}, silver baru "
                f"{h['status_clean_baru']:,}, fact {h['fact_status']:,}")
            if t1 < batas_hapus:     # retensi: raw dan silver lama dibuang setelah masuk fact (sisakan 2 jam untuk lag slot)
                with conn.cursor() as cur:
                    cur.execute("delete from raw_elt.gbfs_station_status where batch_id = %s", (b,))
                    cur.execute("delete from elt.gbfs_status_clean where snapshot_terakhir < to_timestamp(%s)",
                                (t1 - 7200,))
                conn.commit()
                conn.autocommit = True
                with conn.cursor() as cur:
                    cur.execute("vacuum raw_elt.gbfs_station_status")
                    cur.execute("vacuum elt.gbfs_status_clean")
                conn.autocommit = False
        h = {"fact_status": n_fact}
        n = n_raw
        _catat(conn, "elt_backfill_stream", mulai, "sukses", len(df), n, h["fact_status"], f"{len(paths)} file")
        conn.commit()
        return h
    except Exception as e:
        conn.rollback()
        _catat(conn, "elt_backfill_stream", mulai, "gagal", pesan=f"{type(e).__name__}: {e}"[:4000])
        conn.commit()
        raise


if __name__ == "__main__":
    perintah = sys.argv[1] if len(sys.argv) > 1 else "batch"
    conn = load.connect()
    try:
        if perintah == "batch":
            elt_batch(conn, sys.argv[2] if len(sys.argv) > 2 else "202610")
        elif perintah == "stream":
            elt_stream(conn, int(sys.argv[2]) if len(sys.argv) > 2 else KEEP_DAYS_STREAM)
        elif perintah == "backfill-stream":
            elt_backfill_stream(conn, sys.argv[2:])
        elif perintah == "harian":
            elt_cuaca(conn)
            gagal = elt_trip_bulan_baru(conn, masuk=True)
            mart.harian(conn)
            _say(f"Dashboard diperbarui, total trip {segarkan_dashboard(conn):,}")
            if gagal:
                sys.exit(f"Bulan gagal diproses: {gagal}")
        else:
            sys.exit(f"Perintah tidak dikenal: {perintah}")
    finally:
        conn.close()
