"""Penjadwal ELT di dalam runner GitHub Actions (pola sama dengan etl/loop.py).

Satu run workflow `elt-loop.yml` menjalankan ELT streaming (snapshot GBFS) tiap 10 menit
selama ~5,7 jam, menjalankan job harian (cuaca, bulan trip baru) sekali sehari setelah
06.00 UTC, lalu memicu run berikutnya.

    python -m elt.loop --menit 340
"""
import argparse
import datetime as dt
import time

from . import load, mart, run_elt

INTERVAL_DETIK = 600


def perlu_harian(conn, sekarang):
    batas = sekarang.replace(hour=6, minute=0, second=0, microsecond=0)
    if sekarang < batas:
        batas -= dt.timedelta(days=1)
    n = load.query_df(conn, "select count(*) as n from elt.run_log "
                            "where job = 'elt_cuaca' and mulai >= %s", (batas,))["n"].iloc[0]
    return n == 0


def satu_putaran():
    mulai_putaran = time.time()
    conn = load.connect()
    try:
        try:
            run_elt.elt_stream(conn)
        except Exception as e:
            print(f"[elt-loop] stream gagal (tercatat di elt.run_log): {type(e).__name__}")
        if perlu_harian(conn, dt.datetime.now(dt.timezone.utc)):
            for fn in (run_elt.elt_cuaca, run_elt.elt_trip_bulan_baru, mart.harian):
                try:
                    fn(conn)
                except Exception as e:
                    conn.rollback()
                    print(f"[elt-loop] {fn.__name__} gagal: {type(e).__name__}")
        # tiap 30 menit (setiap putaran ke-3): segarkan ringkasan dashboard; lewati jika putaran sudah lambat.
        # Looker memakai cache 15 menit, jadi refresh lebih sering tidak banyak gunanya dan membebani database gratis.
        if int(time.time() // INTERVAL_DETIK) % 3 == 0 and time.time() - mulai_putaran < 360:
            try:
                with conn.cursor() as cur:
                    cur.execute("select dash.refresh_all()")
                conn.commit()
            except Exception as e:
                conn.rollback()
                print(f"[loop] refresh dashboard gagal: {type(e).__name__}")
    finally:
        conn.close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--menit", type=int, default=340)
    akhir = time.time() + p.parse_args().menit * 60
    while True:
        try:
            satu_putaran()
        except Exception as e:
            print(f"[elt-loop] putaran gagal: {type(e).__name__}: {e}")
        berikut = (time.time() // INTERVAL_DETIK + 1) * INTERVAL_DETIK
        if berikut > akhir:
            break
        time.sleep(max(0, berikut - time.time()))


if __name__ == "__main__":
    main()
