"""Menghapus semua jejak data dummy dari warehouse ETL dan/atau ELT, lalu refresh dashboard.

  python -m demo.bersihkan_demo --etl | --elt
Aman dijalankan berulang. Hanya menyentuh data trip Januari 2027 (bulan peragaan): baris yang punya data streaming
dikosongkan lagi kolom trip-nya, baris yang hanya berasal dari file dummy dihapus. Bila file Januari yang asli
sudah dimuat, skrip berhenti tanpa mengubah apa pun.
"""
import argparse

BULAN, AWAL, AKHIR = "202701", "2027-01-01", "2027-02-01"
RENTANG = f"waktu >= '{AWAL}' and waktu < '{AKHIR}' and trips_keluar is not null"
KOLOM_TRIP_ETL = ("trips_keluar = null, trips_masuk = null, net_flow_trip = null, trips_total = null, "
                  "trips_keluar_norm = null, durasi_rata2_menit = null, trips_member = null, "
                  "trips_ebike = null, trips_outlier = null")
SQL = {
    "etl": [
        f"delete from public.fact_station_30min where {RENTANG} and n_snapshot is null",
        f"update public.fact_station_30min set {KOLOM_TRIP_ETL} where {RENTANG}",
        "delete from public.etl_batch_loaded where file_name like 'DEMO-%'",
        "delete from public.etl_log_run where job = 'demo_trips'",
    ],
    "elt": [
        f"delete from elt.trips_clean where bulan = '{BULAN}'",
        "delete from raw_elt.trips where batch_id in (select batch_id from raw_elt.load_batch where source_file like 'DEMO:%')",
        "delete from raw_elt.load_batch where source_file like 'DEMO:%'",
        f"delete from elt.fact_station_30min where {RENTANG} and n_snapshot is null",
        f"update elt.fact_station_30min set trips_keluar = null, trips_masuk = null, net_flow_trip = null where {RENTANG}",
        f"delete from elt.transform_log where bulan = '{BULAN}'",
        "delete from elt.run_log where job = 'demo_trips'",
    ],
}
ASLI = {
    "etl": f"select count(*) from public.etl_batch_loaded where bulan = '{BULAN}' and file_name not like 'DEMO-%'",
    "elt": f"select count(*) from raw_elt.load_batch where sumber = 'trips' and bulan = '{BULAN}' and source_file not like 'DEMO:%'",
}


def hapus_dummy(conn, jalur):
    """Menjalankan penghapusan tanpa commit. Mengembalikan jumlah baris yang tersentuh."""
    n = 0
    with conn.cursor() as cur:
        cur.execute(ASLI[jalur])
        if cur.fetchone()[0]:
            raise SystemExit(f"File trip {BULAN} yang asli sudah dimuat; peragaan dihentikan agar data asli tidak terhapus.")
        for q in SQL[jalur]:
            cur.execute(q)
            n += cur.rowcount
    return n


def total_trip(conn):
    with conn.cursor() as cur:
        cur.execute("select total_trip from dash.v_kpi")
        return int(cur.fetchone()[0])


def jalankan(jalur):
    from etl import load
    conn = load.connect()
    try:
        sebelum = total_trip(conn)
        n = hapus_dummy(conn, jalur)
        with conn.cursor() as cur:
            cur.execute("select dash.refresh_all()")
        sesudah = total_trip(conn)
        conn.commit()
        print(f"[{jalur.upper()}] {n} baris dibersihkan; total trip di dashboard {sebelum:,} -> {sesudah:,}")
    finally:
        conn.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--etl", action="store_true")
    g.add_argument("--elt", action="store_true")
    jalankan("etl" if ap.parse_args().etl else "elt")
