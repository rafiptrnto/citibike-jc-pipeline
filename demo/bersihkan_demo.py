"""Menghapus semua jejak data dummy demo dari warehouse ETL dan/atau ELT, lalu refresh dashboard.

  python -m demo.bersihkan_demo --etl | --elt
Aman dijalankan berulang. Hanya menyentuh baris demo: trip 1-14 Des 2026 pada slot yang punya data
streaming (kolom trip dikosongkan lagi) dan baris khusus demo (tanpa snapshot) dihapus.
"""
import argparse

AWAL, AKHIR = "2026-12-01", "2026-12-15"
KOLOM_TRIP_ETL = ("trips_keluar = null, trips_masuk = null, net_flow_trip = null, trips_total = null, "
                  "trips_keluar_norm = null, durasi_rata2_menit = null, trips_member = null, "
                  "trips_ebike = null, trips_outlier = null")
SQL_ETL = [
    f"delete from public.fact_station_30min where waktu >= '{AWAL}' and waktu < '{AKHIR}' and n_snapshot is null and trips_keluar is not null",
    f"update public.fact_station_30min set {KOLOM_TRIP_ETL} where waktu >= '{AWAL}' and waktu < '{AKHIR}' and trips_keluar is not null",
    "delete from public.etl_batch_loaded where file_name like 'DEMO-%'",
    "delete from public.etl_log_run where job = 'demo_trips'",
]
SQL_ELT = [
    "delete from elt.trips_clean where bulan = '202612' and source_batch_id in (select batch_id from raw_elt.load_batch where source_file like 'DEMO:%')",
    "delete from raw_elt.trips where batch_id in (select batch_id from raw_elt.load_batch where source_file like 'DEMO:%')",
    "delete from raw_elt.load_batch where source_file like 'DEMO:%'",
    f"delete from elt.fact_station_30min where waktu >= '{AWAL}' and waktu < '{AKHIR}' and n_snapshot is null and trips_keluar is not null",
    f"update elt.fact_station_30min set trips_keluar = null, trips_masuk = null, net_flow_trip = null where waktu >= '{AWAL}' and waktu < '{AKHIR}' and trips_keluar is not null",
    "delete from elt.run_log where job = 'demo_trips'",
]


def jalankan(sqls):
    from etl import load
    conn = load.connect()
    try:
        with conn.cursor() as cur:
            for q in sqls:
                cur.execute(q)
                print(f"{cur.rowcount:>8}  {q[:90]}")
            cur.execute("select dash.refresh_all()")
        conn.commit()
        print("Bersih. Dashboard di-refresh.")
    finally:
        conn.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--etl", action="store_true")
    g.add_argument("--elt", action="store_true")
    a = ap.parse_args()
    jalankan(SQL_ETL if a.etl else SQL_ELT)
