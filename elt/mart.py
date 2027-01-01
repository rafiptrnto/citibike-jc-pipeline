"""TRANSFORM lanjutan ELT: raw -> staging -> mart, seluruhnya SQL di dalam PostgreSQL (berkas sql/elt/*.sql).

Python hanya menjalankan berkas berurutan dan mencatat durasinya di meta.transform_log.
    01_staging_clean, 02_join   : per bulan trip
    04_mart_aggregates          : agregat harian (LAG, moving average)
    05_validasi, 06_meta_load   : enam aturan validasi dan metadata load
Berkas 00 (DDL) dan 03 (view fitur) dijalankan lewat `python -m elt.mart --siapkan`.
"""
import argparse
import time
from pathlib import Path

SQL = Path(__file__).resolve().parent.parent / "sql" / "elt"

# koreksi cuaca (arsip menggantikan prakiraan) diteruskan ke fakta; hanya baris yang nilainya berubah yang ditulis
SQL_CUACA_FAKTA = """
update elt.fact_station_30min f set suhu_c = w.suhu_c, hujan_mm = w.hujan_mm, angin_kmh = w.angin_kmh, loaded_at = now()
from elt.weather_hourly w
where w.hour_ts = date_trunc('hour', f.waktu) and f.waktu >= (now() at time zone 'America/New_York') - make_interval(days => %(hari)s)
  and (f.suhu_c, f.hujan_mm, f.angin_kmh) is distinct from (w.suhu_c, w.hujan_mm, w.angin_kmh)
"""


def jalankan_berkas(conn, nama, params=None):
    t0 = time.time()
    with conn.cursor() as cur:
        cur.execute((SQL / nama).read_text(encoding="utf-8"), params)
        n = cur.rowcount
        cur.execute("insert into meta.transform_log (skrip, durasi_detik, baris, status) values (%s,%s,%s,'SUCCESS')",
                    (nama + (f" [{params['bulan']}]" if params else ""), time.time() - t0, n))
    return n


def perbarui_cuaca_fakta(conn, hari=15):
    with conn.cursor() as cur:
        cur.execute(SQL_CUACA_FAKTA, {"hari": hari})
        return cur.rowcount


def proses_bulan(conn, bulan):
    # tabel yang baru diisi belum punya statistik; tanpa ANALYZE planner bisa memilih nested loop yang sangat lambat
    with conn.cursor() as cur:
        cur.execute("analyze raw_elt.trips; analyze elt.trips_clean")
    jalankan_berkas(conn, "01_staging_clean.sql", {"bulan": bulan})
    with conn.cursor() as cur:
        cur.execute("analyze staging.trips")
    return jalankan_berkas(conn, "02_join.sql", {"bulan": bulan})


def bulan_belum_diproses(conn):
    with conn.cursor() as cur:
        cur.execute("""select distinct t.bulan from elt.trips_clean t
                       join raw_elt.load_batch b on b.batch_id = t.source_batch_id
                       where b.source_file not like 'DEMO:%'          -- data dummy demo tidak masuk staging/mart
                         and not exists (select 1 from staging.trips s where s.bulan = t.bulan) order by 1""")
        return [r[0] for r in cur.fetchall()]


def harian(conn, hari_cuaca=15, say=print):
    """Dipanggil sekali sehari setelah cuaca dan trip bulan baru dimuat. Setiap langkah di-commit sendiri."""
    n = perbarui_cuaca_fakta(conn, hari_cuaca)
    conn.commit()
    say(f"[mart] cuaca dikoreksi pada {n:,} baris fakta")
    for bulan in bulan_belum_diproses(conn):
        say(f"[mart] {bulan}: {proses_bulan(conn, bulan):,} slot berfitur")
        conn.commit()
    for nama in ("04_mart_aggregates.sql", "05_validasi.sql", "06_meta_load.sql"):
        jalankan_berkas(conn, nama)
        conn.commit()
    with conn.cursor() as cur:
        cur.execute("select aturan, pelanggaran, hasil from meta.validasi where dicek_pada = (select max(dicek_pada) from meta.validasi)")
        hasil = cur.fetchall()
    say(f"[mart] validasi: {sum(h[2] == 'PASS' for h in hasil)}/{len(hasil)} PASS; gagal: {[h[:2] for h in hasil if h[2] != 'PASS'] or '-'}")
    return hasil


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--siapkan", action="store_true", help="buat schema staging/mart/meta, kolom audit, dan view fitur")
    ap.add_argument("--hari-cuaca", type=int, default=15)
    a = ap.parse_args()
    from .load import connect
    c = connect()
    try:
        if a.siapkan:
            with c.cursor() as k:
                for f in ("00_ddl_staging_mart_meta.sql", "00b_isi_audit.sql", "03_features.sql"):
                    k.execute((SQL / f).read_text(encoding="utf-8"))
                    c.commit()
        with c.cursor() as k:
            k.execute("select exists (select 1 from elt.trips_clean)")
            ada_data = k.fetchone()[0]
        if ada_data:
            harian(c, a.hari_cuaca)
        else:
            print("[mart] skema siap; belum ada data trip, langkah harian dilewati")
    finally:
        c.close()
