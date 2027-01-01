"""Konfigurasi pipeline ETL Citi Bike Jersey City.

Semua nilai yang bisa berubah dikumpulkan di sini supaya modul lain tidak
menyimpan angka atau URL sendiri.
"""
import os

# Koneksi target (Supabase ETL). Diisi lewat GitHub Secret / variabel lingkungan,
# tidak pernah ditulis di kode.
DATABASE_URL = os.environ.get("DATABASE_URL", "")

# Zona waktu seluruh data (Jersey City)
TZ = "America/New_York"
SLOT = "30min"

# Rule 1: hanya stasiun Jersey City dan Hoboken
PREFIX_WILAYAH = {"JC": "Jersey City", "HB": "Hoboken"}

# Sumber batch: trip data bulanan Citi Bike Jersey City
S3_BASE = "https://s3.amazonaws.com/tripdata"
BULAN_AWAL = os.environ.get("BULAN_AWAL", "202607")  # bulan trip pertama yang dimuat; bawaan Juli 2026

# Sumber streaming: GBFS Citi Bike
GBFS_DISCOVERY = "https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json"
HTTP_HEADERS = {"User-Agent": "bigdata-course-project/etl (Telkom University)"}

# Sumber cuaca: Open-Meteo, titik pusat Jersey City
LAT, LON = 40.7178, -74.0431
WEATHER_VARS = "temperature_2m,precipitation,wind_speed_10m"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_LAG_DAYS = 7  # arsip Open-Meteo baru lengkap beberapa hari kemudian
CUACA_ULANG_HARI = 10  # job harian memperbarui cuaca 10 hari terakhir

# Rule 5: batas durasi perjalanan yang dianggap wajar
DURASI_MIN_DETIK = 60
DURASI_MAX_DETIK = 24 * 3600

# Uji kualitas: data streaming dianggap segar jika snapshot terakhir < 40 menit
BATAS_SEGAR_MENIT = 40

GITHUB_RUN_ID = os.environ.get("GITHUB_RUN_ID")

# Normalisasi min-max (Bagian I tugas besar): batas tetap, ditetapkan dari rentang data Juli-Desember 2026
# (suhu -0.4..40.7 C, angin 0..36.1 km/jam, hujan 0..15 mm, trip keluar 0..39 per slot) lalu dibulatkan
# ke batas yang masuk akal. Nilai di luar batas dipotong ke 0 atau 1, sehingga baris baru tetap konsisten.
NORM_RANGE = {"suhu_c": (-5.0, 45.0), "angin_kmh": (0.0, 60.0), "hujan_mm": (0.0, 30.0),
              "trips_keluar": (0.0, 40.0)}

# Outlier durasi trip: pagar atas IQR = Q3 + K * IQR (K = 1,5), nilai di atasnya dipotong (winsorizing)
IQR_K = 1.5

# Kelompok waktu dalam sehari (jam awal slot, lokal): batas atas eksklusif -> nama, kode encoding ordinal
KATEGORI_WAKTU = [(6, "dini_hari", 0), (12, "pagi", 1), (16, "siang", 2), (20, "sore", 3), (24, "malam", 4)]
JAM_SIBUK = [(7, 10), (16, 20)]   # hari kerja
WILAYAH_KODE = {"Jersey City": 0, "Hoboken": 1}
