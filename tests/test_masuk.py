"""Uji unit folder data/masuk/: pengenalan nama file, kelengkapan kolom, dan tanda isi file."""
import pytest

from etl import extract

KEPALA = ",".join(sorted(extract.KOLOM_TRIP))


@pytest.fixture
def masuk(tmp_path, monkeypatch):
    monkeypatch.setattr(extract, "MASUK_DIR", tmp_path)
    return tmp_path


def test_folder_kosong(masuk):
    assert extract.berkas_masuk() == {}


def test_bulan_dari_nama_dan_tanda_berubah_bila_isi_diganti(masuk):
    f = masuk / "JC-202701-citibike-tripdata.csv"
    f.write_text(KEPALA + "\n")
    jalur, tanda = extract.berkas_masuk()["202701"]
    assert jalur == f and tanda.startswith("masuk/JC-202701-citibike-tripdata.csv#")
    f.write_text(KEPALA + "\n" + "," * (len(extract.KOLOM_TRIP) - 1) + "\n")
    assert extract.berkas_masuk()["202701"][1] != tanda


@pytest.mark.parametrize("nama, isi", [("trip januari.csv", KEPALA), ("JC-202713-citibike-tripdata.csv", KEPALA),
                                       ("JC-202701-citibike-tripdata.csv", KEPALA.replace(",", ";"))])
def test_file_salah_ditolak(masuk, nama, isi):
    (masuk / nama).write_text(isi + "\n")
    with pytest.raises(ValueError):
        extract.berkas_masuk()
