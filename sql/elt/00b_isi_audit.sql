-- Sekali jalan: isi kolom audit baris raw lama dari catatan batch-nya. Isi data mentah tidak disentuh.
update raw_elt.trips r set _loaded_at = b.loaded_at, _source_file = b.source_file from raw_elt.load_batch b where b.batch_id = r.batch_id and r._source_file is null;
update raw_elt.gbfs_station_information r set _loaded_at = b.loaded_at, _source_file = b.source_file from raw_elt.load_batch b where b.batch_id = r.batch_id and r._source_file is null;
update raw_elt.gbfs_station_status r set _loaded_at = b.loaded_at, _source_file = b.source_file from raw_elt.load_batch b where b.batch_id = r.batch_id and r._source_file is null;
update raw_elt.weather r set _loaded_at = b.loaded_at, _source_file = b.source_file from raw_elt.load_batch b where b.batch_id = r.batch_id and r._source_file is null;
