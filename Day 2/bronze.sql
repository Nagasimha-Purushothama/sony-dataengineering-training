CREATE OR REFRESH STREAMING TABLE o2c.bronze.orders AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM(read_files('/Volumes/o2c/landing/managedvolume', FORMAT => 'csv', HEADER => 'true'))
WHERE _metadata.file_name LIKE 'orders_%.csv';
 
CREATE OR REFRESH STREAMING TABLE o2c.bronze.items AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM(read_files('/Volumes/o2c/landing/managedvolume', FORMAT => 'csv', HEADER => 'true'))
WHERE _metadata.file_name LIKE 'items_%.csv';
 
CREATE OR REFRESH STREAMING TABLE o2c.bronze.payments AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM(read_files('/Volumes/o2c/landing/managedvolume', FORMAT => 'csv', HEADER => 'true'))
WHERE _metadata.file_name LIKE 'payments_%.csv';