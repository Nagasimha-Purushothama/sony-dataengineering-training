-- Databricks Lakeflow Declarative Pipelines SQL.
-- Bronze remains append-only and intentionally retains malformed business records
-- for investigation. Business quality enforcement happens in Silver.
-- Keep each file family in its own ingestion stream to avoid CSV schema inference
-- mixing unrelated files in the same directory.
CREATE OR REFRESH STREAMING TABLE o2c.bronze.orders AS
SELECT *, _metadata.file_path AS _source_file,
       _metadata.file_modification_time AS _source_modified_at,
       current_timestamp() AS _ingested_at
FROM STREAM(read_files('/Volumes/o2c/landing/managedvolume/orders_*.csv',
                       format => 'csv', header => 'true'));

CREATE OR REFRESH STREAMING TABLE o2c.bronze.items AS
SELECT *, _metadata.file_path AS _source_file,
       _metadata.file_modification_time AS _source_modified_at,
       current_timestamp() AS _ingested_at
FROM STREAM(read_files('/Volumes/o2c/landing/managedvolume/items_*.csv',
                       format => 'csv', header => 'true'));

CREATE OR REFRESH STREAMING TABLE o2c.bronze.payments AS
SELECT *, _metadata.file_path AS _source_file,
       _metadata.file_modification_time AS _source_modified_at,
       current_timestamp() AS _ingested_at
FROM STREAM(read_files('/Volumes/o2c/landing/managedvolume/payments_*.csv',
                       format => 'csv', header => 'true'));
