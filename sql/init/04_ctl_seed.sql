-- One row per source object. Priority: dimensions (10) before facts (20),
-- then files (30) and the external API (40).
INSERT INTO ctl.ingest_config
    (source_name, source_type, source_object, load_type, watermark_column, primary_key,
     file_format, target_path, contract_file, priority, extra)
VALUES
    ('oltp_dark_stores', 'postgres', 'oltp.dark_stores', 'incremental', 'updated_at', 'store_id',
     'parquet', 'bronze/oltp/dark_stores', 'contracts/dark_stores.yml', 10, '{}'),
    ('oltp_products',    'postgres', 'oltp.products',    'incremental', 'updated_at', 'product_id',
     'parquet', 'bronze/oltp/products',    'contracts/products.yml',    10, '{}'),
    ('oltp_customers',   'postgres', 'oltp.customers',   'incremental', 'updated_at', 'customer_id',
     'parquet', 'bronze/oltp/customers',   'contracts/customers.yml',   10, '{}'),
    ('oltp_riders',      'postgres', 'oltp.riders',      'incremental', 'updated_at', 'rider_id',
     'parquet', 'bronze/oltp/riders',      'contracts/riders.yml',      10, '{}'),
    ('oltp_orders',      'postgres', 'oltp.orders',      'incremental', 'updated_at', 'order_id',
     'parquet', 'bronze/oltp/orders',      'contracts/orders.yml',      20, '{}'),
    ('oltp_order_items', 'postgres', 'oltp.order_items', 'incremental', 'updated_at', 'order_item_id',
     'parquet', 'bronze/oltp/order_items', 'contracts/order_items.yml', 20, '{}'),
    ('app_order_events', 's3_files', 'landing/events/',  'incremental', '_object_key', 'event_id',
     'jsonl',   'bronze/app/order_events', 'contracts/order_events.yml', 30, '{"glob": "*.jsonl"}'),
    ('store_inventory',  's3_files', 'landing/inventory/', 'snapshot',  '_object_key', 'store_id,product_id,snapshot_date',
     'csv',     'bronze/stores/inventory', 'contracts/inventory_daily.yml', 30, '{"glob": "*.csv"}'),
    ('weather_hourly',   'http_api', 'open-meteo',       'incremental', 'date',        'city,observed_hour_utc',
     'json',    'bronze/external/weather', 'contracts/weather_hourly.yml', 40,
     '{"cities": {"Mumbai": [19.0760, 72.8777], "Pune": [18.5204, 73.8567],
                  "Bengaluru": [12.9716, 77.5946], "Delhi": [28.6139, 77.2090]},
       "lookback_days": 2}')
ON CONFLICT (source_name) DO NOTHING;
