-- Confluent Cloud dialect. Raw topic `orders`: one event per customer order (append-only, keyed by order_id).
-- The Avro value schema is registered by this statement; the cloud datagen publishes against it.
-- Timestamps are TIMESTAMP_LTZ(3), which Confluent Cloud writes as Avro timestamp-millis.
CREATE TABLE IF NOT EXISTS orders (
  order_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  sku STRING NOT NULL,
  warehouse STRING NOT NULL,
  qty INT NOT NULL,
  channel STRING NOT NULL,
  unit_price DOUBLE NOT NULL,
  order_ts TIMESTAMP_LTZ(3) NOT NULL,
  promised_ship_by TIMESTAMP_LTZ(3) NOT NULL,
  promised_delivery_by TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR order_ts AS order_ts - INTERVAL '5' SECOND
) DISTRIBUTED BY (order_id) INTO 3 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
