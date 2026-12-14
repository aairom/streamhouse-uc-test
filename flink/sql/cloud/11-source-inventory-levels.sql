-- Confluent Cloud dialect. Raw topic `inventory_levels`: a new version of the row on every stock change
-- (upsert, keyed by "sku|warehouse"). The primary key plus the watermark make it a versioned table, which
-- is what the event-time temporal join in 20-order_state.sql needs.
CREATE TABLE IF NOT EXISTS inventory_levels (
  inventory_key STRING NOT NULL,
  sku STRING NOT NULL,
  warehouse STRING NOT NULL,
  on_hand INT NOT NULL,
  reserved INT NOT NULL,
  as_of TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (inventory_key) NOT ENFORCED,
  WATERMARK FOR as_of AS as_of - INTERVAL '5' SECOND
) DISTRIBUTED BY (inventory_key) INTO 3 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
