-- Confluent Cloud dialect. Raw topic `shipment_events`: the lifecycle events of a shipment (one shipment
-- per order), keyed by shipment_id so all events of a shipment stay in order on one partition. Every event
-- is a fact, so the table is append-only.
CREATE TABLE IF NOT EXISTS shipment_events (
  shipment_id STRING NOT NULL,
  order_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  sku STRING NOT NULL,
  qty INT NOT NULL,
  warehouse STRING NOT NULL,
  carrier STRING NOT NULL,
  status STRING NOT NULL,
  estimated_delivery TIMESTAMP_LTZ(3),
  order_ts TIMESTAMP_LTZ(3) NOT NULL,
  promised_delivery_by TIMESTAMP_LTZ(3) NOT NULL,
  event_ts TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) DISTRIBUTED BY (shipment_id) INTO 3 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
