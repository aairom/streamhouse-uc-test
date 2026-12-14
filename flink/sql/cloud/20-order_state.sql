-- Confluent Cloud dialect. order_state: one continuously updated row per order. A MATERIALIZED TABLE owns
-- both the table (a compacted Kafka topic with an Avro schema) and its continuous query, and
-- CREATE OR ALTER evolves it in place, so Lightning Tables and Tableflow keep reading the same topic.
-- Same logic as flink/sql/10-views.sql + 20-order_state.sql: each shipment event is enriched with the stock
-- at the moment of the event (event-time temporal join), then classified against the delivery promise.
CREATE OR ALTER MATERIALIZED TABLE order_state (
  order_id STRING NOT NULL,
  customer_id STRING,
  sku STRING,
  warehouse STRING,
  qty INT,
  order_ts TIMESTAMP_LTZ(3),
  promised_delivery_by TIMESTAMP_LTZ(3),
  fulfilment_status STRING,
  carrier STRING,
  estimated_delivery TIMESTAMP_LTZ(3),
  stock_available INT,
  sla_risk STRING,
  risk_reason STRING,
  as_of TIMESTAMP_LTZ(3),
  PRIMARY KEY (order_id) NOT ENFORCED
) DISTRIBUTED BY (order_id) INTO 3 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'key.format' = 'raw',
  'kafka.cleanup-policy' = 'compact',
  'value.format' = 'avro-registry'
)
START_MODE = FROM_BEGINNING
AS
WITH ctx AS (
  SELECT
    s.order_id, s.customer_id, s.sku, s.warehouse, s.qty, s.order_ts, s.promised_delivery_by,
    s.status, s.carrier, s.estimated_delivery, s.event_ts,
    CAST(i.on_hand - i.reserved AS INT) AS stock_available
  FROM shipment_events AS s
  LEFT JOIN inventory_levels FOR SYSTEM_TIME AS OF s.event_ts AS i
    ON i.inventory_key = CONCAT(s.sku, '|', s.warehouse)
)
SELECT
  order_id, customer_id, sku, warehouse, qty, order_ts, promised_delivery_by,
  status AS fulfilment_status, carrier, estimated_delivery, stock_available,
  CASE
    WHEN status = 'DELIVERED' AND event_ts > promised_delivery_by THEN 'BREACHED'
    WHEN status = 'DELIVERED' THEN 'OK'
    WHEN event_ts > promised_delivery_by THEN 'BREACHED'
    WHEN status = 'BACKORDERED' THEN 'HIGH'
    WHEN estimated_delivery > promised_delivery_by - INTERVAL '6' HOUR THEN 'HIGH'
    ELSE 'OK'
  END AS sla_risk,
  CASE
    WHEN status = 'DELIVERED' AND event_ts > promised_delivery_by THEN 'LATE_DELIVERY'
    WHEN status = 'DELIVERED' THEN CAST(NULL AS STRING)
    WHEN event_ts > promised_delivery_by THEN 'PROMISE_PASSED'
    WHEN status = 'BACKORDERED' THEN 'STOCK_SHORTAGE'
    WHEN estimated_delivery > promised_delivery_by - INTERVAL '6' HOUR THEN 'CARRIER_DELAY'
    ELSE CAST(NULL AS STRING)
  END AS risk_reason,
  event_ts AS as_of
FROM ctx;
