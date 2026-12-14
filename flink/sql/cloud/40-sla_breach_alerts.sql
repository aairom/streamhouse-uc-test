-- Confluent Cloud dialect. sla_breach_alerts: an append-only alert stream. One alert the first time an
-- order reaches HIGH and one when it first reaches BREACHED. First-row deduplication on the event-time
-- attribute is insert-only once the watermark passes, which is what an append-only alert topic needs.
-- The risk rule is the one in 20-order_state.sql (kept in sync by tests/test_cloud_sql.py).
CREATE OR ALTER MATERIALIZED TABLE sla_breach_alerts (
  order_id STRING NOT NULL,
  sku STRING,
  warehouse STRING,
  sla_risk STRING,
  risk_reason STRING,
  carrier STRING,
  promised_delivery_by TIMESTAMP_LTZ(3),
  detected_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY (order_id) INTO 3 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
)
START_MODE = FROM_BEGINNING
AS
WITH risk AS (
  SELECT
    order_id, sku, warehouse, carrier, promised_delivery_by, event_ts,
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
    END AS risk_reason
  FROM shipment_events
)
SELECT order_id, sku, warehouse, sla_risk, risk_reason, carrier, promised_delivery_by, event_ts AS detected_at
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id, sla_risk ORDER BY event_ts ASC) AS rn
  FROM risk
  WHERE sla_risk IN ('HIGH', 'BREACHED')
) WHERE rn = 1;
