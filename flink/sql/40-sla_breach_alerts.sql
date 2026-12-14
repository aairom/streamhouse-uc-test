-- sla_breach_alerts: an append-only alert stream. One alert the first time an order reaches HIGH and one
-- when it first reaches BREACHED (event-time deduplication keeps only the first row per order and level).
SET 'pipeline.name' = 'streamhouse-sla-breach-alerts';

INSERT INTO sink_sla_breach_alerts
SELECT order_id, sku, warehouse, sla_risk, risk_reason, carrier, promised_delivery_by,
       CAST(event_ts AS TIMESTAMP(3))
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id, sla_risk ORDER BY event_ts ASC) AS rn
  FROM v_shipment_risk
  WHERE sla_risk IN ('HIGH', 'BREACHED')
) WHERE rn = 1;
