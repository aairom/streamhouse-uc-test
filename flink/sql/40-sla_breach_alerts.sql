-- sla_breach_alerts: an append-only alert stream. One alert the first time an order reaches HIGH and one
-- when it first reaches BREACHED. First-row deduplication on processing time is insert-only (on event time
-- Flink may retract a first row when late data arrives), which is what an append-only alert topic needs.
SET 'pipeline.name' = 'streamhouse-sla-breach-alerts';

INSERT INTO sink_sla_breach_alerts
SELECT order_id, sku, warehouse, sla_risk, risk_reason, carrier, promised_delivery_by,
       CAST(event_ts AS TIMESTAMP(3))
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id, sla_risk ORDER BY proc ASC) AS rn
  FROM v_shipment_risk
  WHERE sla_risk IN ('HIGH', 'BREACHED')
) WHERE rn = 1;
