-- order_state: one continuously updated row per order (fulfilment status + SLA risk + stock context).
--   1. v_latest_shipment keeps the newest shipment event per order (event-time deduplication).
--   2. Orders are enriched with the stock that was available when the order was placed, using an
--      event-time temporal join against the versioned inventory table (no fan-out on stock updates).
--   3. The enriched order is left-joined with the latest shipment state.
SET 'pipeline.name' = 'streamhouse-order-state';

CREATE TEMPORARY VIEW v_latest_shipment AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY event_ts DESC) AS rn
  FROM v_shipment_risk
) WHERE rn = 1;

CREATE TEMPORARY VIEW v_order_stock AS
SELECT o.*, i.on_hand - i.reserved AS stock_available
FROM log_orders AS o
LEFT JOIN src_inventory FOR SYSTEM_TIME AS OF o.order_ts AS i
  ON i.inventory_key = CONCAT(o.sku, '|', o.warehouse);

INSERT INTO sink_order_state
SELECT
  o.order_id,
  o.customer_id,
  o.sku,
  o.warehouse,
  o.qty,
  CAST(o.order_ts AS TIMESTAMP(3)),
  o.promised_delivery_by,
  COALESCE(s.status, 'NEW'),
  s.carrier,
  s.estimated_delivery,
  CAST(o.stock_available AS INT),
  COALESCE(s.sla_risk, 'OK'),
  s.risk_reason,
  CAST(COALESCE(s.event_ts, o.order_ts) AS TIMESTAMP(3))
FROM v_order_stock AS o
LEFT JOIN v_latest_shipment AS s ON s.order_id = o.order_id;
