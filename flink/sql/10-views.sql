-- Shared prelude: runs before every job. Tables (log_orders, src_inventory, log_shipments, sink_*) are
-- generated from the topic contract by streamhouse_retail/flink_sql.py.
--
-- v_shipment_ctx: every shipment event enriched with the stock available at the moment of the event
-- (event-time temporal join against the versioned inventory table, so there is no fan-out when stock
-- changes). The temporal join must be the innermost view: Flink 1.20 cannot plan it on top of a view.
CREATE TEMPORARY VIEW v_shipment_ctx AS
SELECT
  s.shipment_id, s.order_id, s.customer_id, s.sku, s.qty, s.warehouse, s.carrier, s.status,
  s.estimated_delivery, s.order_ts, s.promised_delivery_by, s.event_ts, s.proc,
  CAST(i.on_hand - i.reserved AS INT) AS stock_available
FROM log_shipments AS s
LEFT JOIN src_inventory FOR SYSTEM_TIME AS OF s.event_ts AS i
  ON i.inventory_key = CONCAT(s.sku, '|', s.warehouse);

-- v_shipment_risk: the SLA risk rule, defined once. The event carries the order's delivery promise, so the
-- rule needs nothing else.
--   BREACHED  delivered after the promise, or any event dated after the promise while undelivered
--   HIGH      backordered (no stock), or the carrier's estimate is within 6 hours of the promise
--   OK        everything else
CREATE TEMPORARY VIEW v_shipment_risk AS
SELECT
  x.*,
  CASE
    WHEN x.status = 'DELIVERED' AND x.event_ts > x.promised_delivery_by THEN 'BREACHED'
    WHEN x.status = 'DELIVERED' THEN 'OK'
    WHEN x.event_ts > x.promised_delivery_by THEN 'BREACHED'
    WHEN x.status = 'BACKORDERED' THEN 'HIGH'
    WHEN x.estimated_delivery > x.promised_delivery_by - INTERVAL '6' HOUR THEN 'HIGH'
    ELSE 'OK'
  END AS sla_risk,
  CASE
    WHEN x.status = 'DELIVERED' AND x.event_ts > x.promised_delivery_by THEN 'LATE_DELIVERY'
    WHEN x.status = 'DELIVERED' THEN CAST(NULL AS STRING)
    WHEN x.event_ts > x.promised_delivery_by THEN 'PROMISE_PASSED'
    WHEN x.status = 'BACKORDERED' THEN 'STOCK_SHORTAGE'
    WHEN x.estimated_delivery > x.promised_delivery_by - INTERVAL '6' HOUR THEN 'CARRIER_DELAY'
    ELSE CAST(NULL AS STRING)
  END AS risk_reason
FROM v_shipment_ctx AS x;
