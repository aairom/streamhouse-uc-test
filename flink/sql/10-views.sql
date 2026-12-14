-- Shared prelude: runs before every job. Tables (log_orders, src_inventory, log_shipments, sink_*) are
-- generated from the topic contract by streamhouse_retail/flink_sql.py.
--
-- v_shipment_risk: the SLA risk rule, defined once. It needs only the shipment event itself, because the
-- event carries the order's delivery promise.
--   BREACHED  delivered after the promise, or any event dated after the promise while undelivered
--   HIGH      backordered (no stock), or the carrier's estimate is within 6 hours of the promise
--   OK        everything else
CREATE TEMPORARY VIEW v_shipment_risk AS
SELECT
  s.*,
  CASE
    WHEN s.status = 'DELIVERED' AND s.event_ts > s.promised_delivery_by THEN 'BREACHED'
    WHEN s.status = 'DELIVERED' THEN 'OK'
    WHEN s.event_ts > s.promised_delivery_by THEN 'BREACHED'
    WHEN s.status = 'BACKORDERED' THEN 'HIGH'
    WHEN s.estimated_delivery > s.promised_delivery_by - INTERVAL '6' HOUR THEN 'HIGH'
    ELSE 'OK'
  END AS sla_risk,
  CASE
    WHEN s.status = 'DELIVERED' AND s.event_ts > s.promised_delivery_by THEN 'LATE_DELIVERY'
    WHEN s.status = 'DELIVERED' THEN CAST(NULL AS STRING)
    WHEN s.event_ts > s.promised_delivery_by THEN 'PROMISE_PASSED'
    WHEN s.status = 'BACKORDERED' THEN 'STOCK_SHORTAGE'
    WHEN s.estimated_delivery > s.promised_delivery_by - INTERVAL '6' HOUR THEN 'CARRIER_DELAY'
    ELSE CAST(NULL AS STRING)
  END AS risk_reason
FROM log_shipments AS s
