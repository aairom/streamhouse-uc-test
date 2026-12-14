-- order_state: one continuously updated row per order (fulfilment status, SLA risk and stock context).
-- Every shipment event already carries the order context, so each event becomes a new version of the
-- order's row. The sink is an upsert-kafka topic keyed by order_id, and all events of an order go to one
-- partition in order, so the latest event wins (the topic is compacted to the latest version).
SET 'pipeline.name' = 'streamhouse-order-state';

INSERT INTO sink_order_state
SELECT
  order_id, customer_id, sku, warehouse, qty, order_ts, promised_delivery_by,
  status, carrier, estimated_delivery, stock_available, sla_risk, risk_reason, event_ts
FROM v_shipment_risk;
