-- fulfilment_kpis: hourly (event time) tumbling-window KPIs per warehouse. A window is emitted when the
-- watermark passes its end, so the newest hour appears one hour of event time after it opened.
SET 'pipeline.name' = 'streamhouse-fulfilment-kpis';

INSERT INTO sink_fulfilment_kpis
SELECT
  CONCAT(warehouse, '|', DATE_FORMAT(window_start, 'yyyyMMddHHmm')),
  window_start,
  window_end,
  warehouse,
  CAST(COUNT(*) AS INT),
  CAST(SUM(CASE WHEN status = 'SHIPPED' THEN 1 ELSE 0 END) AS INT),
  CAST(SUM(CASE WHEN status = 'DELIVERED' THEN 1 ELSE 0 END) AS INT),
  CAST(SUM(CASE WHEN status = 'DELIVERED' AND event_ts > promised_delivery_by THEN 1 ELSE 0 END) AS INT),
  CAST(SUM(CASE WHEN status = 'DELAYED' THEN 1 ELSE 0 END) AS INT),
  CAST(SUM(CASE WHEN status = 'BACKORDERED' THEN 1 ELSE 0 END) AS INT),
  AVG(CASE WHEN status = 'SHIPPED' THEN CAST(TIMESTAMPDIFF(SECOND, order_ts, event_ts) AS DOUBLE) END)
FROM TABLE(TUMBLE(TABLE log_shipments, DESCRIPTOR(event_ts), INTERVAL '1' HOUR))
GROUP BY window_start, window_end, warehouse;
