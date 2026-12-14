-- Confluent Cloud dialect. fulfilment_kpis: hourly (event time) tumbling-window KPIs per warehouse. A window
-- is emitted when the watermark passes its end, so the newest hour appears one hour of event time after it
-- opened. The window rows are final, so the changelog is append-only; kpi_key is "warehouse|yyyyMMddHHmm".
CREATE OR ALTER MATERIALIZED TABLE fulfilment_kpis (
  kpi_key STRING NOT NULL,
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  window_end TIMESTAMP_LTZ(3) NOT NULL,
  warehouse STRING NOT NULL,
  events INT,
  shipped INT,
  delivered INT,
  late_deliveries INT,
  delayed INT,
  backordered INT,
  avg_order_to_ship_sec DOUBLE,
  PRIMARY KEY (kpi_key) NOT ENFORCED
) DISTRIBUTED BY (kpi_key) INTO 3 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'key.format' = 'raw',
  'kafka.cleanup-policy' = 'compact',
  'value.format' = 'avro-registry'
)
START_MODE = FROM_BEGINNING
AS
SELECT
  CONCAT(warehouse, '|', DATE_FORMAT(window_start, 'yyyyMMddHHmm')) AS kpi_key,
  window_start,
  window_end,
  warehouse,
  CAST(COUNT(*) AS INT) AS events,
  CAST(SUM(CASE WHEN status = 'SHIPPED' THEN 1 ELSE 0 END) AS INT) AS shipped,
  CAST(SUM(CASE WHEN status = 'DELIVERED' THEN 1 ELSE 0 END) AS INT) AS delivered,
  CAST(SUM(CASE WHEN status = 'DELIVERED' AND event_ts > promised_delivery_by THEN 1 ELSE 0 END) AS INT) AS late_deliveries,
  CAST(SUM(CASE WHEN status = 'DELAYED' THEN 1 ELSE 0 END) AS INT) AS delayed,
  CAST(SUM(CASE WHEN status = 'BACKORDERED' THEN 1 ELSE 0 END) AS INT) AS backordered,
  AVG(CASE WHEN status = 'SHIPPED' THEN CAST(TIMESTAMPDIFF(SECOND, order_ts, event_ts) AS DOUBLE) END) AS avg_order_to_ship_sec
FROM TABLE(TUMBLE(TABLE shipment_events, DESCRIPTOR(event_ts), INTERVAL '1' HOUR))
GROUP BY window_start, window_end, warehouse;
