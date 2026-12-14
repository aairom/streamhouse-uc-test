-- Confluent Cloud dialect. sku_stock_health: stock and reservations per SKU across warehouses, from the
-- latest inventory version of each SKU and warehouse (inventory_levels is an upsert table, so the
-- aggregate is retracted and re-emitted). One row per SKU.
CREATE OR ALTER MATERIALIZED TABLE sku_stock_health (
  sku STRING NOT NULL,
  on_hand_total INT,
  reserved_total INT,
  available_stock INT,
  min_warehouse_available INT,
  stock_status STRING,
  PRIMARY KEY (sku) NOT ENFORCED
) DISTRIBUTED BY (sku) INTO 3 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'key.format' = 'raw',
  'kafka.cleanup-policy' = 'compact',
  'value.format' = 'avro-registry'
)
START_MODE = FROM_BEGINNING
AS
SELECT
  sku,
  CAST(SUM(on_hand) AS INT) AS on_hand_total,
  CAST(SUM(reserved) AS INT) AS reserved_total,
  CAST(SUM(on_hand - reserved) AS INT) AS available_stock,
  CAST(MIN(on_hand - reserved) AS INT) AS min_warehouse_available,
  CASE
    WHEN MIN(on_hand - reserved) <= 0 THEN 'STOCKOUT'
    WHEN MIN(on_hand - reserved) < 15 THEN 'LOW'
    ELSE 'HEALTHY'
  END AS stock_status
FROM inventory_levels
GROUP BY sku;
