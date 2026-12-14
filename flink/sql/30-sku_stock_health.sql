-- sku_stock_health: stock and reservations per SKU across warehouses, from the latest inventory version of
-- each SKU and warehouse (src_inventory is an upsert table, so the aggregate is retracted and re-emitted).
SET 'pipeline.name' = 'streamhouse-sku-stock-health';

INSERT INTO sink_sku_stock_health
SELECT
  sku,
  CAST(SUM(on_hand) AS INT),
  CAST(SUM(reserved) AS INT),
  CAST(SUM(on_hand - reserved) AS INT),
  CAST(MIN(on_hand - reserved) AS INT),
  CASE
    WHEN MIN(on_hand - reserved) <= 0 THEN 'STOCKOUT'
    WHEN MIN(on_hand - reserved) < 15 THEN 'LOW'
    ELSE 'HEALTHY'
  END
FROM src_inventory
GROUP BY sku;
