-- =====================================================================
-- JOB: product-enrichment  (Lab 2, Step 7)
--
--   Kafka orders_log  ⋈  fluss.orders.product_lookup  ->  fluss.orders.orders
--
-- Reads the order events straight from Kafka, through the orders_log_kafka source table
-- (ddl/02_sources.sql): the raw events stay where they already are, and are not copied
-- into Fluss first.
--
-- FOR SYSTEM_TIME AS OF t.proc_time makes this a LOOKUP join: each order event looks up
-- its product in the product_lookup PK table at the moment it is processed. Do not
-- simplify it to a plain JOIN ... ON: that is a stateful two-sided join, which keeps
-- every order event and every product in Flink state and re-emits joined rows whenever
-- a product changes. The lookup join emits one row per order event and keeps no state.
--
-- The sink is the orders PK table: one row per order_id, each status event overwriting
-- the last. Kafka is keyed by order_id, so an order's events are read in order, and
-- Flink routes them by order_id to the sink, so they are written in order too. Every
-- write also lands in orders$changelog, which the order-history job (40_order_history.sql)
-- turns into the orders_history Log table.
--
-- Submit on its own with:  docker compose exec sql-client /opt/submit.sh enrich
-- =====================================================================

SET 'pipeline.name' = 'product-enrichment';

INSERT INTO fluss.orders.orders
SELECT
  t.`order_id`,
  t.`customer_id`,
  t.`product_id`,
  p.`product_name`,
  p.`category`,
  t.`status`,
  t.`amount`,
  p.`unit_price`,
  t.`event_time`
FROM (
  SELECT *, PROCTIME() AS `proc_time`
  FROM orders_log_kafka
) AS t
JOIN fluss.orders.product_lookup FOR SYSTEM_TIME AS OF t.`proc_time` AS p
  ON t.`product_id` = p.`product_id`;
