-- =====================================================================
-- JOB: order-history  (Lab 2, Step 9)
--
--   fluss.orders.orders$changelog  ->  fluss.orders.orders_history
--
-- Every write to a Fluss PK table lands in its changelog, and the $changelog virtual
-- table exposes it as plain rows: the table's columns, plus _change_type (insert,
-- update_before, update_after, delete), _log_offset and _commit_timestamp. Flink reads
-- every one of those rows as an INSERT, so the stream is append-only and can be written
-- to a Log table.
--
-- An order's first status arrives as an insert; each later status as an update_before
-- (the row as it was) followed by an update_after (the row as it is now). Keeping the
-- inserts and the update_afters leaves exactly one row per status event: the order's
-- full history. orders_history is the table Lab 3 tiers to Iceberg and Labs 4 and 5 read.
--
-- Submit on its own with:  docker compose exec sql-client /opt/submit.sh history
-- =====================================================================

SET 'pipeline.name' = 'order-history';

INSERT INTO fluss.orders.orders_history
SELECT
  `order_id`,
  `customer_id`,
  `product_id`,
  `product_name`,
  `category`,
  `status`,
  `amount`,
  `unit_price`,
  `event_time`
FROM fluss.orders.`orders$changelog`
WHERE `_change_type` IN ('insert', 'update_after');
