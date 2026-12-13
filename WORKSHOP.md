# Real-Time to Lakehouse: Streaming Orders with Apache Fluss & Iceberg — Open-Source Edition

In this hands-on workshop you will build a **Streaming Lakehouse** with **Apache Flink**,
**Apache Fluss** and **Apache Iceberg**, entirely on open source. You'll ingest a
real-time stream of e-commerce order events straight from Kafka, enrich it with product
data replicated live from PostgreSQL into Fluss via CDC, keep each order's current state
and full history in Fluss tables, and transparently tier the history into Iceberg for
long-term analytics — all with Flink SQL.

A data generator is already running and publishing synthetic order events as JSON to the
Kafka topic `orders_log`. Each event is an order moving through its lifecycle: `PLACED`,
`PAID`, `SHIPPED`, `DELIVERED` (or, occasionally, `CANCELLED`). You will build the
enrichment → state → history pipeline, enable Fluss's native tiering to Iceberg, and
then query the very same table both as a live stream and as a historical Iceberg table.

## Your tools

| Tool | URL | What you use it for |
|------|-----|---------------------|
| **Lab homepage** | http://localhost | Links to every tool below, with a live up/down status, and the connection details |
| **Flink SQL editor** | http://localhost:8084 | Write and run every Flink SQL statement |
| **Flink Web UI** | http://localhost:8081 | See, inspect and cancel the running jobs |
| **Kafbat UI** | http://localhost:8082 | Inspect the `orders_log` Kafka topic |
| **CloudBeaver** | http://localhost:8978 | Query the Iceberg tables with **Trino** — no Flink involved |
| **Lakehouse browser** | http://localhost:8084/lake | Browse the Apache Polaris catalog Fluss tiers into: tables, schema, snapshots and files |
| **MinIO Console** | http://localhost:9001 (`admin` / `password`) | See the Parquet and metadata files on object storage |
| **Grafana** | http://localhost:3000 | (optional, Lab 5) a near-real-time order analytics dashboard |
| **Fluss MCP server** | http://localhost:8090/mcp | (bonus, Lab 6) connect your own Claude and ask about the orders in plain English |

Your instructor started the environment with `./start.sh --services-only`: everything is
running, and nothing has been submitted yet.

The **lab homepage** is the place to start: the architecture you are about to build, and a
link to every tool.

![The lab homepage: the architecture diagram and the tools](docs/screenshots/tools-homepage.png)

### Using the Flink SQL editor

- Type or paste SQL into the editor and press **Run** — or <kbd>⌘</kbd>/<kbd>Ctrl</kbd>+<kbd>Enter</kbd>.
  With text selected, only the selection runs; otherwise the whole editor runs, one
  statement after another, each with its own result panel.
- A streaming `SELECT` keeps its panel live until you press the **Cancel** button on that
  panel. Cancel it before moving on — each one is a real Flink job holding a slot.
- An `INSERT INTO` becomes a **long-running Flink job**. Its panel links to the job in
  the Flink Web UI, and it keeps running when you cancel, close the tab or start a new
  query. That is how a job is "deployed" here: there are no drafts and no deployments,
  the `INSERT` *is* the deployment.
- Every statement in this guide is also in the **Examples** menu, so you can load it
  instead of copying it.
- Your session survives a page reload. **New session** throws it away: the Kafka and CDC
  tables you created are gone with it, and you would have to create them again (the
  Fluss tables are not affected — more on that in Step 3).

---

## Lab 1: Sources — Kafka Where It Is, Products into Fluss

In this lab you will register the two sources of the pipeline. The order events stay in
Kafka, where the generator already publishes them: Flink reads the topic directly, and
nothing is copied. The product catalog lives in PostgreSQL, and you replicate it live into
a Fluss table that the enrichment in Lab 2 can look up by key.

### Step 1: Create the Fluss catalog

Fluss is Apache's native streaming storage for the lakehouse. Creating the catalog
registers Fluss in Flink, so you can create and query Fluss tables from SQL.

Open the **Flink SQL editor** and run:

```sql
CREATE CATALOG IF NOT EXISTS fluss WITH (
  'type'              = 'fluss',
  'bootstrap.servers' = 'coordinator-server:9123'
);
```

> [!NOTE]
> Check it worked with `SHOW CATALOGS;` — you should see `source_catalog` and `fluss`.
> All Fluss tables in this lab live under `fluss.orders.*`.

### Step 2: Register the Kafka topic as a source table

The generator publishes JSON events to the Kafka topic `orders_log`. Register that topic
as a Flink table:

```sql
CREATE TABLE IF NOT EXISTS orders_log_kafka (
  `order_id`    STRING,
  `customer_id` STRING,
  `product_id`  STRING,
  `status`      STRING,
  `amount`      DECIMAL(10, 2),
  `event_time`  TIMESTAMP(3),
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
) WITH (
  'connector'                    = 'kafka',
  'format'                       = 'json',
  'json.ignore-parse-errors'     = 'true',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id'          = 'flink-streaming-lakehouse',
  'scan.startup.mode'            = 'earliest-offset',
  'topic'                        = 'orders_log'
);
```

The generator emits `event_time` as `yyyy-MM-dd HH:mm:ss.SSS`, which is the JSON format's
default SQL timestamp shape. Flink parses it straight into `TIMESTAMP(3)` — no
intermediate `STRING` column or `TO_TIMESTAMP()` needed.

This table lives in Flink's `source_catalog`, which is **in memory and per session**.
Flink only holds the definition; there is nothing in Kafka to store it in.

Now look at the events, read straight from the topic:

```sql
SELECT * FROM orders_log_kafka;
```

You will see order events appear in real time, with `status` progressing through
`PLACED` → `PAID` → `SHIPPED` → `DELIVERED` (some orders show `CANCELLED` instead).
Press **Cancel** to stop the query.

> [!NOTE]
> Open **Kafbat UI** → **Topics** → `orders_log` → **Messages** to see the raw JSON
> messages Flink is reading.

![The orders_log topic in Kafbat UI: one JSON message per order event, keyed by order_id](docs/screenshots/lab1-kafka-topic.png)

> [!NOTE]
> **Why not copy the topic into Fluss first?** There is no need. Kafka already holds the
> raw events, and Flink reads them where they are. Fluss stores what it adds value to:
> tables you can look up by key (Step 3 and Lab 2) and the enriched history it tiers to
> Iceberg (Lab 3). The one trade-off: rebuilding the pipeline from scratch re-reads the
> topic, so it relies on Kafka's retention.

### Step 3: Create the Fluss database and the product_lookup PK table

The shop's operational database — PostgreSQL, database `shop` — already has a
`product_catalog` table with 500 realistic products (name, category, brand, price, cost,
weight, rating, ...). Rather than re-typing that data into Fluss, you'll replicate it live
via **Change Data Capture** — any insert or update in the shop database shows up here
automatically.

Create the database and a Fluss **Primary Key (PK) table** with the same shape as
`product_catalog`:

```sql
CREATE DATABASE IF NOT EXISTS fluss.orders;

CREATE TABLE IF NOT EXISTS fluss.orders.product_lookup (
  `product_id`   STRING,
  `sku`          STRING,
  `product_name` STRING,
  `category`     STRING,
  `brand`        STRING,
  `unit_price`   DECIMAL(10, 2),
  `cost`         DECIMAL(10, 2),
  `weight_kg`    DECIMAL(6, 2),
  `in_stock`     BOOLEAN,
  `rating`       DECIMAL(2, 1),
  `created_at`   TIMESTAMP(3),
  PRIMARY KEY (`product_id`) NOT ENFORCED
) WITH (
  'bucket.num' = '3'
);
```

A PK table keeps one row per key, updated in place, and indexes it: that index is what
lets the enrichment in Lab 2 look a product up in milliseconds.

> [!NOTE]
> **This table outlives your session.** It is stored in Fluss, not in Flink, so it is
> still there after *New session*, from the terminal SQL client, and after a restart. The
> `fluss` catalog registration survives too: the environment keeps catalog registrations
> in a file-based *CatalogStore*. The source tables in Steps 2 and 4 are different: they
> live in the session.

### Step 4: Create the postgres-cdc source table

The `postgres-cdc` connector snapshots the existing table on startup, then streams every
later change. PostgreSQL is already configured for it (logical WAL, a replication-enabled
`cdc_user`, a publication and a replication slot) — you only register the source:

```sql
CREATE TABLE IF NOT EXISTS product_catalog_cdc (
  `product_id`   STRING,
  `sku`          STRING,
  `product_name` STRING,
  `category`     STRING,
  `brand`        STRING,
  `unit_price`   DECIMAL(10, 2),
  `cost`         DECIMAL(10, 2),
  `weight_kg`    DECIMAL(6, 2),
  `in_stock`     BOOLEAN,
  `rating`       DECIMAL(2, 1),
  `created_at`   TIMESTAMP(3),
  PRIMARY KEY (`product_id`) NOT ENFORCED
) WITH (
  'connector'                 = 'postgres-cdc',
  'hostname'                  = 'postgres',
  'port'                      = '5432',
  'username'                  = 'cdc_user',
  'password'                  = 'admin1',
  'database-name'             = 'shop',
  'schema-name'               = 'public',
  'table-name'                = 'product_catalog',
  'slot.name'                 = 'flink_cdc_lakehouse_slot',
  'decoding.plugin.name'      = 'pgoutput',
  'debezium.publication.name' = 'all_tables_pub'
);
```

### Step 5: Start the CDC → Fluss sync job

```sql
SET 'pipeline.name' = 'pgcdc-to-fluss';

INSERT INTO fluss.orders.product_lookup
SELECT * FROM product_catalog_cdc;

RESET 'pipeline.name';
```

The result panel shows a link to the new job. Open the **Flink Web UI** — `pgcdc-to-fluss`
is listed under *Running Jobs*. Leave it running for the rest of the workshop. It first
snapshots all 500 products, then keeps `product_lookup` in sync with every future change.

> [!NOTE]
> `SET 'pipeline.name'` names the job in the Flink Web UI. It is a session setting, so it
> sticks: that is what the `RESET 'pipeline.name';` at the end is for — without it, your
> next queries would show up under the same name. Every job in this guide ends with one.

> [!WARNING]
> Run each `INSERT` in this guide **once**. A second copy is a second job doing the same
> work: for the jobs reading Kafka, every event is processed twice. If it happens, cancel
> the newer copy in the Flink Web UI.

Confirm it worked:

```sql
SELECT COUNT(*) AS products FROM fluss.orders.product_lookup;
```

A streaming `COUNT` is itself a changelog: you will watch it climb (the `-U`/`+U` rows)
and settle at `500`, the number of products this e-commerce company sells.

**You should see** the count settle at `500`, while the panel keeps running:

![A streaming COUNT over product_lookup, settled at 500](docs/screenshots/lab2-product-count.png)

> [!TIP]
> Leave the count running and change a product in PostgreSQL from a terminal:
>
> ```bash
> docker compose exec postgres psql -U root -d shop -c \
>   "INSERT INTO product_catalog (product_id, product_name, category, unit_price)
>    VALUES ('PRD-00501', 'Workshop Mug', 'Home & Kitchen', 12.00);"
> ```
>
> The count moves to `501` within a few seconds, with no job restarted.

---

## Lab 2: Enrichment — Current State and History

In this lab you will enrich the order stream with product details as it comes off Kafka,
keep the **current state** of every order in a Fluss PK table, and derive the order's
**full history** from that table's changelog.

### Step 6: Create the orders PK table and the orders_history Log table

Two tables with the same columns. `orders` has a primary key, so it holds **one row per
order**, overwritten by each new status. `orders_history` is a Fluss **Log table**: an
ordered, append-only store that keeps **every status event**. It is the table you'll tier
into Iceberg in the next lab.

```sql
CREATE TABLE IF NOT EXISTS fluss.orders.orders (
  `order_id`     STRING,
  `customer_id`  STRING,
  `product_id`   STRING,
  `product_name` STRING,
  `category`     STRING,
  `status`       STRING,
  `amount`       DECIMAL(10, 2),
  `unit_price`   DECIMAL(10, 2),
  `event_time`   TIMESTAMP(3),
  PRIMARY KEY (`order_id`) NOT ENFORCED
) WITH (
  'bucket.num' = '3'
);

CREATE TABLE IF NOT EXISTS fluss.orders.orders_history (
  `order_id`     STRING,
  `customer_id`  STRING,
  `product_id`   STRING,
  `product_name` STRING,
  `category`     STRING,
  `status`       STRING,
  `amount`       DECIMAL(10, 2),
  `unit_price`   DECIMAL(10, 2),
  `event_time`   TIMESTAMP(3),
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
) WITH (
  'bucket.num' = '3'
);
```

The `WATERMARK` lets `orders_history` drive event-time windows later (Lab 5).

### Step 7: Start the enrichment job

The job reads the order events **straight from Kafka** and looks each one's product up in
`product_lookup`. The `FOR SYSTEM_TIME AS OF t.proc_time` clause makes it a **lookup
join**: the product is fetched from Fluss's key index at the moment the event is
processed.

```sql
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

RESET 'pipeline.name';
```

Once it's running, look at the current state of the orders:

```sql
SELECT * FROM fluss.orders.orders;
```

A streaming read of a PK table is a changelog: you see each order's row being updated in
place as its status moves on. Cancel the query once you have seen enough.

**You should see** one row per order, each carrying the product's name, category and unit price:

![The Flink SQL editor streaming fluss.orders.orders](docs/screenshots/lab2-orders.png)

Then look up a single order by its key. A batch query that names the whole primary key is
a **point lookup** — no scan, just the one row:

```sql
SET 'execution.runtime-mode' = 'batch';
SELECT * FROM fluss.orders.orders WHERE order_id = 'ORD-TEST';
SET 'execution.runtime-mode' = 'streaming';
```

`ORD-TEST` is the generator's fixed demo order. It is never cancelled, so it moves through
every status and ends up `DELIVERED`.

> [!NOTE]
> Kafka is keyed by `order_id`, so an order's events sit in one partition, in order. Flink
> keeps that order all the way to `orders`, which matters because a PK table keeps the
> last write.

> [!WARNING]
> Don't simplify the join to a plain `JOIN ... ON` without `FOR SYSTEM_TIME AS OF`. That is
> a stateful two-sided join: Flink would keep every order event and every product in its
> own state, and re-emit joined rows whenever a product changes. The lookup join keeps no
> state and emits exactly one row per order event.

### Step 8: Look at the changelog

Every write to a Fluss PK table also lands in its **changelog**. The `$changelog` virtual
table shows it as plain rows, with the kind of change in `_change_type`:

```sql
SELECT _change_type, _log_offset, _commit_timestamp, order_id, status, event_time
FROM fluss.orders.`orders$changelog`
WHERE order_id = 'ORD-TEST';
```

The first status of an order arrives as an `insert`. Every later status arrives as an
`update_before` (the row as it was) followed by an `update_after` (the row as it is now).
Keep the inserts and the update_afters, and you have one row per status event: the
order's full history.

### Step 9: Start the order-history job

```sql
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

RESET 'pipeline.name';
```

`$changelog` hands Flink every change as a plain insert, so the stream is append-only and
can be written to a Log table.

### Step 10: Confirm the history is landing

```sql
SELECT * FROM fluss.orders.orders_history;
```

**You should see** every order event, carrying the product's name, category and unit price:

![The Flink SQL editor streaming fluss.orders.orders_history](docs/screenshots/lab2-orders-history.png)

> [!TIP]
> Add `WHERE order_id = 'ORD-TEST'`. Where `orders` has one row for that order,
> `orders_history` has one per status it reached: `PLACED → PAID → SHIPPED → DELIVERED`.

> [!NOTE]
> You now have the same data in two shapes, each built for a different question.
> `orders` answers "where is this order now?" with a key lookup; `orders_history`
> answers "what happened, and when?" and is what Lab 3 tiers to Iceberg.

---

## Lab 3: Enabling the Lakehouse — Tiering Fluss to Iceberg

`orders_history` now carries the complete, enriched order stream. This is where the
workshop's core idea comes in: Fluss can **continuously and automatically tier** a
table's data into Apache Iceberg, in the open Parquet + manifest format, without you
writing an ingestion job.

### Step 11: Enable tiering on orders_history

A table opts into tiering with a single `ALTER TABLE`:

```sql
ALTER TABLE fluss.orders.orders_history
SET ('table.datalake.enabled' = 'true', 'table.datalake.freshness' = '30s');
```

`table.datalake.freshness` is how far behind Fluss the Iceberg copy is allowed to fall —
30 seconds here instead of the default 3 minutes, so you don't spend the workshop
staring at an empty Iceberg table.

Nothing reaches Iceberg yet: the `ALTER TABLE` only marks the table. The service that
actually writes to the lake is a Flink job, and you start it in the next step.

> [!NOTE]
> Run `SHOW CREATE TABLE fluss.orders.orders_history;`. Besides `table.datalake.enabled`,
> you'll find `table.datalake.format = 'iceberg'` and the Polaris settings — those were
> already there. The Fluss cluster is configured for Iceberg, and copies that
> configuration into every table when it is created. Enabling tiering on a table created
> *before* that configuration existed is not possible: it would have to be re-created.

**You should see** `'table.datalake.enabled' = 'true'` among the table's options, next to
the Iceberg and Polaris settings:

![SHOW CREATE TABLE orders_history, with tiering enabled](docs/screenshots/lab3-show-create.png)

> [!NOTE]
> Among them is `table.datalake.iceberg.credential = 'root:s3cr3t'`. Apache Polaris has
> no anonymous access: every Iceberg REST client logs in with OAuth client credentials
> and gets a bearer token. Fluss copies the credential into the table, which is how the
> Flink union read in Lab 4 logs in to Polaris too. These are workshop credentials, like
> MinIO's `admin` / `password`.

### Step 12: Start the Datalake Tiering Service

The **Fluss Datalake Tiering Service** is a long-running Flink job, shipped as a JAR by
the Fluss project. It reads new Fluss data and writes it out as native Iceberg data files
and snapshots, into the Apache Polaris Iceberg REST catalog, backed by MinIO object storage.

Your instructor has already **deployed** it: the JAR is uploaded to Flink and waiting to
run. You only have to start it.

In the **Flink SQL editor** header, find **Tiering service: deployed, not running** and
click **Start**. After a few seconds it turns green and says *running*, with a link to
the job. The **Flink Web UI** now lists a job named `Fluss Lake Tiering Service - iceberg`.
Leave it running. On its first round it picks up `orders_history`, which you opted in
in Step 11, and starts committing it to Iceberg.

**You should see** the tiering service among the running jobs in the Flink Web UI's
**Overview**, next to the pipeline jobs from Labs 1 and 2. (The screenshot was taken at
the end of the workshop, so it also shows Lab 5's `revenue-analytics-sink`.)

![The Flink Web UI overview with the pipeline jobs and the tiering service running](docs/screenshots/lab3-flink-jobs.png)

> [!TIP]
> The deployed JAR is also listed in the Flink Web UI under **Submit New Job**, which is
> what the Start button uses under the hood. If you prefer the terminal:
> `docker compose exec jobmanager /opt/tiering.sh`. The Start button and `tiering.sh` do
> nothing if a tiering service is already running. **Submit New Job does not check**:
> submitting from there a second time runs two tiering services that compete for the
> same tables, so use it only if the header says *not running*.

> [!NOTE]
> This is one service, shared by every Fluss table in the cluster. You don't deploy a
> new tiering job per table — you tell a table to opt in, as you did in Step 11.

### Step 13: Verify the tiered data landed in Iceberg

Give the tiering service a minute to complete its first round. Then open
**CloudBeaver**, select the **Trino — Lakehouse** connection in the left panel, click
**SQL** in the top toolbar to open an editor, and run:

```sql
SHOW TABLES FROM lakehouse.orders;
```

You should see `orders_history`. Open the **Lakehouse browser** to look inside the same
catalog — the `lakehouse` warehouse, its `orders` namespace, and the table Fluss just
tiered, with its schema, its snapshots and the files each snapshot is made of. (Polaris
has no web UI of its own, so the SQL editor brings one: the **Lakehouse** button in its
header, or **Lake** on a table in its Catalog panel.) Then open the **MinIO Console** to
see the actual files, under
`warehouse/lakehouse/orders/orders_history/`: `data/` holds Parquet, `metadata/` the
Iceberg snapshots and manifests.

**You should see** `orders_history` as an Iceberg v2 table, with a snapshot count that
grows by one on every tiering commit. Open **Snapshots** to see one row per commit, and
**Files** on any of them to list the Parquet files that snapshot reads — the newest
commit's own files marked *added*:

![The Lakehouse browser showing lakehouse.orders.orders_history and its snapshots](docs/screenshots/lab3-lakehouse.png)

And in MinIO, the Parquet files themselves, in `data/`: a few new files on every commit,
one per Fluss bucket that had new rows. (The **Lakehouse browser** links each file to its
folder here.)

![The Parquet files of orders_history in the MinIO Console](docs/screenshots/lab3-minio-files.png)

> [!NOTE]
> If the table doesn't appear yet, the tiering service may still be starting — wait
> another minute and re-run the query. In the Flink Web UI, the tiering job's checkpoint
> count going up is a good sign: it commits to Iceberg on checkpoints.

### Step 14: Why this matters

Once a table is tiered, its data exists twice — but for two different purposes, not as a
wasteful copy:

- **Fluss** keeps the most recent data close, optimized for millisecond point lookups and
  low-latency streaming reads.
- **Iceberg** holds the full history in cheap, columnar object storage, readable by any
  Iceberg-compatible engine — Trino, Spark, DuckDB, or Flink itself — with no dependency
  on Fluss or Flink being up.

This is the "freshness + scale" promise of a streaming lakehouse: one pipeline, one table
definition, two storage tiers working together automatically.

---

## Lab 4: Querying the Lakehouse — Real-Time + Historical

Now that `orders_history` is tiering into Iceberg, let's see what that unlocks: the same
table, queried two different ways, for two different purposes.

### Step 15: One table, two tiers — the union read

`orders_history` now lives in two places: the rows tiering has already committed are in
Iceberg, and the most recent ones are still only in Fluss. Flink can read either. Back
in the **Flink SQL editor**, run:

```sql
SET 'execution.runtime-mode' = 'batch';

-- Lake layer only (Iceberg): the rows tiering has committed so far
SELECT COUNT(*) AS events, MAX(event_time) AS latest_event
FROM fluss.orders.`orders_history$lake`;

-- Union read, both layers: Iceberg + the rows still only in Fluss
SELECT COUNT(*) AS events, MAX(event_time) AS latest_event
FROM fluss.orders.orders_history;

SET 'execution.runtime-mode' = 'streaming';
```

*Make sure the backtick characters are copied correctly.*

The `$lake` suffix reads the Iceberg side alone. The plain table name is a **union
read**: Flink reads the rows already tiered straight from the Iceberg Parquet files, then
adds the rows that are still only in Fluss, and returns one result. No query rewrite and
no manual `UNION`. Compare the two rows:

- The union read has **more events**, and its `latest_event` is only seconds old.
- The `$lake` side trails it: its `latest_event` is up to one tiering commit behind —
  about a minute here.

**You should see** two one-row results, the union read ahead of `$lake` in both columns:

![The two counts: Iceberg alone ($lake) and the union read](docs/screenshots/lab4-union-read.png)

Run both queries again. The union read's count grows on every run. The `$lake` count
stays put, then jumps once a tiering commit lands. Note the `$lake` numbers: you will
see them again from Trino in the next step.

> [!TIP]
> Streaming reads are union reads too. `SELECT * FROM fluss.orders.orders_history;`
> starts from the rows in Iceberg and carries on with live rows from Fluss. Expect a
> pause before the first rows, typically 20 to 60 seconds, where Step 10 was almost
> instant. Flink plans the Iceberg side first (it asks Polaris for the snapshot and
> lists its Parquet files). The query isn't stuck: leave it running.

### Step 16: Query the same table from Trino

Switch to **CloudBeaver** and run:

```sql
SELECT * FROM lakehouse.orders.orders_history LIMIT 20;
```

This is the same data — but Trino has no idea Fluss or Flink exist. It reads plain
Iceberg Parquet files and manifests through the Polaris REST catalog. That also means
it sees only the Iceberg side: run

```sql
SELECT COUNT(*) AS events, MAX(event_time) AS latest_event
FROM lakehouse.orders.orders_history;
```

and you get the `$lake` numbers from Step 15 (or newer ones, if a tiering commit has
landed since), never the union read's. The Iceberg table has exactly the columns of the
Fluss table: Fluss 1.0 keeps its bookkeeping (which bucket and offset each commit reached)
in each snapshot's summary, not in extra columns.

**You should see** the Iceberg rows in CloudBeaver's result grid, through the
**Trino — Lakehouse** connection:

![SELECT * FROM lakehouse.orders.orders_history in CloudBeaver, through Trino](docs/screenshots/lab4-trino-select.png)

### Step 17: Run a historical analytics query

Because the tiered data lives in columnar Parquet, Trino can scan the *entire* order
history cheaply — no need to replay the whole Fluss log through a Flink job.

```sql
SELECT
  product_name,
  category,
  COUNT(*)      AS orders,
  SUM(amount)   AS revenue
FROM lakehouse.orders.orders_history
WHERE status = 'DELIVERED'
GROUP BY product_name, category
ORDER BY revenue DESC;
```

You'll see lifetime delivered revenue per product, computed as a single batch scan.

![Lifetime delivered revenue per product, from Trino](docs/screenshots/lab4-trino-history.png)

> [!NOTE]
> Why `status = 'DELIVERED'` and not `status <> 'CANCELLED'`? `orders_history` holds one
> row per status **event**, not per order: a delivered order has four rows (`PLACED`,
> `PAID`, `SHIPPED`, `DELIVERED`), each with the full `amount`. Filtering on a single
> status counts each order once. `<> 'CANCELLED'` would count it up to four times, and
> would still include the `PLACED` and `PAID` rows of orders that were cancelled later.
> Use `status = 'PLACED'` instead for revenue *booked*.

### Step 18 (bonus): Time travel with Iceberg

Fluss gives you the current and recent past. Iceberg gives you something Fluss alone
doesn't: **time travel** — querying the table exactly as it looked at an earlier snapshot.
There is one snapshot per tiering commit. List them, from the Flink SQL editor:

```sql
SET 'execution.runtime-mode' = 'batch';

SELECT snapshot_id, committed_at, operation
FROM fluss.orders.`orders_history$lake$snapshots`
ORDER BY committed_at;

SET 'execution.runtime-mode' = 'streaming';
```

…or from Trino, where the same metadata table is called `orders_history$snapshots`:

```sql
SELECT snapshot_id, committed_at, summary['added-records'] AS added_records
FROM lakehouse.orders."orders_history$snapshots"
ORDER BY committed_at;
```

Copy an older `snapshot_id`, substitute it below, and run it in **CloudBeaver**:

```sql
SELECT COUNT(*) AS events_at_that_point
FROM lakehouse.orders.orders_history FOR VERSION AS OF 1234567890123456789;
```

You get the row count as it was at that exact snapshot — a question Fluss's live tables
cannot answer, because Fluss doesn't keep point-in-time snapshots the way Iceberg does.
Trino can also travel by wall-clock time:
`FOR TIMESTAMP AS OF current_timestamp - INTERVAL '2' MINUTE`. The point in time must be
after the table's first snapshot, so a longer interval fails on a freshly tiered table.

> [!TIP]
> Flink can read Iceberg directly too, with no Fluss in the path. The *Bonus: Iceberg's
> own catalog in Flink* and *Bonus: time travel through the Iceberg catalog* examples in
> the editor register Polaris as a second Flink catalog and run this same query with a
> `/*+ OPTIONS('snapshot-id' = '...') */` hint.

---

## Lab 5: Freshness Dashboard in Grafana (Optional)

> [!NOTE]
> This lab is a stretch goal. If you're short on time, skip to the wrap-up — Labs 1
> through 4 already deliver the complete streaming lakehouse pattern.

### Step 19: Create a windowed order analytics job

This job aggregates `orders_history` into 1-minute tumbling windows per product category
and writes the results to the **data warehouse**, where Grafana reads them: a separate
PostgreSQL server, `postgres-dwh`, database `dwh`. The table it writes to, `revenue_1m`,
already exists there — so instead of describing it to Flink column by column, register the
warehouse as a **catalog**:

```sql
CREATE CATALOG IF NOT EXISTS postgres WITH (
  'type'             = 'jdbc',
  'base-url'         = 'jdbc:postgresql://postgres-dwh:5432',
  'default-database' = 'dwh',
  'username'         = 'dwh_user',
  'password'         = 'admin1'
);
```

Every table in the `dwh` database is now visible as `postgres.dwh.<table>`, with its
columns and primary key read from PostgreSQL itself. Look at the sink:

```sql
SHOW CREATE TABLE postgres.dwh.revenue_1m;
```

Note the `PRIMARY KEY (window_start, window_end, category)` at the end — it came from
PostgreSQL. It turns the JDBC sink into an **upsert** sink: each window and category is
one row, updated in place rather than appended. Like `fluss`, the `postgres` catalog
survives *New session*. Open the editor's **Catalog** panel to browse it.

Then the job:

```sql
SET 'pipeline.name' = 'revenue-analytics-sink';

INSERT INTO postgres.dwh.revenue_1m
SELECT
  window_start,
  window_end,
  `category`,
  COUNT(*) FILTER (WHERE `status` = 'PLACED')                                        AS order_count,
  CAST(COALESCE(SUM(`amount`) FILTER (WHERE `status` = 'PLACED'), 0) AS DECIMAL(12, 2)) AS revenue,
  CAST(AVG(`amount`) FILTER (WHERE `status` = 'PLACED') AS DECIMAL(10, 2))           AS avg_order_value,
  MAX(`amount`) FILTER (WHERE `status` = 'PLACED')                                   AS max_order_value,
  CAST(AVG(`unit_price`) FILTER (WHERE `status` = 'PLACED') AS DECIMAL(10, 2))       AS avg_unit_price,
  COUNT(*) FILTER (WHERE `status` = 'PAID')                                          AS paid_count,
  COUNT(*) FILTER (WHERE `status` = 'SHIPPED')                                       AS shipped_count,
  COUNT(*) FILTER (WHERE `status` = 'DELIVERED')                                     AS delivered_count,
  COUNT(*) FILTER (WHERE `status` = 'CANCELLED')                                     AS cancelled_count,
  CAST(COALESCE(SUM(`amount`) FILTER (WHERE `status` = 'DELIVERED'), 0) AS DECIMAL(12, 2)) AS delivered_revenue,
  CAST(COALESCE(SUM(`amount`) FILTER (WHERE `status` = 'CANCELLED'), 0) AS DECIMAL(12, 2)) AS cancelled_revenue,
  COUNT(*)                                                                           AS event_count,
  COUNT(DISTINCT `customer_id`)                                                      AS unique_customers,
  COUNT(DISTINCT `product_id`)                                                       AS unique_products
FROM TABLE(
  TUMBLE(TABLE fluss.orders.orders_history, DESCRIPTOR(`event_time`), INTERVAL '1' MINUTE)
)
GROUP BY window_start, window_end, `category`;

RESET 'pipeline.name';
```

Every order emits one event per status it passes through, so each measure is scoped to a
single status with `FILTER (WHERE ...)`: `order_count` and `revenue` count what was
**booked** (`PLACED`), the `*_count` columns trace the **lifecycle**, and
`delivered_revenue` / `cancelled_revenue` what was fulfilled and lost. Summing `amount`
over every event would count each order up to four times.

Because `orders_history` is tiered, this job's read is a union read too: it starts from
the history in Iceberg, then continues from Fluss.

Check the warehouse a minute later. The table is reachable through the same `postgres`
catalog, and a bounded read is enough:

```sql
SET 'execution.runtime-mode' = 'batch';
SELECT window_start, category, order_count, revenue, delivered_count, cancelled_count
FROM postgres.dwh.revenue_1m ORDER BY window_start DESC, category LIMIT 20;
SET 'execution.runtime-mode' = 'streaming';
```

**You should see** one row per minute and category, the newest windows first:

![The newest windows in postgres.dwh.revenue_1m](docs/screenshots/lab5-revenue-rows.png)

### Step 20: Explore the dashboard

Open **Grafana** → **Dashboards** → **Streaming Lakehouse — Order Analytics**. It is
already provisioned, wired to the `dwh` warehouse database — nothing to import.

![The Order Analytics dashboard in Grafana](docs/screenshots/lab5-grafana.png)

- **KPI row**: orders and revenue booked, average order value, revenue delivered, the
  cancellation rate, and how many distinct products sold in the last window.
- **Revenue per 1-minute window**: booked vs delivered vs cancelled, over time.
- **Order lifecycle per 1-minute window**: how many orders reached each status. The
  lines run close together in steady state; a gap that keeps widening means orders are
  piling up at a stage.
- **Revenue booked by category**, ranked, next to a **category × window heatmap** —
  darker cells mean more revenue — to spot which categories are heating up.
- **Cancellation rate** and **average order value by category**, ranked.
- **Category detail**: every measure in one sortable table.

The dashboard fills with history right away: the job starts from the beginning of
`orders_history` (from Iceberg, through the union read), so every window since Lab 2 is
computed and written as soon as the job has caught up. From then on, a window is written once it closes —
a new point every minute. Hover a panel title's ⓘ for what each one measures.

Congrats, you made it! You have built a complete streaming lakehouse — from a Kafka-fed
generator read in place, through CDC-driven enrichment, to an order's current state in a
Fluss PK table and its full history derived from that table's changelog, transparent tiering into Apache Iceberg, and real-time *and* historical queries against
the very same table.

---

## Lab 6 (bonus): Ask Claude About Your Orders

In this lab you connect your own Claude to the lakehouse through an **MCP server** (Model
Context Protocol), and ask about the orders in plain English. Claude decides which tool to
call; the server answers from the store that is best at each question:

| Tool | What it answers | Where the answer comes from |
|------|-----------------|-----------------------------|
| `lookup_order` | Where is this order now? | A **key lookup** on the Fluss PK table `orders` |
| `lookup_product` | What is this product (price, cost, stock, rating)? | A key lookup on `product_lookup` |
| `recent_orders` | What just happened? The latest events, by status or category | The tail of the Fluss Log table `orders_history` |
| `list_tables`, `describe_table` | What is in Fluss? | Fluss's own metadata |
| `order_history` | Every status an order went through, with times | Trino on the Iceberg copy of `orders_history` |
| `lake_query` | Totals, trends, anything else | A read-only SQL query in Trino on Iceberg |

The server (`fluss-mcp`, in [mcp-server/server.py](mcp-server/server.py)) is already
running. It talks to Fluss with its native Python client, and to Trino over HTTP. It is
read-only: it writes nothing anywhere. You need Labs 1 to 3 done, so the tables exist and
`orders_history` is being tiered.

### Step 21: Look at the data Claude will use

Two queries you have already run, side by side. The current state of one order:

```sql
SET 'execution.runtime-mode' = 'batch';
SELECT * FROM fluss.orders.orders WHERE order_id = 'ORD-TEST';
SET 'execution.runtime-mode' = 'streaming';
```

…and its history:

```sql
SELECT * FROM fluss.orders.orders_history WHERE order_id = 'ORD-TEST';
```

One row against one row per status. Claude gets the first through a key lookup, in
milliseconds, with no Flink job involved; the second from the lakehouse.

### Step 22: Connect Claude to the MCP server

**Claude Code** (any terminal on your machine):

```bash
claude mcp add --transport http streamhouse-fluss http://localhost:8090/mcp
```

Start `claude` **in the same folder**, type `/mcp`, and check that `streamhouse-fluss` is
connected with 7 tools. By default `claude mcp add` registers the server for the folder you
ran it in only; add `--scope user` to have it in every folder.

**Claude Desktop**: open *Settings → Developer → Edit Config* and add the server to
`claude_desktop_config.json`, then restart Claude Desktop:

```json
{
  "mcpServers": {
    "streamhouse-fluss": {
      "command": "docker",
      "args": ["exec", "-i", "streaming-lakehouse-oss-fluss-mcp-1", "python", "server.py", "--stdio"]
    }
  }
}
```

That runs a second copy of the server inside the same container, talking to Claude over
stdio instead of HTTP.

> [!NOTE]
> Claude in the browser (claude.ai) and Claude Desktop's *Add custom connector* screen
> connect to MCP servers from Anthropic's cloud, which cannot reach `localhost`. Use
> Claude Code or the Desktop config above.

### Step 23: Ask away

Try these, then your own:

- *What's the status of order ORD-TEST, and when did it last change?*
- *Walk me through ORD-TEST's history. How long did it take from PLACED to SHIPPED?*
- *Show me the 10 most recent cancelled orders. Which categories are they in?*
- *Look up the product on the most recent order and tell me its margin.*
- *What tables are in Fluss, and which one is tiered to Iceberg?*
- *Which category has made the most revenue so far?*

**What just happened?** For each question Claude picked a tool, and the server either did
a Fluss key lookup or log scan, or ran a Trino query on Iceberg. Ask Claude which tools it
used and why: lookups go to Fluss because it serves the latest state in milliseconds;
aggregates go to Iceberg because it holds the full history in a columnar format.

> [!TIP]
> Ask for a fresh order's history right after it is placed. `lookup_order` already has its
> latest status, while Iceberg trails by up to a tiering interval (30 s): when Iceberg has
> nothing yet, `order_history` falls back to scanning the Fluss log, and says so.
