"""fluss-mcp: an MCP server that lets Claude answer questions about the orders pipeline.

Lab 6 (bonus) of WORKSHOP.md. Read-only, and small on purpose: each tool is one thing a
person might ask about an order, answered from the store that is best at it.

  - Fluss, through its native Python client (pyfluss), for the hot data:
      lookup_order      a primary-key lookup on fluss.orders.orders (current state)
      lookup_product    a primary-key lookup on fluss.orders.product_lookup
      recent_orders     the tail of the fluss.orders.orders_history log
      list_tables / describe_table   Fluss's own metadata
  - Trino, on the Iceberg copy that Fluss tiers (lakehouse.orders.orders_history), for
    history and analytics:
      order_history     every status an order passed through
      lake_query        any read-only SELECT

Transports: streamable HTTP on :8090/mcp (the default: `claude mcp add --transport http`),
or stdio with --stdio (for Claude Desktop's local config, through `docker compose exec -i`).

No secrets here: the workshop's Fluss and Trino need none.
"""
import argparse
import asyncio
import datetime as dt
import decimal
import os
import re
import time
from typing import Any

import fluss
import trino
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings

FLUSS_BOOTSTRAP = os.environ.get("FLUSS_BOOTSTRAP", "coordinator-server:9123")
FLUSS_DATABASE = os.environ.get("FLUSS_DATABASE", "orders")
TRINO_HOST = os.environ.get("TRINO_HOST", "trino")
TRINO_PORT = int(os.environ.get("TRINO_PORT", "8080"))
TRINO_CATALOG = os.environ.get("TRINO_CATALOG", "lakehouse")
TRINO_SCHEMA = os.environ.get("TRINO_SCHEMA", "orders")
MAX_ROWS = int(os.environ.get("MAX_ROWS", "50"))

INSTRUCTIONS = """\
You are connected to a streaming lakehouse of e-commerce orders, built with Apache Kafka,
Apache Flink, Apache Fluss and Apache Iceberg.

Data model:
- fluss.orders.orders: the CURRENT state of every order, one row per order_id
  (primary-key table). Use lookup_order for "where is order X now?".
- fluss.orders.orders_history: every status event of every order (log table). An order
  moves PLACED -> PAID -> SHIPPED -> DELIVERED, or ends CANCELLED. It is tiered to
  Iceberg as lakehouse.orders.orders_history, which Trino queries (lake_query,
  order_history). Iceberg trails Fluss by up to a minute.
- fluss.orders.product_lookup: the product catalog (price, cost, brand, stock, rating),
  replicated live from PostgreSQL. Use lookup_product.
- amount is the order's value; unit_price and cost are per product. Every status event
  repeats the full amount, so for revenue count one status only (usually PLACED).
- ORD-TEST is a demo order that always exists. Use recent_orders to find real order ids.
"""

mcp = MCPServer(name="streamhouse-fluss", instructions=INSTRUCTIONS)


# ── Plumbing ──────────────────────────────────────────────────────────────────

_conn = None
_conn_lock = asyncio.Lock()
_lookupers: dict[str, Any] = {}


async def connection():
    """One shared Fluss connection, opened on first use: the server may start before Fluss."""
    global _conn
    async with _conn_lock:
        if _conn is None:
            _conn = await fluss.FlussConnection.create(fluss.Config({"bootstrap.servers": FLUSS_BOOTSTRAP}))
        return _conn


async def reset_connection():
    global _conn
    async with _conn_lock:
        _conn, old = None, _conn
        _lookupers.clear()
    if old is not None:
        try:
            await old.close()
        except Exception:
            pass


def path(table: str) -> "fluss.TablePath":
    return fluss.TablePath(FLUSS_DATABASE, table)


async def lookuper(table: str):
    if table not in _lookupers:
        t = await (await connection()).get_table(path(table))
        _lookupers[table] = t.new_lookup().create_lookuper()
    return _lookupers[table]


async def with_retry(fn):
    """Run fn once more on a fresh connection if the first try fails (a Fluss restart)."""
    try:
        return await fn()
    except Exception:
        await reset_connection()
        return await fn()


def plain(v: Any) -> Any:
    """JSON-friendly values: decimals as strings (exact), timestamps as ISO 8601 UTC."""
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, dt.datetime):
        return v.isoformat(timespec="milliseconds")
    if isinstance(v, dt.date):
        return v.isoformat()
    if isinstance(v, dict):
        return {k: plain(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [plain(x) for x in v]
    return v


def trino_rows(sql: str, params: tuple = ()) -> tuple[list[str], list[list[Any]]]:
    conn = trino.dbapi.connect(host=TRINO_HOST, port=TRINO_PORT, user="fluss-mcp",
                               catalog=TRINO_CATALOG, schema=TRINO_SCHEMA)
    try:
        cur = conn.cursor()
        cur.execute(sql, params) if params else cur.execute(sql)
        rows = cur.fetchmany(MAX_ROWS + 1)
        cols = [d[0] for d in cur.description or []]
        return cols, rows
    finally:
        conn.close()


async def scan_log(table, buckets: dict[int, int], until: dict[int, int], predicate=None,
                   timeout_s: float = 20.0) -> list[dict]:
    """Read a log table from the given offset of each bucket up to `until` (exclusive)."""
    scan = table.new_scan()
    if predicate is not None:
        scan = scan.filter(predicate)
    scanner = await scan.create_log_scanner()
    pending = {b: o for b, o in buckets.items() if o < until[b]}
    if not pending:
        return []
    scanner.subscribe_buckets(pending)
    rows, deadline = [], time.time() + timeout_s
    while pending and time.time() < deadline:
        records = await scanner.poll(500)
        for bucket, recs in records.items():
            b = bucket.bucket_id
            for r in recs:
                if r.offset < until[b]:
                    rows.append(r.row)
                if r.offset >= until[b] - 1:
                    pending.pop(b, None)
    return rows


async def log_bounds(table_name: str):
    admin = (await connection()).get_admin()
    tbl = await (await connection()).get_table(path(table_name))
    n = tbl.get_table_info().num_buckets
    ids = list(range(n))
    earliest = await admin.list_offsets(path(table_name), ids, fluss.OffsetSpec.earliest())
    latest = await admin.list_offsets(path(table_name), ids, fluss.OffsetSpec.latest())
    return tbl, dict(earliest), dict(latest)


SECRET = re.compile(r"secret|password|credential|access-key|token", re.I)


# ── Tools ─────────────────────────────────────────────────────────────────────

@mcp.tool()
async def lookup_order(order_id: str) -> dict:
    """Look up one order's CURRENT state by its order id (for example ORD-TEST or ORD-1A2B3C4D):
    customer, product, category, amount, unit price, its latest status and when that status
    happened. A primary-key lookup on the Fluss table fluss.orders.orders, answered in
    milliseconds from live data. For every status the order went through, use order_history."""
    oid = order_id.strip().upper()
    row = await with_retry(lambda: _lookup("orders", {"order_id": oid}))
    if row is None:
        return {"found": False, "order_id": oid,
                "hint": "No such order. Order ids look like ORD-1A2B3C4D; recent_orders lists real ones."}
    return {"found": True, "source": "Fluss PK lookup on fluss.orders.orders", "order": plain(row)}


async def _lookup(table: str, key: dict):
    return await (await lookuper(table)).lookup(key)


@mcp.tool()
async def lookup_product(product_id: str) -> dict:
    """Look up one product by its product id (for example PRD-00001): name, category, brand,
    unit price, cost, weight, whether it is in stock, and rating. A primary-key lookup on the
    Fluss table fluss.orders.product_lookup, which PostgreSQL's product catalog is replicated
    into live through CDC."""
    pid = product_id.strip().upper()
    row = await with_retry(lambda: _lookup("product_lookup", {"product_id": pid}))
    if row is None:
        return {"found": False, "product_id": pid,
                "hint": "No such product. Product ids look like PRD-00001 (500 products)."}
    return {"found": True, "source": "Fluss PK lookup on fluss.orders.product_lookup", "product": plain(row)}


@mcp.tool()
async def recent_orders(limit: int = 10, status: str | None = None, category: str | None = None) -> dict:
    """The most recent order events, newest first, read from the tail of the Fluss log table
    fluss.orders.orders_history. Optionally only events with a given status (PLACED, PAID,
    SHIPPED, DELIVERED, CANCELLED) and/or in a product category (for example Electronics).
    Each event is one status change of one order. Use it to find real order ids."""
    limit = max(1, min(int(limit), MAX_ROWS))
    status = status.strip().upper() if status else None

    async def run():
        tbl, earliest, latest = await log_bounds("orders_history")
        # Read back far enough that a filter still leaves `limit` rows, in the usual case.
        depth = limit * (40 if (status or category) else 2)
        start = {b: max(earliest[b], latest[b] - depth) for b in latest}
        return await scan_log(tbl, start, latest)

    rows = await with_retry(run)
    if status:
        rows = [r for r in rows if r.get("status") == status]
    if category:
        rows = [r for r in rows if (r.get("category") or "").lower() == category.strip().lower()]
    rows.sort(key=lambda r: r.get("event_time") or dt.datetime.min, reverse=True)
    return {"source": "Fluss log scan, tail of fluss.orders.orders_history",
            "count": len(rows[:limit]), "events": plain(rows[:limit])}


@mcp.tool()
async def list_tables() -> dict:
    """List the Fluss tables of the orders pipeline, each with its kind (primary-key table or
    log table), its primary key, and whether it is tiered to the Iceberg lakehouse."""
    async def run():
        admin = (await connection()).get_admin()
        out = []
        for name in sorted(await admin.list_tables(FLUSS_DATABASE)):
            info = await admin.get_table_info(path(name))
            props = info.get_properties() or {}
            out.append({
                "table": f"fluss.{FLUSS_DATABASE}.{name}",
                "kind": "primary-key table" if info.has_primary_key() else "log table",
                "primary_key": info.get_primary_keys() or None,
                "tiered_to_iceberg": props.get("table.datalake.enabled") == "true",
            })
        return out
    return {"tables": await with_retry(run)}


@mcp.tool()
async def describe_table(table: str) -> dict:
    """Describe one Fluss table of the orders pipeline (orders, orders_history or
    product_lookup): its columns and types, primary key, bucket key and count, and its
    table options, including whether it is tiered to Iceberg."""
    name = table.strip().split(".")[-1]

    async def run():
        conn = await connection()
        info = await conn.get_admin().get_table_info(path(name))
        tbl = await conn.get_table(path(name))
        props = {k: v for k, v in (info.get_properties() or {}).items() if not SECRET.search(k)}
        return {
            "table": f"fluss.{FLUSS_DATABASE}.{name}",
            "kind": "primary-key table" if info.has_primary_key() else "log table",
            "columns": [{"name": f.name, "type": str(f.type)} for f in tbl.arrow_schema],
            "primary_key": info.get_primary_keys() or None,
            "bucket_key": info.get_bucket_keys() or None,
            "buckets": info.num_buckets,
            "options": props,
        }
    try:
        return await with_retry(run)
    except Exception as e:
        return {"error": f"Cannot describe {name}: {e}", "hint": "list_tables shows the tables there are."}


@mcp.tool()
async def order_history(order_id: str) -> dict:
    """Every status an order went through, oldest first, with the time of each (for example
    PLACED, then PAID, SHIPPED, DELIVERED). Read with Trino from the Iceberg copy of
    fluss.orders.orders_history, which trails live data by up to a minute: the latest status
    may only be in lookup_order yet. Falls back to scanning the Fluss log if Iceberg has no
    rows for the order."""
    oid = order_id.strip().upper()
    sql = ("SELECT status, event_time, amount, product_id, product_name, category "
           "FROM orders_history WHERE order_id = ? ORDER BY event_time")
    try:
        cols, rows = await asyncio.to_thread(trino_rows, sql, (oid,))
        events = [dict(zip(cols, r)) for r in rows]
        source = "Trino on Iceberg, lakehouse.orders.orders_history"
    except Exception:
        events, source = [], None
    if not events:
        async def run():
            tbl, earliest, latest = await log_bounds("orders_history")
            return await scan_log(tbl, earliest, latest, fluss.col("order_id") == oid, 30.0)
        rows = [r for r in await with_retry(run) if r.get("order_id") == oid]
        rows.sort(key=lambda r: r.get("event_time") or dt.datetime.min)
        events = [{k: r.get(k) for k in ("status", "event_time", "amount", "product_id", "product_name", "category")}
                  for r in rows]
        source = "Fluss log scan of fluss.orders.orders_history (Iceberg had no rows for it yet)"
    if not events:
        return {"found": False, "order_id": oid,
                "hint": "No such order. Order ids look like ORD-1A2B3C4D; recent_orders lists real ones."}
    return {"found": True, "order_id": oid, "source": source, "events": plain(events)}


READ_ONLY = re.compile(r"^\s*(SELECT|WITH|SHOW|DESCRIBE|EXPLAIN)\b", re.I)


@mcp.tool()
async def lake_query(sql: str) -> dict:
    """Run one read-only SQL query with Trino on the Iceberg lakehouse, for totals, trends and
    anything a single lookup cannot answer. Catalog lakehouse, schema orders; the main table
    is orders_history (order_id, customer_id, product_id, product_name, category, status,
    amount, unit_price, event_time in UTC), one row per status event. Count revenue on
    status = 'PLACED' only, since every status repeats the amount. Only SELECT, WITH, SHOW,
    DESCRIBE and EXPLAIN are allowed; at most 50 rows come back. Iceberg trails live data by
    up to a minute."""
    stmt = sql.strip().rstrip(";").strip()
    if ";" in stmt or not READ_ONLY.match(stmt):
        return {"error": "Only one read-only statement (SELECT, WITH, SHOW, DESCRIBE or EXPLAIN) is allowed."}
    try:
        cols, rows = await asyncio.to_thread(trino_rows, stmt)
    except Exception as e:
        return {"error": str(e).splitlines()[0][:500]}
    return {"source": "Trino on Iceberg (catalog lakehouse)", "columns": cols,
            "rows": plain([list(r) for r in rows[:MAX_ROWS]]), "truncated": len(rows) > MAX_ROWS}


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--stdio", action="store_true", help="serve over stdio instead of HTTP")
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8090")))
    args = ap.parse_args()
    if args.stdio:
        mcp.run("stdio")
    else:
        # Reached through Docker's port mapping as localhost:8090, so the Host header is
        # whatever the attendee typed: no DNS-rebinding allow-list to keep in step.
        mcp.run("streamable-http", host="0.0.0.0", port=args.port,
                transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))


if __name__ == "__main__":
    main()
