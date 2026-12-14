"""
KanhaSushi Incremental Extractor
Pulls delta records from Supabase REST API and loads raw data into the OLAP Warehouse (PostgreSQL)
"""

import os
import json
import logging
from datetime import datetime, timedelta, timezone
import requests
import psycopg2
from psycopg2.extras import execute_values
from pathlib import Path
# pyrefly: ignore [missing-import]
from dotenv import load_dotenv

env_path = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(dotenv_path=env_path)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY")

WAREHOUSE_HOST = os.getenv("WAREHOUSE_HOST", "warehouse")
WAREHOUSE_PORT = int(os.getenv("WAREHOUSE_PORT", "5432"))
WAREHOUSE_DB = os.getenv("WAREHOUSE_DB", "kanha_analytics")
WAREHOUSE_USER = os.getenv("WAREHOUSE_USER", "kanha_admin")
WAREHOUSE_PASSWORD = os.getenv("WAREHOUSE_PASSWORD", "kanha_secure_password_123")

# Supabase REST API has a URL length limit — batch IDs to avoid 414 URI Too Long
SUPABASE_ID_BATCH_SIZE = 50


def get_warehouse_connection():
    return psycopg2.connect(
        host=WAREHOUSE_HOST,
        port=WAREHOUSE_PORT,
        dbname=WAREHOUSE_DB,
        user=WAREHOUSE_USER,
        password=WAREHOUSE_PASSWORD,
    )


PAGE_SIZE = 1000  # Supabase PostgREST hard cap per request

# Explicit source contract: new source columns cannot silently alter INSERTs.
TABLE_COLUMNS = {
    "categories": "id,name,sort_order,kitchen_type",
    "menu_items": "id,category_id,name,image_url,is_available,is_recommended,revision",
    "menu_item_variants": "id,menu_item_id,variant_name,regular_price,special_price,is_available",
    "menu_item_option_groups": "id,menu_item_id,name,is_required,max_select,sort_order,created_at",
    "menu_item_options": "id,option_group_id,name,sort_order,created_at",
    "tables": "id,table_number,status,created_at",
    "account": "id,email,name,role,created_at",
    "orders": "id,table_id,session_id,status,created_at,updated_at,note,order_seq,order_type",
    "order_items": "id,order_id,menu_item_variants_id,quantity,price_at_order,note,menu_item_name,variant_name",
    "order_item_options": "id,order_item_id,option_group_id,option_id,group_name,option_name,created_at",
    "payments": "id,tables_id,closed_by,total_amount,payment_method,paid_at",
    "payment_items": "id,payment_id,menu_item_name,quantity,price",
}
MASTER_TABLES = tuple(TABLE_COLUMNS)[:7]


def extraction_start(now, checkpoint, lookback_days, since=None):
    if lookback_days <= 0:
        raise ValueError("Lookback must be positive")
    if checkpoint is None and since is None:
        raise ValueError("First load requires an explicit timezone-aware --since")
    start = now - timedelta(days=lookback_days)
    if checkpoint is not None:
        start = min(start, checkpoint.astimezone(timezone.utc) - timedelta(days=1))
    if since is not None:
        if since.tzinfo is None or since >= now:
            raise ValueError("--since must include a timezone and precede this run")
        start = min(start, since.astimezone(timezone.utc))
    return start


def validate_raw_schema(cursor):
    cursor.execute("""SELECT table_name,column_name FROM information_schema.columns
                      WHERE table_schema='raw'""")
    actual = {}
    for table, column in cursor.fetchall():
        actual.setdefault(table, set()).add(column)
    for table, columns in TABLE_COLUMNS.items():
        required = set(columns.split(',')) | {'_ingested_at'}
        if table in MASTER_TABLES:
            required.add('_source_deleted')
        missing = required - actual.get(table, set())
        if missing:
            raise ValueError(f"raw.{table}: missing columns {sorted(missing)}; apply warehouse migration")
    if not {'pipeline', 'completed_through'} <= actual.get('extraction_state', set()):
        raise ValueError("Apply warehouse migration: raw.extraction_state is missing")


def fetch_from_supabase(endpoint: str, params: dict = None) -> list:
    """
    Fetch ALL rows from Supabase REST API using pagination via the Range header.
    Supabase caps each response at 1000 rows — we loop through all pages until done.
    """
    if not SUPABASE_URL or not SUPABASE_KEY:
        raise ValueError("SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY must be set in environment")

    base_headers = {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}",
        "Content-Type": "application/json",
        "Accept-Profile": "public",
        "Prefer": "count=exact",
    }
    url = f"{SUPABASE_URL.rstrip('/')}/rest/v1/{endpoint}"
    all_rows = []
    offset = 0
    total = None
    seen = set()
    params = {**(params or {}), "select": TABLE_COLUMNS[endpoint], "order": "id.asc"}

    while True:
        # Range header: "from-to" (both inclusive), e.g. "0-999" fetches rows 0..999
        range_end = offset + PAGE_SIZE - 1
        headers = {**base_headers, "Range": f"{offset}-{range_end}"}
        response = requests.get(url, headers=headers, params=params, timeout=60)
        if not response.ok:
            # Do not put UUID filters or response records into Airflow logs.
            raise RuntimeError(f"Source read failed for {endpoint}: HTTP {response.status_code}")
        page = response.json()
        count = response.headers.get('Content-Range', '').rsplit('/', 1)[-1]
        if not count.isdigit():
            raise RuntimeError(f"Source did not confirm complete paging for {endpoint}")
        page_total = int(count)
        if total is not None and total != page_total:
            raise RuntimeError(f"Source changed during paging for {endpoint}; retry")
        total = page_total
        for row in page:
            if set(row) != set(TABLE_COLUMNS[endpoint].split(',')) or row.get('id') in seen:
                raise RuntimeError(f"Invalid or duplicate source rows for {endpoint}; retry")
            seen.add(row['id'])

        all_rows.extend(page)
        logging.info(f"  [{endpoint}] fetched page offset={offset}, got {len(page)} rows (total so far: {len(all_rows)})")

        if len(all_rows) == total:
            break
        if not page or len(all_rows) > total:
            raise RuntimeError(f"Incomplete source pages for {endpoint}; retry")
        offset += len(page)

    return all_rows


def fetch_child_records_by_parent_ids(endpoint: str, fk_col: str, parent_ids: list) -> list:
    """
    Fetch child records matching a list of parent IDs, batched to avoid 414 URI Too Long.
    Supabase uses PostgREST `col=in.(id1,id2,...)` filter which is URL-length sensitive.
    """
    all_records = []
    for i in range(0, len(parent_ids), SUPABASE_ID_BATCH_SIZE):
        batch = parent_ids[i: i + SUPABASE_ID_BATCH_SIZE]
        id_list = ",".join(batch)
        records = fetch_from_supabase(endpoint, {
            "select": "*",
            fk_col: f"in.({id_list})",
        })
        all_records.extend(records)
        logging.info(f"Fetched batch {i // SUPABASE_ID_BATCH_SIZE + 1}: {len(records)} rows from {endpoint}")
    return all_records


def upsert_records(cursor, table_name: str, records: list, id_col: str = "id"):
    """Generic idempotent upsert into raw schema"""
    if not records:
        logging.info(f"No records to upsert for {table_name}")
        return

    cols = TABLE_COLUMNS[table_name].split(',')
    if any(set(r) != set(cols) for r in records):
        raise ValueError(f"Source column mismatch for {table_name}")
    # Format JSONB objects as strings for Postgres
    values = []
    for r in records:
        row = []
        for c in cols:
            val = r.get(c)
            if isinstance(val, (dict, list)):
                row.append(json.dumps(val))
            else:
                row.append(val)
        values.append(row)

    col_names = ", ".join(cols)
    non_id_cols = [col for col in cols if col != id_col]
    if non_id_cols:
        update_clause = ", ".join([f"{col} = EXCLUDED.{col}" for col in non_id_cols])
        if table_name in MASTER_TABLES:
            update_clause += ", _source_deleted = false"
        conflict_action = f"DO UPDATE SET {update_clause}, _ingested_at = CURRENT_TIMESTAMP"
    else:
        conflict_action = "DO NOTHING"

    query = f"""
        INSERT INTO raw.{table_name} ({col_names}, _ingested_at)
        VALUES %s
        ON CONFLICT ({id_col}) {conflict_action};
    """

    template = f"({', '.join(['%s'] * len(cols))}, CURRENT_TIMESTAMP)"
    execute_values(cursor, query, values, template=template)
    logging.info(f"Successfully upserted {len(records)} rows into raw.{table_name}")


def replace_children(cursor, table, fk_column, parent_ids, records):
    """Replace only a fully fetched parent scope, including now-empty children."""
    if not parent_ids:
        return
    if table not in TABLE_COLUMNS or fk_column not in TABLE_COLUMNS[table].split(','):
        raise ValueError("Unknown child scope")
    cursor.execute(f"DELETE FROM raw.{table} WHERE {fk_column}=ANY(%s::uuid[])", (parent_ids,))
    upsert_records(cursor, table, records)


def run_extraction(watermark_lookback_days: int = 10, since=None):
    """Commit raw data and a durable checkpoint together; failed loads advance neither."""
    run_until = datetime.now(timezone.utc)
    conn = get_warehouse_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout='30s'")
            cur.execute("SET LOCAL lock_timeout='5s'")
            cur.execute("SELECT pg_try_advisory_xact_lock(hashtext('kanhasushi_raw_extraction'))")
            if not cur.fetchone()[0]:
                raise RuntimeError("Another extraction is active; retry later")
            validate_raw_schema(cur)
            cur.execute("SELECT completed_through FROM raw.extraction_state WHERE pipeline='sales'")
            state = cur.fetchone()
            start = extraction_start(run_until, state[0] if state else None, watermark_lookback_days, since)
            lookback_date = start.isoformat()
            logging.info("Extraction UTC window: %s through %s", lookback_date, run_until.isoformat())
            # 1. Master / Dimension Tables (Full snapshot extraction — no watermark needed)
            for tbl in MASTER_TABLES:
                data = fetch_from_supabase(tbl, {"select": "*"})
                if not data and tbl not in ('menu_item_option_groups', 'menu_item_options'):
                    cur.execute(f"SELECT EXISTS(SELECT 1 FROM raw.{tbl})")
                    if cur.fetchone()[0]:
                        raise RuntimeError(f"Unexpected empty master snapshot: {tbl}; investigate before reconciliation")
                upsert_records(cur, tbl, data)
                cur.execute(f"UPDATE raw.{tbl} SET _source_deleted=true WHERE NOT(id=ANY(%s::uuid[]))",
                            ([r['id'] for r in data],))

            # 2. Transactional Tables (Incremental Watermarking by updated_at / paid_at)

            # Orders: fetch those updated within watermark window
            orders = fetch_from_supabase("orders", {
                "select": "*",
                "updated_at": f"gte.{lookback_date}",
                "and": f"(updated_at.lt.{run_until.isoformat()})",
            })
            # Recheck known rows by ID, so deletion is never inferred from a time filter.
            # Old unpaid orders remain eligible for edits/deletion beyond the lookback.
            cur.execute("""SELECT id,status FROM raw.orders WHERE updated_at >= %s
                           OR status IN ('pending','preparing','done')""", (start.replace(tzinfo=None),))
            candidates = {str(i): status for i, status in cur.fetchall()}
            found = {r['id'] for r in orders}
            rechecked = fetch_child_records_by_parent_ids('orders', 'id', sorted(candidates.keys() - found))
            orders.extend(rechecked)
            found.update(r['id'] for r in rechecked)
            deleted = sorted(candidates.keys() - found)
            if any(candidates[i] == 'paid' for i in deleted):
                raise RuntimeError("A previously paid order disappeared; manual reconciliation required")
            if deleted:
                cur.execute("""DELETE FROM raw.order_item_options WHERE order_item_id IN
                               (SELECT id FROM raw.order_items WHERE order_id=ANY(%s::uuid[]))""", (deleted,))
                cur.execute("DELETE FROM raw.order_items WHERE order_id=ANY(%s::uuid[])", (deleted,))
                cur.execute("DELETE FROM raw.orders WHERE id=ANY(%s::uuid[])", (deleted,))
                logging.info("Reconciled %d deleted unpaid orders", len(deleted))
            upsert_records(cur, "orders", orders)

            if orders:
                order_ids = [str(o["id"]) for o in orders]
                logging.info(f"Fetching order_items for {len(order_ids)} orders (batched)...")
                # BATCH the child lookup — avoid 414 URI Too Long with hundreds of UUIDs
                order_items = fetch_child_records_by_parent_ids("order_items", "order_id", order_ids)
                item_ids = [str(i['id']) for i in order_items]
                options = fetch_child_records_by_parent_ids('order_item_options', 'order_item_id', item_ids)
                # Include previous item IDs to remove options of deleted lines too.
                cur.execute("SELECT id FROM raw.order_items WHERE order_id=ANY(%s::uuid[])", (order_ids,))
                previous_ids = [str(r[0]) for r in cur.fetchall()]
                replace_children(cur, 'order_item_options', 'order_item_id', sorted(set(item_ids + previous_ids)), options)
                replace_children(cur, 'order_items', 'order_id', order_ids, order_items)

            # Payments: paid within watermark window
            payments = fetch_from_supabase("payments", {
                "select": "*",
                "paid_at": f"gte.{lookback_date}",
                "and": f"(paid_at.lt.{run_until.isoformat()})",
            })
            upsert_records(cur, "payments", payments)

            if payments:
                payment_ids = [str(p["id"]) for p in payments]
                logging.info(f"Fetching payment_items for {len(payment_ids)} payments (batched)...")
                # BATCH the child lookup
                payment_items = fetch_child_records_by_parent_ids("payment_items", "payment_id", payment_ids)
                replace_children(cur, 'payment_items', 'payment_id', payment_ids, payment_items)

            cur.execute("""INSERT INTO raw.extraction_state(pipeline,completed_through) VALUES('sales',%s)
                           ON CONFLICT(pipeline) DO UPDATE SET completed_through=EXCLUDED.completed_through""",
                        (run_until,))

        conn.commit()
        logging.info("Extraction and Loading to Raw schema completed successfully.")
    except Exception as e:
        conn.rollback()
        logging.error("Extraction rolled back (%s); checkpoint unchanged", type(e).__name__)
        if isinstance(e, (psycopg2.Error, requests.RequestException)):
            raise RuntimeError(f"Extraction failed ({type(e).__name__}); no data or checkpoint committed") from None
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--since', type=datetime.fromisoformat, help='Explicit UTC/offset overlap start for recovery')
    args = parser.parse_args()
    run_extraction(since=args.since)
