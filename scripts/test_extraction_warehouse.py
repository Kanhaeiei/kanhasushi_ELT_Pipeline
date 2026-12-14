"""Exercise real SQL using temporary tables only; always roll back."""
import re
from pathlib import Path
from psycopg2.extensions import cursor as PgCursor
from scripts import extract_supabase as elt


class TempCursor(PgCursor):
    def execute(self, query, vars=None):
        if isinstance(query, bytes):
            query = query.replace(b'raw.', b'pg_temp.')
        else:
            query = query.replace('raw.', 'pg_temp.')
        return super().execute(query, vars)


def main():
    root = Path(__file__).resolve().parent.parent
    conn = elt.get_warehouse_connection()
    try:
        with conn.cursor(cursor_factory=TempCursor) as cur:
            cur.execute("SET LOCAL statement_timeout='15s'")
            ddl = (root / 'scripts/init_warehouse.sql').read_text()
            for table, body in re.findall(r'CREATE TABLE IF NOT EXISTS raw\.(\w+)\s*\((.*?)\n\);', ddl, re.S):
                cur.execute(f'CREATE TEMP TABLE {table} ({body})')
            migration = (root / 'scripts/migrations/20261113_source_schema.sql').read_text()
            migration = re.sub(r'^(BEGIN|COMMIT);$', '', migration, flags=re.M)
            cur.execute(migration)
            cur.execute(migration)  # Additive upgrade must be rerunnable.
            a, b = '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002'

            def row(table, **values):
                return dict.fromkeys(elt.TABLE_COLUMNS[table].split(',')) | values

            menu = row('menu_items', id=a, name={'th': 'Current menu'}, is_available=True, revision=1, is_recommended=False)
            variant = row('menu_item_variants', id=a, menu_item_id=a, variant_name={'th': 'Current variant'}, regular_price=999, is_available=True)
            elt.upsert_records(cur, 'menu_items', [menu])
            elt.upsert_records(cur, 'menu_item_variants', [variant])
            lines = [row('order_items', id=a, order_id=a, menu_item_variants_id=a, quantity=2, price_at_order=10,
                         menu_item_name={'en': 'Stored name'}, variant_name={'th': 'Stored variant'}),
                     row('order_items', id=b, order_id=b, menu_item_variants_id=a, quantity=1, price_at_order=20)]
            elt.upsert_records(cur, 'order_items', lines)
            elt.upsert_records(cur, 'order_items', lines)

            for model in ('stg_menu_items', 'stg_order_items', 'stg_payment_items'):
                sql = (root / f'dbt_kanhasushi/models/staging/{model}.sql').read_text()
                sql = re.sub(r"\{\{ source\('raw', '(\w+)'\) \}\}", r'pg_temp.\1', sql)
                sql = re.sub(r"\{\{ ref\('(\w+)'\) \}\}", r'pg_temp.\1', sql)
                cur.execute(f'CREATE TEMP VIEW {model} AS {sql}')
            cur.execute('SELECT item_name_th,variant_name_th,line_total FROM pg_temp.stg_order_items WHERE order_item_id=%s', (a,))
            assert cur.fetchone() == ('Stored name', 'Stored variant', 20)
            cur.execute('SELECT item_name_th FROM pg_temp.stg_order_items WHERE order_item_id=%s', (b,))
            assert cur.fetchone()[0] == 'Current menu'
            elt.replace_children(cur, 'order_items', 'order_id', [a], [])
            cur.execute('SELECT count(*),sum(quantity*price_at_order) FROM pg_temp.order_items')
            assert cur.fetchone() == (1, 20)
            payment_line = row('payment_items', id=a, payment_id=a, menu_item_name={'th': 'Dish (M) [No sauce]'}, quantity=1, price=10)
            elt.replace_children(cur, 'payment_items', 'payment_id', [a], [payment_line])
            elt.replace_children(cur, 'payment_items', 'payment_id', [a], [payment_line])
            cur.execute('SELECT count(*),min(base_receipt_label),sum(line_total) FROM pg_temp.stg_payment_items')
            assert cur.fetchone() == (1, 'Dish (M)', 10)
            print('PASS: migration replay, scoped deletion, idempotency, snapshot fallback, stored pricing and receipt normalization')
    finally:
        conn.rollback()
        conn.close()


if __name__ == '__main__':
    main()
