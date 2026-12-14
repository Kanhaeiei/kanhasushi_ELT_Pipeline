"""Synthetic regression tests: no source requests or persistent warehouse writes."""
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

from scripts import extract_supabase as elt


class ExtractionTests(unittest.TestCase):
    def test_outage_checkpoint_and_explicit_overlap(self):
        now = datetime(2026, 11, 13, tzinfo=timezone.utc)
        checkpoint = now - timedelta(days=12)
        self.assertEqual(elt.extraction_start(now, checkpoint, 10), checkpoint - timedelta(days=1))
        earlier = now - timedelta(days=20)
        self.assertEqual(elt.extraction_start(now, checkpoint, 10, earlier), earlier)
        with self.assertRaises(ValueError):
            elt.extraction_start(now, None, 10)
        with self.assertRaises(ValueError):
            elt.extraction_start(now, None, 10, datetime(2026, 11, 1))

    @patch.object(elt, 'SUPABASE_URL', 'https://example.invalid')
    @patch.object(elt, 'SUPABASE_KEY', 'synthetic')
    @patch.object(elt.requests, 'get')
    def test_paging_is_sorted_counted_and_rejects_incomplete_results(self, get):
        def page(ids, total):
            response = Mock(ok=True, headers={'Content-Range': f'0-1/{total}'})
            response.json.return_value = [dict.fromkeys(elt.TABLE_COLUMNS['categories'].split(','), None) | {'id': i} for i in ids]
            return response
        get.side_effect = [page(['one'], 2), page(['two'], 2)]
        self.assertEqual(len(elt.fetch_from_supabase('categories')), 2)
        self.assertEqual(get.call_args.kwargs['params']['order'], 'id.asc')
        get.side_effect = [page(['one'], 2), page([], 2)]
        with self.assertRaisesRegex(RuntimeError, 'Incomplete'):
            elt.fetch_from_supabase('categories')
        get.side_effect = [page(['one'], 2), page(['one'], 2)]
        with self.assertRaisesRegex(RuntimeError, 'duplicate'):
            elt.fetch_from_supabase('categories')
        get.side_effect = [page(['one'], 2), page(['two'], 3)]
        with self.assertRaisesRegex(RuntimeError, 'changed'):
            elt.fetch_from_supabase('categories')

    def test_empty_child_snapshot_clears_only_selected_parents(self):
        cursor = Mock()
        elt.replace_children(cursor, 'order_items', 'order_id', ['synthetic-parent'], [])
        query, args = cursor.execute.call_args.args
        self.assertIn('WHERE order_id=ANY', query)
        self.assertEqual(args, (['synthetic-parent'],))
        cursor.reset_mock()
        elt.replace_children(cursor, 'order_items', 'order_id', [], [])
        cursor.execute.assert_not_called()

    def test_missing_raw_column_fails_preflight(self):
        cur = Mock()
        cur.fetchall.return_value = [(table, col) for table, columns in elt.TABLE_COLUMNS.items()
                                    for col in columns.split(',') + ['_ingested_at', '_source_deleted']
                                    if not (table == 'menu_items' and col == 'revision')]
        with self.assertRaisesRegex(ValueError, 'revision'):
            elt.validate_raw_schema(cur)

    @patch.object(elt, 'get_warehouse_connection')
    @patch.object(elt, 'validate_raw_schema')
    @patch.object(elt, 'fetch_from_supabase')
    @patch.object(elt, 'upsert_records')
    def test_disappeared_paid_order_is_never_deleted(self, upsert, fetch, validate, connect):
        conn = connect.return_value
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [(True,), (datetime(2026, 11, 1, tzinfo=timezone.utc),)]
        cur.fetchall.return_value = [('synthetic-paid-order', 'paid')]
        fetch.side_effect = lambda table, params=None: ([dict.fromkeys(elt.TABLE_COLUMNS[table].split(',')) | {'id': 'synthetic'}]
                                                       if table in elt.MASTER_TABLES else [])
        with self.assertRaisesRegex(RuntimeError, 'previously paid'):
            elt.run_extraction()
        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()
        self.assertFalse(any(c.args[0].startswith('DELETE') for c in cur.execute.call_args_list))

    @patch.object(elt, 'get_warehouse_connection')
    @patch.object(elt, 'validate_raw_schema')
    @patch.object(elt, 'fetch_from_supabase', side_effect=RuntimeError('Synthetic source failure'))
    def test_failure_rolls_back_without_advancing_checkpoint(self, fetch, validate, connect):
        conn = connect.return_value
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [(True,), (datetime(2026, 11, 1, tzinfo=timezone.utc),)]
        with self.assertRaisesRegex(RuntimeError, 'Synthetic'):
            elt.run_extraction()
        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()
        self.assertFalse(any('INSERT INTO raw.extraction_state' in c.args[0] for c in cur.execute.call_args_list))


if __name__ == '__main__':
    unittest.main()
