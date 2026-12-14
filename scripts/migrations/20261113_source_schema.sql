-- Additive warehouse-only upgrade. Never run against the application database.
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';
ALTER TABLE raw.menu_items ADD COLUMN IF NOT EXISTS is_recommended BOOLEAN;
ALTER TABLE raw.menu_items ADD COLUMN IF NOT EXISTS revision INTEGER;
ALTER TABLE raw.order_items ADD COLUMN IF NOT EXISTS menu_item_name JSONB;
ALTER TABLE raw.order_items ADD COLUMN IF NOT EXISTS variant_name JSONB;
ALTER TABLE raw.customer_sessions ADD COLUMN IF NOT EXISTS revoked_at TIMESTAMPTZ;

-- Keep historical master records; distinguish them from the current catalog.
ALTER TABLE raw.categories ADD COLUMN IF NOT EXISTS _source_deleted BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE raw.menu_items ADD COLUMN IF NOT EXISTS _source_deleted BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE raw.menu_item_variants ADD COLUMN IF NOT EXISTS _source_deleted BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE raw.menu_item_option_groups ADD COLUMN IF NOT EXISTS _source_deleted BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE raw.menu_item_options ADD COLUMN IF NOT EXISTS _source_deleted BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE raw.tables ADD COLUMN IF NOT EXISTS _source_deleted BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE raw.account ADD COLUMN IF NOT EXISTS _source_deleted BOOLEAN NOT NULL DEFAULT false;

CREATE TABLE IF NOT EXISTS raw.extraction_state (
    pipeline TEXT PRIMARY KEY,
    completed_through TIMESTAMPTZ NOT NULL
);
COMMIT;
