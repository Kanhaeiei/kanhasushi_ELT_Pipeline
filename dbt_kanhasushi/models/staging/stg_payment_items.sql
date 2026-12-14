SELECT
    id AS payment_item_id,
    payment_id,
    quantity,
    price,
    quantity * price AS line_total,
    COALESCE(menu_item_name->>'th', menu_item_name->>'en', '') AS receipt_label,
    -- Remove only checkout's terminal option annotation, retaining the SKU/variant.
    regexp_replace(COALESCE(menu_item_name->>'th', menu_item_name->>'en', ''), '\s+\[[^\[\]]*\]$', '') AS base_receipt_label
FROM {{ source('raw', 'payment_items') }}
