WITH source AS (
    SELECT * FROM {{ source('raw', 'order_items') }}
),

renamed AS (
    SELECT
        s.id AS order_item_id,
        s.order_id,
        s.menu_item_variants_id AS variant_id,
        s.quantity,
        s.price_at_order AS unit_price,
        (s.quantity * s.price_at_order) AS line_total,
        s.note AS item_note,
        COALESCE(NULLIF(s.menu_item_name->>'th', ''), NULLIF(s.menu_item_name->>'en', ''), m.item_name_th, 'Unknown') AS item_name_th,
        COALESCE(NULLIF(s.menu_item_name->>'en', ''), NULLIF(s.menu_item_name->>'th', ''), m.item_name_en, 'Unknown') AS item_name_en,
        COALESCE(NULLIF(s.variant_name->>'th', ''), NULLIF(s.variant_name->>'en', ''), m.variant_name_th, 'Regular') AS variant_name_th,
        COALESCE(NULLIF(s.variant_name->>'en', ''), NULLIF(s.variant_name->>'th', ''), m.variant_name_en, 'Regular') AS variant_name_en,
        s.menu_item_name IS NOT NULL AS has_name_snapshot
    FROM source s
    LEFT JOIN {{ ref('stg_menu_items') }} m ON s.menu_item_variants_id = m.variant_id
)

SELECT * FROM renamed
