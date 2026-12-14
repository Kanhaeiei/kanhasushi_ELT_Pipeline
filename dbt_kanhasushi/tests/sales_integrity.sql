-- Return violations only. Existing missing-line orders/zero receipts are separate exceptions.
SELECT 'invalid_order_line' AS issue, count(*) AS violations
FROM {{ ref('fact_order_items') }}
WHERE quantity <= 0 OR unit_price < 0 OR unit_price::text IN ('NaN','Infinity','-Infinity')
   OR line_total IS DISTINCT FROM quantity * unit_price
HAVING count(*) > 0
UNION ALL
SELECT 'invalid_payment', count(*) FROM {{ ref('fact_payments') }}
WHERE total_amount < 0 OR total_amount::text IN ('NaN','Infinity','-Infinity') HAVING count(*) > 0
UNION ALL
SELECT 'missing_order_or_variant', count(*) FROM {{ source('raw', 'order_items') }} i
LEFT JOIN {{ source('raw', 'orders') }} o ON o.id=i.order_id
LEFT JOIN {{ ref('dim_menu_item') }} m ON m.variant_id=i.menu_item_variants_id
WHERE o.id IS NULL OR m.variant_id IS NULL HAVING count(*) > 0
UNION ALL
SELECT 'orphan_order_option', count(*) FROM {{ ref('stg_order_item_options') }} x
LEFT JOIN {{ source('raw', 'order_items') }} i ON i.id=x.order_item_id
WHERE i.id IS NULL HAVING count(*) > 0
UNION ALL
SELECT 'receipt_item_mismatch', count(*) FROM {{ source('raw', 'payments') }} p
JOIN (SELECT payment_id,sum(line_total) AS amount FROM {{ ref('stg_payment_items') }} GROUP BY payment_id) i ON i.payment_id=p.id
WHERE i.amount IS DISTINCT FROM p.total_amount HAVING count(*) > 0
UNION ALL
SELECT 'raw_mart_payment_mismatch', 1
WHERE (SELECT count(*) FROM {{ source('raw', 'payments') }}) <> (SELECT count(*) FROM {{ ref('fact_payments') }})
   OR (SELECT sum(total_amount) FROM {{ source('raw', 'payments') }}) IS DISTINCT FROM (SELECT sum(total_amount) FROM {{ ref('fact_payments') }})
UNION ALL
SELECT 'raw_mart_line_mismatch', 1
WHERE (SELECT count(*) FROM {{ source('raw', 'order_items') }}) <> (SELECT count(*) FROM {{ ref('fact_order_items') }})
   OR (SELECT sum(quantity*price_at_order) FROM {{ source('raw', 'order_items') }}) IS DISTINCT FROM (SELECT sum(line_total) FROM {{ ref('fact_order_items') }})
