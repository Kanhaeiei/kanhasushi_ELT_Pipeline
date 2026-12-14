-- Synthetic regression for the same normalization expression used by staging.
WITH labels AS (
    SELECT 'Dish (M) [No sauce, Extra rice]'::text AS label, 'Dish (M)'::text AS expected
    UNION ALL SELECT 'Dish (M)', 'Dish (M)'
    UNION ALL SELECT 'Bundle [special] (M)', 'Bundle [special] (M)'
)
SELECT label FROM labels
WHERE regexp_replace(label, '\s+\[[^\[\]]*\]$', '') IS DISTINCT FROM expected
