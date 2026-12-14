-- Separate option grain: never join directly into item-value aggregates.
SELECT
    id AS order_item_option_id,
    order_item_id,
    option_group_id,
    option_id,
    COALESCE(group_name->>'th', group_name->>'en', 'Unknown') AS group_name_th,
    COALESCE(group_name->>'en', group_name->>'th', 'Unknown') AS group_name_en,
    COALESCE(option_name->>'th', option_name->>'en', 'Unknown') AS option_name_th,
    COALESCE(option_name->>'en', option_name->>'th', 'Unknown') AS option_name_en
FROM {{ source('raw', 'order_item_options') }}
