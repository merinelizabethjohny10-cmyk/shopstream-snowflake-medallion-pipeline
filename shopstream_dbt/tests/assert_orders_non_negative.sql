SELECT
    ORDER_ID,
    ORDER_TOTAL
FROM {{ ref('stg_orders') }}
WHERE ORDER_TOTAL < 0
