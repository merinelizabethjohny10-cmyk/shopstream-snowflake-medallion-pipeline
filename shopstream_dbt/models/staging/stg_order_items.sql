{{ config(materialized='view') }}

SELECT
    ORDER_ID,
    LINE_NO,
    PRODUCT_ID,
    TRIM(PRODUCT_NAME) AS PRODUCT_NAME,
    TRIM(CATEGORY) AS CATEGORY,
    QUANTITY,
    UNIT_PRICE,
    LINE_AMOUNT
FROM {{ source('silver', 'order_items') }}
