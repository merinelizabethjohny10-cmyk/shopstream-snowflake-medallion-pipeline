{{ config(materialized='view') }}

SELECT
    O.ORDER_ID,
    O.PRODUCT_ID,
    O.PRODUCT_NAME,
    O.CATEGORY,
    S.CATEGORY_TYPE,
    O.QUANTITY,
    O.UNIT_PRICE,
    O.LINE_AMOUNT

FROM {{ ref('stg_order_items') }} O

LEFT JOIN {{ ref('product_categories') }} S
    ON O.CATEGORY = S.CATEGORY
