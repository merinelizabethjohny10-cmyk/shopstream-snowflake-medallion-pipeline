{{ config(materialized='view') }}

SELECT
    ORDER_ID,
    CUSTOMER_ID,
    ORDER_TS,
    UPPER(TRIM(STATUS)) AS STATUS,
    UPPER(TRIM(PAYMENT_METHOD)) AS PAYMENT_METHOD,
    UPPER(TRIM(CURRENCY)) AS CURRENCY,
    LINE_COUNT,
    UNITS,
    ORDER_TOTAL,
    UPDATED_AT
FROM {{ source('silver', 'orders') }}
