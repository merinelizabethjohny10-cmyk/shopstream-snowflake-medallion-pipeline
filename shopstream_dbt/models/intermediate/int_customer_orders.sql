{{ config(materialized='view') }}

SELECT
    C.CUSTOMER_ID,
    C.FULL_NAME,
    C.EMAIL,
    C.CITY,
    C.STATE,
    O.ORDER_ID,
    O.ORDER_TS,
    O.STATUS,
    O.PAYMENT_METHOD,
    O.ORDER_TOTAL,
    CASE
        WHEN O.STATUS = 'DELIVERED' THEN O.ORDER_TOTAL
        ELSE 0
    END AS REVENUE_AMOUNT

FROM {{ ref('stg_customers') }} C

LEFT JOIN {{ ref('int_valid_orders') }} O
    ON C.CUSTOMER_ID = O.CUSTOMER_ID
