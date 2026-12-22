{{ config(materialized='table') }}

SELECT
    CUSTOMER_ID,
    FULL_NAME,
    EMAIL,
    CITY,
    STATE,
    COUNT(ORDER_ID) AS TOTAL_ORDERS,
    SUM(REVENUE_AMOUNT) AS TOTAL_REVENUE,
    MAX(ORDER_TS) AS LAST_ORDER_DATE

FROM {{ ref('int_customer_orders') }}

GROUP BY
    CUSTOMER_ID,
    FULL_NAME,
    EMAIL,
    CITY,
    STATE
