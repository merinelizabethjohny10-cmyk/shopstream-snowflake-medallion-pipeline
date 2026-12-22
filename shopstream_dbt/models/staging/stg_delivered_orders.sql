{% set target_status = 'DELIVERED' %}

{{ config(materialized='view') }}

SELECT
    ORDER_ID,
    CUSTOMER_ID,
    ORDER_TS,
    STATUS,
    ORDER_TOTAL
FROM {{ ref('int_valid_orders') }}
WHERE STATUS = '{{ target_status }}'
