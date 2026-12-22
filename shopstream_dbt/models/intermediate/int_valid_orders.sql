{{ config(materialized='view') }}

SELECT
    O.*
FROM {{ ref('stg_orders') }} O

INNER JOIN {{ ref('stg_customers') }} C
    ON O.CUSTOMER_ID = C.CUSTOMER_ID
