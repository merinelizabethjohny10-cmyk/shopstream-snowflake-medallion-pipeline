{{ config(materialized='view') }}

SELECT
    O.*
FROM {{ ref('stg_orders') }} O

LEFT JOIN {{ ref('stg_customers') }} C
    ON O.CUSTOMER_ID = C.CUSTOMER_ID

WHERE C.CUSTOMER_ID IS NULL
