{{ config(materialized='view') }}

SELECT
    {{ dbt_utils.generate_surrogate_key(['CUSTOMER_ID', 'EMAIL']) }} AS CUSTOMER_KEY,
    CUSTOMER_ID,
    FULL_NAME,
    EMAIL,
    CITY,
    STATE

FROM {{ ref('stg_customers') }}
