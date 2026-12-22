{{ config(
    materialized='incremental',
    unique_key='ORDER_ID'
) }}

SELECT
    ORDER_ID,
    CUSTOMER_ID,
    ORDER_TS,
    STATUS,
    PAYMENT_METHOD,
    CURRENCY,
    LINE_COUNT,
    UNITS,
    ORDER_TOTAL,
    UPDATED_AT

FROM {{ ref('int_valid_orders') }}

{% if is_incremental() %}

WHERE UPDATED_AT >= (
    SELECT DATEADD(
        day,
        -3,
        COALESCE(MAX(UPDATED_AT), '1900-01-01')
    )
    FROM {{ this }}
)

{% endif %}
