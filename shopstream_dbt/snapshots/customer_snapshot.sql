{% snapshot customer_snapshot %}

{{
    config(
        target_schema='DBT_DEV',
        unique_key='CUSTOMER_ID',
        strategy='check',
        check_cols=['FIRST_NAME', 'LAST_NAME', 'EMAIL', 'CITY', 'STATE']
    )
}}

SELECT
    CUSTOMER_ID,
    FIRST_NAME,
    LAST_NAME,
    EMAIL,
    CITY,
    STATE
FROM {{ ref('stg_customers') }}

{% endsnapshot %}
