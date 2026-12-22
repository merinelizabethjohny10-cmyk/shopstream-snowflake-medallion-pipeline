{{ config(materialized='view') }}

SELECT
    CUSTOMER_ID,
    TRIM(FIRST_NAME) AS FIRST_NAME,
    TRIM(LAST_NAME) AS LAST_NAME,
    CONCAT(
        TRIM(FIRST_NAME),
        ' ',
        TRIM(LAST_NAME)
    ) AS FULL_NAME,
    {{ clean_string('EMAIL') }} AS EMAIL,
    {{ clean_string('CITY') }} AS CITY,
    {{ clean_string('STATE') }} AS STATE,
    SIGNUP_DATE,
    UPDATED_AT
FROM {{ source('silver', 'customers') }}
