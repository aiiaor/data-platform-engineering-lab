{{ config(materialized='table') }}

SELECT
    DATE(loaded_at) as report_date,
    restaurant,
    SUM(amount) AS total_amount,
    CURRENT_TIMESTAMP AS updated_at
FROM raw_orders
GROUP BY restaurant, DATE(loaded_at)
