{{ config(materialized='table') }}

SELECT restaurant, COUNT(*)::integer AS order_count, SUM(amount) AS total_amount
FROM public.raw_orders
GROUP BY restaurant
