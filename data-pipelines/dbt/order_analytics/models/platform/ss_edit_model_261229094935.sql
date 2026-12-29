{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key=['order_id']) }}

select 2 as order_id
