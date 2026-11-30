{{ config(materialized='incremental', unique_key='ORDER_ID', incremental_strategy='merge') }}
with incoming as (
 select * from {{ ref('stg_orders') }}
 {% if is_incremental() %}
 where UPDATED_AT >= (select coalesce(max(UPDATED_AT),'1970-01-01'::timestamp_ntz) from {{ this }})
 {% endif %}
), affected as (select distinct ORDER_ID from incoming), all_versions as (
 select s.* from {{ ref('stg_orders') }} s join affected a on s.ORDER_ID=a.ORDER_ID
)
select * from all_versions
qualify row_number() over(partition by ORDER_ID order by UPDATED_AT desc, AMOUNT desc, STATUS desc, CUSTOMER_ID desc)=1
