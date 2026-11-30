select * from (select sum(PAID_SALES) actual from {{ ref('customer_sales') }}) a
cross join (select sum(iff(STATUS='PAID',AMOUNT,0)) expected from {{ ref('fact_orders') }}) e
where not equal_null(actual,expected)
