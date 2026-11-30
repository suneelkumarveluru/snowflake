select CUSTOMER_ID,sum(iff(STATUS='PAID',AMOUNT,0)) PAID_SALES
from {{ ref('fact_orders') }} group by CUSTOMER_ID
