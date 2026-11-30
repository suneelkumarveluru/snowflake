select ORDER_ID,CUSTOMER_ID,AMOUNT,upper(STATUS) STATUS,UPDATED_AT
from {{ source('orders_lab','RAW_ORDERS') }}
where ORDER_ID is not null and AMOUNT >= 0
