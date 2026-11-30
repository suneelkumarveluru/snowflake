-- Optional actual semantic view; run after framework.sql in the lab schema.
CREATE OR REPLACE SEMANTIC VIEW SALES_SEMANTIC
 TABLES (sales AS APPROVED_SALES PRIMARY KEY (ORDER_ID))
 FACTS (sales.order_amount AS AMOUNT)
 DIMENSIONS (sales.region AS REGION, sales.order_date AS ORDER_DATE)
 METRICS (sales.paid_revenue AS SUM(sales.order_amount),sales.paid_order_count AS COUNT(sales.order_amount));
DESCRIBE SEMANTIC VIEW SALES_SEMANTIC;
