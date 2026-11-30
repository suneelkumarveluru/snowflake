-- Optional: requires access to SNOWFLAKE.ACCOUNT_USAGE views; data latency applies.
-- Set QUERY_TAG at the beginning of application sessions for accurate attribution.
SELECT a.QUERY_ID,q.WAREHOUSE_NAME,q.QUERY_TAG,TO_DATE(a.START_TIME) WORKLOAD_DATE,
 a.CREDITS_ATTRIBUTED_COMPUTE CREDITS,q.TOTAL_ELAPSED_TIME ELAPSED_MS
 FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY a
 JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q ON a.QUERY_ID=q.QUERY_ID
 WHERE a.START_TIME>=DATEADD('day',-7,CURRENT_TIMESTAMP());
-- Query attribution does not include all warehouse idle or cloud-services costs.
