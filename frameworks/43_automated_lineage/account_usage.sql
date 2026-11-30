-- Optional Enterprise Edition ACCESS_HISTORY extraction. Restrict telemetry access and account for latency.
SELECT DISTINCT s.VALUE:objectName::VARCHAR SOURCE_NODE,t.VALUE:objectName::VARCHAR TARGET_NODE,a.QUERY_ID
 FROM SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY a,
 LATERAL FLATTEN(INPUT=>a.DIRECT_OBJECTS_ACCESSED) s,
 LATERAL FLATTEN(INPUT=>a.OBJECTS_MODIFIED) t
 WHERE a.QUERY_START_TIME>=DATEADD('day',-7,CURRENT_TIMESTAMP())
 AND SOURCE_NODE IS NOT NULL AND TARGET_NODE IS NOT NULL AND SOURCE_NODE<>TARGET_NODE;
-- Merge reviewed edges into the graph; a read/write association alone is not proof of column-level semantics.
