CREATE OR REPLACE TABLE SALES_EVENTS(CUSTOMER_ID VARCHAR,ORDER_ID VARCHAR,ORDER_DATE DATE,AMOUNT NUMBER(12,2),STATUS VARCHAR);
INSERT INTO SALES_EVENTS VALUES('C1','O1','2026-01-01',20,'PAID'),('C1','O2','2026-01-03',40,'PAID'),('C2','O3','2026-01-02',15,'PAID'),('C1','O4','2026-01-04',100,'CANCELLED');
CREATE OR REPLACE PROCEDURE BUILD_FEATURES(AS_OF_DATE DATE) RETURNS VARCHAR LANGUAGE PYTHON
 RUNTIME_VERSION='3.11' PACKAGES=('snowflake-snowpark-python') HANDLER='run' EXECUTE AS CALLER AS
$$
from snowflake.snowpark import functions as F

def run(session, as_of_date):
    events = session.table('SALES_EVENTS').filter(
        (F.col('STATUS') == F.lit('PAID')) & (F.col('ORDER_DATE') <= F.lit(as_of_date)))
    features = events.group_by('CUSTOMER_ID').agg(
        F.count_distinct('ORDER_ID').alias('ORDER_COUNT'),
        F.sum('AMOUNT').alias('TOTAL_SPEND'),
        F.avg('AMOUNT').alias('AVG_ORDER_VALUE'),
        F.max('ORDER_DATE').alias('LAST_ORDER_DATE'))
    features = features.with_column('AS_OF_DATE', F.lit(as_of_date)).with_column(
        'RECENCY_DAYS', F.datediff('day', F.col('LAST_ORDER_DATE'), F.col('AS_OF_DATE')))
    features.write.mode('overwrite').save_as_table('CUSTOMER_FEATURES')
    return 'SUCCESS'
$$;
CALL BUILD_FEATURES('2026-01-05'::DATE);
