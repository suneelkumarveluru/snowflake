"""Airflow 3 DAG. Deploy only in an approved Airflow sandbox; schedule disabled."""
from datetime import datetime, timedelta, timezone
from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator, SQLCheckOperator

DB_SCHEMA='SF_FRAMEWORKS.F37_AIRFLOW_ORCHESTRATION'
with DAG(dag_id='snowflake_framework_portfolio',start_date=datetime(2026,1,1,tzinfo=timezone.utc),
         schedule=None,catchup=False,max_active_runs=1,default_args={'retries':2,'retry_delay':timedelta(minutes=1)},
         tags=['snowflake','portfolio']) as dag:
    bronze = SQLExecuteQueryOperator(task_id='bronze',conn_id='snowflake_lab',sql=f'CALL {DB_SCHEMA}.LOAD_BRONZE();')
    silver = SQLExecuteQueryOperator(task_id='silver',conn_id='snowflake_lab',sql=f'CALL {DB_SCHEMA}.LOAD_SILVER();')
    check = SQLCheckOperator(task_id='quality',conn_id='snowflake_lab',sql=f'SELECT COUNT(*)>0 AND COUNT(*)=COUNT(DISTINCT ID) FROM {DB_SCHEMA}.SILVER_ORDERS;')
    gold = SQLExecuteQueryOperator(task_id='gold',conn_id='snowflake_lab',sql=f'CALL {DB_SCHEMA}.BUILD_GOLD();')
    reconcile = SQLCheckOperator(task_id='reconcile',conn_id='snowflake_lab',sql=f'SELECT (SELECT SUM(AMOUNT) FROM {DB_SCHEMA}.SILVER_ORDERS)=(SELECT SUM(TOTAL) FROM {DB_SCHEMA}.GOLD_SALES);')
    bronze >> silver >> check >> gold >> reconcile
