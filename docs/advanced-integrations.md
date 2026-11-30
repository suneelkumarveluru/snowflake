# Advanced frameworks 33–50: integration guide

Run each framework's `framework.sql` and `verify.sql` through the common runner first. That verifies
its Snowflake-native lab or deterministic reference fixture. The optional integrations below require
their own access, dependencies, deployment environment, and live verification. Do not confuse the
reference fixtures with a test of a real external service. All optional usage is scoped to sandbox data.

| ID | Live integration | Setup and smoke test |
|---|---|---|
| 33 | Snowpipe file REST API | Configure approved stage/integration, uncomment and review `integration.sql`; submit immutable relative filenames with `submit_files.py --account org-account --execute batch1/a.jsonl`; verify actual COPY_HISTORY before committing batch. Set an authorized short-lived `SNOWPIPE_JWT` externally. |
| 34 | Snowpipe Streaming high-performance Python SDK | Run `integration.sql`; install the high-performance Python SDK per Snowflake's SDK installation instructions, configure a private profile, and run `python stream_client.py --profile /private/profile.json --execute`. Check `LIVE_STREAM_METRICS`; replay should not reappend committed offsets. Use one active writer per named channel. |
| 35 | Iceberg | Run with `--include-advanced`; managed Iceberg storage is used by default. The external-volume template documents approved customer-managed storage. |
| 36 | dbt | Run the fixture, install compatible dbt-snowflake, configure the example profile privately, then `dbt build` from the dbt directory. Append synthetic updates and verify incremental semantics. |
| 37 | Airflow | Configure the `snowflake_lab` connection in a private Airflow 3 environment, install matching common-SQL/Snowflake providers, deploy the DAG and manually trigger. Schedule is disabled. |
| 38 | Cross-region disaster recovery | Local recovery drill is runnable. The separate failover template requires Business Critical or higher, approved account pair, residency review and replication rights. Do not activate a failover/promote without coordinated change approval. |
| 39 | Native App | Review `app/manifest.yml`, `setup.sql` and package template; stage the files, create a private package/version, install in a test account and verify the app role's KPI access. No public release. |
| 40 | Cortex Analyst | Run `integration.sql` with semantic-view privileges. Obtain an approved auth token externally (`SNOWFLAKE_ANALYST_TOKEN`), then use `analyst_client.py --account org-account --question 'Which region has most paid revenue?' --execute`. The returned SQL is a draft only. |
| 41 | MCP | Run the lab, install MCP SDK + Connector, set a named **read-only** Snowflake connection, start `server.py` via stdio or run `agent_example.py`. Verify only the two fixed tools are advertised. |
| 42 | Registry-driven ELT | Call `RUN_ENABLED()` after loading sample stage rows. The dispatch list is static/allowlisted; do not treat uncontrolled metadata as executable SQL. |
| 43 | Lineage | Run the recursive graph. Optional Account Usage query requires ACCESS_HISTORY access and Enterprise Edition. Review read–write associations before merging lineage. |
| 44 | Model Registry | `train_register.py --connection sandbox` trains on synthetic TRAIN rows and evaluates separate TEST rows. Add `--register --version V1` only to create an approved version. Verify holdout MAE and registry predictions. |
| 45 | Data mesh | Update product releases and run health/certification checks; only certified data appears in the catalog. |
| 46 | External tables | Configure an approved external storage integration and Parquet layout; review and uncomment the template, refresh registration and reconcile against the source manifest. |
| 47 | Alerts | Explicit `--include-advanced`; the alert is suspended. Operators may separately resume it after cost and notification review. Default action writes a review table, never sends an external message. |
| 48 | Vector embeddings | Native synthetic vectors verify ordering. Run with `--live-ai` only for paid AI_EMBED calls on the bounded approved corpus. |
| 49 | FinOps | Review workload admission policy and optional resource monitor template. Use a dedicated warehouse; monitors do not provide strict instant ceilings or cover all serverless credits. |
| 50 | Release automation | `migrate.py` prints a SHA-256 plan; `--connection sandbox --execute` applies forward-only idempotent migrations and records the release ledger. Refuses checksum drift and non-prefix history. |

## Production decision record

- Snowpipe REST acknowledgement records acceptance, not file ingestion success. Reconcile actual rows and file status.
- Streaming source offsets must be durable and ordered within a partition; a gap should halt processing or require
  explicit source replay policy. Keep a single writer per named channel; do not drop channels after failures.
- dbt and Airflow deploy separately; orchestration retries are only safe where each procedure is idempotent.
- Native app packaging, external integration creation, account failover, and warehouse resource-monitor changes require
  a separate approved administrative action; templates with placeholders are deliberately not executed by the common runner.
- MCP uses a fixed tool list, parameter bindings, read-only role, row limits and statement timeout. Do not add a generic
  execute-SQL tool or route unreviewed generated SQL into a production connection.
- Model registration is a separate explicit write after holdout evaluation. Model inference is not a serving deployment.
- Account Usage views can lag and need scoped telemetry privileges. File, run, model and release ledgers must be retained
  according to company policy. Before real deployments, implement environment isolation and rollback/forward-fix procedures.

## Official documentation

- [Snowpipe REST API](https://docs.snowflake.com/en/user-guide/data-load-snowpipe-rest-apis)
- [Streaming Python SDK](https://docs.snowflake.com/en/user-guide/snowpipe-streaming-sdk-python/reference/latest/api/snowflake/ingest/streaming/index)
- [Apache Iceberg tables](https://docs.snowflake.com/en/user-guide/tables-iceberg-create)
- [Native App setup scripts](https://docs.snowflake.com/en/developer-guide/native-apps/creating-setup-script)
- [Cortex Analyst REST API](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-analyst/rest-api)
- [Model Registry scikit-learn](https://docs.snowflake.com/en/developer-guide/snowflake-ml/model-registry/built-in-models/scikit-learn)
