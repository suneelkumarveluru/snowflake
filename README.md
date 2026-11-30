# Snowflake Engineering Frameworks

A reusable collection of **50 distinct Snowflake frameworks** covering data ingestion, CDC,
incremental processing, dimensional modeling, governance, operations, Snowpark and Cortex AI automation.
Each framework has actual implementation SQL, synthetic data and deterministic verification queries.
The original `DataValidation.sql` and `sql/data_quality_checks.sql` are preserved.

## Architecture

```mermaid
flowchart TD
    A[Source files and events] --> B[Ingestion and Bronze]
    B --> C[CDC and incremental processing]
    C --> D[Quality and reconciliation]
    D --> E[Dimensions and semantic marts]
    E --> F[Analytics and Snowpark]
    D --> Q[Quarantine and replay]
    D --> G[AI triage and human review]
    F --> H[Governed AI summaries and RAG]
    O[Orchestration, audit, security and cost] --> C
    O --> E
```

## Framework catalog

| # | Framework | Main implementation |
|---|---|---|
| 01 | [Bulk file ingestion](frameworks/01_bulk_file_ingestion) | Stage, COPY, file audit, load-history replay |
| 02 | [JSON normalization](frameworks/02_json_normalization) | VARIANT, FLATTEN, typed transforms, reject records |
| 03 | [Streams and tasks CDC](frameworks/03_stream_task_cdc) | Transactional change consumption and deletions |
| 04 | [SCD Type 1](frameworks/04_scd_type1) | Deterministic latest-version MERGE |
| 05 | [SCD Type 2](frameworks/05_scd_type2_history) | Event ledger, tombstones, late history, as-of joins |
| 06 | [Incremental watermark](frameworks/06_watermark_incremental) | Composite checkpoint and atomic update |
| 07 | [Batch ledger](frameworks/07_idempotent_batch_ledger) | Idempotency, manifest conflict and replay control |
| 08 | [Schema evolution](frameworks/08_schema_evolution) | Real CSV schema evolution with name matching |
| 09 | [Data quality engine](frameworks/09_data_quality_engine) | Rule registry, threshold and validation audit |
| 10 | [Reconciliation](frameworks/10_reconciliation) | Missing, extra and mismatched records; aggregate control |
| 11 | [Quarantine replay](frameworks/11_quarantine_replay) | Invalid records, correction and status tracking |
| 12 | [Data contracts](frameworks/12_versioned_data_contracts) | Version registry and canonical mapping |
| 13 | [Transactional outbox](frameworks/13_transactional_outbox) | Atomic event emission and idempotent consumer |
| 14 | [Star schema](frameworks/14_dimensional_star_schema) | Dimensions, fact grain and unknown surrogate keys |
| 15 | [Dynamic tables](frameworks/15_dynamic_tables) | Silver/Gold incremental refresh |
| 16 | [Task DAG](frameworks/16_task_dag) | Multi-stage warehouse orchestration and quality gate |
| 17 | [Snowpark features](frameworks/17_snowpark_features) | Python feature engineering procedure |
| 18 | [Transaction audit](frameworks/18_transaction_audit) | Atomic loads, rollback and persistent failure log |
| 19 | [Time Travel recovery](frameworks/19_time_travel_recovery) | Historical clone and recovery comparison |
| 20 | [Lifecycle archive](frameworks/20_lifecycle_archive) | Policy-driven, transactional, repeatable archiving |
| 21 | [Cost observability](frameworks/21_cost_observability) | Query tags, chargeback, budgets and account usage query |
| 22 | [Dynamic masking](frameworks/22_dynamic_masking) | Column policies protecting sensitive data |
| 23 | [Row access](frameworks/23_row_access_policy) | Mapping-driven region-level policy |
| 24 | [Secure data products](frameworks/24_secure_data_products) | Consent-aware aggregated sharing view |
| 25 | [RBAC entitlements](frameworks/25_rbac_entitlements) | Approved versus observed grants and exception review |
| 26 | [Metadata orchestration](frameworks/26_metadata_orchestration) | Dependencies, state transitions and retry |
| 27 | [Snapshot change detection](frameworks/27_snapshot_change_detection) | Insert, update, delete and unchanged classification |
| 28 | [Semantic metrics](frameworks/28_semantic_metrics) | Governed KPI formulas and dimensional grain |
| 29 | [AI incident triage](frameworks/29_cortex_incident_triage) | Cortex AI_CLASSIFY and human review routing |
| 30 | [AI summarization](frameworks/30_governed_ai_summarization) | Bounded AI_COMPLETE, policy and content-hash approval |
| 31 | [Cortex Search RAG](frameworks/31_cortex_search_rag) | Approved knowledge index, citations and reviewed answer |
| 32 | [AI automation queue](frameworks/32_ai_automation_queue) | Scheduled Cortex worker, bounded batch, retry budget and human review |
| 33 | [Snowpipe ingestion](frameworks/33_snowpipe_ingestion) | File reconciliation, real REST submission, optional external pipe |
| 34 | [Snowpipe Streaming](frameworks/34_snowpipe_streaming) | High-performance SDK, named channels and committed source offsets |
| 35 | [Iceberg lakehouse](frameworks/35_iceberg_lakehouse) | Snowflake-managed Iceberg, MERGE and partitions |
| 36 | [dbt ELT](frameworks/36_dbt_elt) | Actual dbt project, incremental model, data and reconciliation tests |
| 37 | [Airflow DAG](frameworks/37_airflow_orchestration) | Transactional warehouse layers, retries and SQL quality checks |
| 38 | [Disaster recovery](frameworks/38_disaster_recovery) | RPO drill, zero-copy recovery, cross-region failover template |
| 39 | [Native Application](frameworks/39_native_application) | Native App manifest, versioned setup and application roles |
| 40 | [Cortex Analyst](frameworks/40_cortex_analyst) | Semantic view, verified question, REST client with SQL drafts |
| 41 | [Read-only MCP](frameworks/41_readonly_mcp) | Local MCP server and agent workflow with fixed parameterized tools |
| 42 | [Metadata ELT](frameworks/42_metadata_elt) | Registry-driven multi-entity dispatch and atomic MERGE audit |
| 43 | [Automated lineage](frameworks/43_automated_lineage) | Recursive impact analysis and optional ACCESS_HISTORY extraction |
| 44 | [Snowpark ML registry](frameworks/44_snowpark_ml_registry) | Holdout evaluation, model version registration and inference |
| 45 | [Data mesh contracts](frameworks/45_data_mesh_contracts) | Product ownership, SLA, quality and certification |
| 46 | [External tables](frameworks/46_external_tables) | S3 partitions, metadata registration and external table template |
| 47 | [Anomaly alerts](frameworks/47_anomaly_alerts) | Statistical baseline, Snowflake ALERT and review queue |
| 48 | [Vectors and embeddings](frameworks/48_vector_embeddings) | Native cosine similarity, optional Cortex AI_EMBED |
| 49 | [FinOps workload controls](frameworks/49_finops_workload_controls) | Priority/budget admission and resource monitor template |
| 50 | [Versioned CI/CD](frameworks/50_versioned_cicd_migrations) | Checksum-guarded migration runner and release audit |

## Quick start

These are **lab frameworks**, not migrations to execute against production. Each is isolated in
`SF_FRAMEWORKS.F<id>_<slug>` and uses the dedicated `SF_FRAMEWORKS_WH`. They use `CREATE OR REPLACE`
to reset demo objects, so use a sandbox account/database only. The warehouse and AI services can incur charges.

```bash
python tools/run_framework.py --list
python tools/run_framework.py --all --include-advanced     # dry run, no connection
python -m unittest discover -s tests -v
```

For live Snowflake execution, install `requirements.txt` in Python 3.11 or later and configure a named
profile (`connections.toml`) via the Snowflake Python connector; never commit credentials.

```bash
pip install -r requirements.txt
python tools/run_framework.py --framework 01 03 05 09 --connection sandbox \
    --execute --bootstrap --confirm-lab-reset
```

`--bootstrap` creates the lab database and X-Small warehouse if absent; omit it when an administrator
already provisioned them. `--all` skips edition/feature-specific examples by default. Add
`--include-advanced` if your sandbox supports their privileges. `--verify-only` checks an existing lab.

To explicitly run paid Cortex examples after reviewing model availability and access:

```bash
python tools/run_framework.py --framework 29 30 31 32 48 --connection sandbox \
    --execute --confirm-lab-reset --live-ai
```

Without `--live-ai`, the AI modules use deterministic fixtures so CI and verification do not call models.
The reviewed `live.sql` scripts invoke real Snowflake AI functions / search only on approved demo data;
they enforce bounded input, source restrictions and human review. No generated text executes SQL or
changes permissions. See [AI automation](docs/ai-automation.md) and [deployment guidance](docs/deployment.md).

Frameworks 33–50 also include service-specific integration assets (SDK clients, a dbt project, Airflow
DAG, Native App files, a read-only MCP server, a model registry client and migration runner). These are
not automatically provisioned by the common lab runner; see [advanced integrations](docs/advanced-integrations.md)
for prerequisites and commands. Fixture-based verification is labeled separately from live service testing.

## Project standards

- `catalog.json` is the machine-readable framework registry.
- Every folder has `framework.sql` and `verify.sql`; file-ingestion labs also include `setup.sql` and fixtures.
- Every verification returns `TEST` and `PASSED` columns. The runner fails on false/null assertions.
- Default execution is a dry run; real execution requires explicit connection and reset confirmation.
- Tasks start suspended; dynamic tables are suspended after their demo refresh. Cortex Search is removed
  after the paid RAG demo. Review privileges, retention and cost before enabling scheduled workloads.
- GitHub Actions validates framework structure and Python tooling offline. It does not claim live cloud SQL execution.

## Documentation

- [Deployment, privileges and cleanup](docs/deployment.md)
- [Architecture patterns and production limitations](docs/architecture.md)
- [AI automation and governance](docs/ai-automation.md)
- [Advanced integration runbook](docs/advanced-integrations.md)
- [Original data validation SQL](DataValidation.sql)
