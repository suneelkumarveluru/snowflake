# Production design patterns and tradeoffs

## Map frameworks to a real data platform

| Stage | Frameworks | Design decision |
|---|---|---|
| Landing | 01, 02, 08, 12 | Persist immutable source files; normalize JSON and govern schema changes |
| Incremental | 03–07, 13, 27 | Choose streams for Snowflake-native CDC, ledger for replayable events, watermark for ordered source delivery |
| Trust | 09–11, 18 | Reject invalid records, reconcile at entity and aggregate grain, commit only successful loads |
| Model | 05, 14, 15, 17, 28 | SCD2 for point-in-time links, dimensional facts, dynamic refresh, warehouse-native features |
| Orchestrate | 16, 26 | Explicit DAG dependencies, retry state and quality gate; enable schedules only after SLA review |
| Operate | 19–21 | Time Travel clones, safe archival and chargeback; add alerts with approved destinations |
| Govern | 22–25 | Masking, role mappings, secure data products and entitlement drift review |
| AI | 29–32 | Restricted inputs, durable workflow queue and human approval; materialize output before consumption |
| Advanced ingestion | 33–35, 46 | Asynchronous file pipe, named streaming channels and lakehouse/external table interoperability |
| Ecosystem integration | 36–40, 44 | dbt, Airflow, replication, Native Apps, semantic view and model registry |
| Architecture governance | 41–43, 45, 47–50 | Bounded MCP, registry dispatch, lineage, data mesh, alerts, vector search, FinOps and CI/CD |

## Correctness and constraints

- Standard Snowflake primary and unique constraints are usually informational; use deterministic
  deduplication, one writer per logical table, and explicit invariant checks. Multi-writer concurrency
  requires additional locking/serialization or appropriate enforced-key storage design.
- A watermark assumes globally ordered timestamp/sequence; late deliveries below it can be missed.
  Use the immutable event ledger, stream or overlap windows when source ordering is not guaranteed.
- A standard stream offset advances when consumed by successful DML, not by ordinary SELECT. Monitor
  staleness and retention. Maintain stable source business keys or handle key-changing updates explicitly.
- Reconciliation demos intentionally repair only their isolated synthetic authoritative mirror. In
  production require data-owner approval for corrections and deletes, and retain audit history.
- Snowflake SCD2 history derives validity intervals using all events. At scale, materialize affected-key
  timelines and benchmark clustering, pruning and consumption latency.
- Cost attribution does not include warehouse idle time and all cloud-services charges. Reconcile
  usage with billing and account usage data. Do not use fixture values as actual account spending.
- Metadata-driven orchestration is a single-dispatcher reference implementation. Add a durable queue,
  retry backoff, leases, cycle detection and alerts for multi-worker operation.
- Dynamic table refreshes and secure views simplify lineage and access, but can incur compute costs.
  Measure freshness and query cost; use explicit role grants and approved consumers.
