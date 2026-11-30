# Snowflake Cortex AI automation

Frameworks 29–32 include both deterministic fixture-mode verification and actual optional live Cortex
SQL. Fixture mode does not require an AI-enabled account. Live mode is deliberately opt-in and billable.

## AI workflow

```mermaid
flowchart TD
    A[Approved synthetic inputs] --> B[Bounded input table]
    B --> C[Classification, completion or search]
    C --> D[Draft or recommendation]
    D --> E[Human review]
    E --> F[Approved routing or publication]
    E --> G[Rejected or pending draft]
```

| Framework | Live capability | Control |
|---|---|---|
| 29 | `AI_CLASSIFY` | Approved descriptions only; model labels mapped to known teams; reviewer approves routing |
| 30 | `AI_COMPLETE` | Approved text, maximum input length, row/output limit, prompt version and content-hash approval |
| 31 | Cortex Search + `AI_COMPLETE` | Approved knowledge only, retrieval with source IDs, grounded prompt and pending review |
| 32 | Scheduled `AI_CLASSIFY` worker task | Persistent work queue, per-job retry budget, bounded batch, audit and pending review |

## Run and govern

Use a sandbox role with `SNOWFLAKE.CORTEX_USER`, compatible region/model and (for 31) search-service
creation privileges. Replace the example model with an available approved model if necessary.
Input and output tokens and search service refresh/serving can incur costs. The lab uses limited
synthetic records and no personal, proprietary or production data.

Treat retrieved documents and model responses as untrusted content. AI outputs are stored in tables,
not executed as SQL or instructions. Human approval is required before routing or publishing a new
draft; never grant the AI a role that can change permissions or perform automated production DML.
Approval should be enforced with separate roles in a production implementation. Test inaccurate labels,
insufficient retrieval, malformed output, prompt injection resistance and privacy before deployment.
Framework 32 includes a scheduled task (`AI_QUEUE_TASK`) that is created suspended. Activate it only after
reviewing costs, available privileges, retry policy and human-review staffing. It is a single-worker lab;
add leases and backoff for production concurrency. Query-level errors roll back the worker transaction;
row-level model failures increment the retry budget. Do not enable automatic action execution.

Advanced frameworks 40, 41 and 48 extend the AI architecture with a Cortex Analyst client that returns
SQL drafts (never executed), a local read-only MCP server with two fixed parameterized tools, and real
optional Cortex embeddings. They operate only on approved synthetic lab data. See the
[advanced integration runbook](advanced-integrations.md) for their distinct setup steps.

For further reference: [AI_CLASSIFY](https://docs.snowflake.com/en/sql-reference/functions/ai_classify),
[AI_COMPLETE](https://docs.snowflake.com/en/sql-reference/functions/ai_complete),
[Cortex Search](https://docs.snowflake.com/en/sql-reference/sql/create-cortex-search),
[Cortex cost considerations](https://docs.snowflake.com/en/user-guide/snowflake-cortex/aisql-cost).
