# Deploy and verify the lab frameworks

Use a dedicated Snowflake sandbox; these scripts replace lab objects. Review all SQL before execution.
No enterprise or production account should be used without a change plan. The runner never connects in dry-run mode.

## Connection and permissions

1. Create/configure a Snowflake named connection in `connections.toml` outside this repository. Prefer
   key-pair authentication, external browser, or your organization's configured SSO. Do not commit secrets.
2. Use a role with privileges to create schemas and lab objects in `SF_FRAMEWORKS` and usage on
   `SF_FRAMEWORKS_WH`. `--bootstrap` needs database and warehouse creation privileges; otherwise have an
   administrator provision them. Avoid running labs as ACCOUNTADMIN in a real business environment.
3. For framework 15, grant dynamic table privileges. Framework 17 requires Snowpark Python package
   availability and organization terms. Frameworks 22/23 require Enterprise Edition or higher and
   appropriate policy creation/application grants. Execute them explicitly with `--include-advanced`.
   Framework 35 requires Snowflake-managed Iceberg availability, and 47 requires CREATE ALERT. The
   additional cloud and account-level integration assets are manual steps, documented in [advanced integrations](advanced-integrations.md).
4. Task creation requires CREATE TASK; enabling schedule execution requires additional account/task grants.
   The demo tasks are intentionally left suspended and tested by manually invoking their procedures.
5. AI examples require Cortex privileges, region/model availability and explicit `--live-ai`.

## Manual execution

Example for framework 05:

```sql
USE WAREHOUSE SF_FRAMEWORKS_WH;
USE DATABASE SF_FRAMEWORKS;
CREATE SCHEMA IF NOT EXISTS F05_SCD_TYPE2_HISTORY;
USE SCHEMA F05_SCD_TYPE2_HISTORY;
```

Execute `frameworks/05_scd_type2_history/framework.sql`, then `verify.sql`. File-ingestion frameworks
01 and 08 need to run `setup.sql` first and upload their small CSV fixtures using the local client PUT
command to their specified internal stage with `AUTO_COMPRESS=FALSE`. The Python runner handles this.

## Cost and cleanup

The sample warehouse auto-suspends after one minute. Scheduled workloads are not enabled. Dynamic
table refreshes are suspended on successful initialization. The RAG live workflow removes its lab
search service; if interrupted, inspect and remove that service before leaving the environment.
To remove existing lab objects, review `SHOW SCHEMAS IN DATABASE SF_FRAMEWORKS` and individually
drop only schemas you own and no longer need. Do not drop a database that hosts unrelated objects.
Check `SHOW TASKS`, `SHOW DYNAMIC TABLES`, and `SHOW CORTEX SEARCH SERVICES` for remaining workloads.

## Verification boundaries

Offline CI tests catalog integrity, fixture paths, opt-in flags and presence of implementation and
verification files. Actual verification queries are run by the shared runner in a configured Snowflake
account. Edition restrictions, package availability and account configuration must be validated there.
