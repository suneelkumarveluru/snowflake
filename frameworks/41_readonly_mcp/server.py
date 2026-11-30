"""Local stdio MCP server offering two fixed, bounded read-only Snowflake tools."""
import os
from decimal import Decimal
from queries import region_query, health_query


def normalize(value):
    if isinstance(value, Decimal): return str(value)
    if hasattr(value,'isoformat'): return value.isoformat()
    return value


def fetch(query, params):
    import snowflake.connector
    profile=os.environ['SNOWFLAKE_CONNECTION_NAME']
    with snowflake.connector.connect(connection_name=profile,session_parameters={'STATEMENT_TIMEOUT_IN_SECONDS':30}) as conn:
        with conn.cursor() as cur:
            cur.execute(query,params)
            columns=[d[0] for d in cur.description]
            return [dict(zip(columns,map(normalize,row))) for row in cur.fetchmany(50)]


def main():
    from mcp.server.fastmcp import FastMCP
    mcp=FastMCP('Snowflake portfolio read-only')
    @mcp.tool()
    def region_sales(region: str) -> list[dict]:
        """Return aggregate paid sales for an approved two-letter region."""
        return fetch(*region_query(region))

    @mcp.tool()
    def pipeline_health() -> list[dict]:
        """Return bounded pipeline health summary; no raw data or arbitrary queries."""
        return fetch(*health_query())

    mcp.run(transport='stdio')


if __name__=='__main__': main()
