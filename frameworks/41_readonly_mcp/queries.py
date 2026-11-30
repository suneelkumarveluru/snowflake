"""Fixed query registry. No dynamically supplied table names, SQL or credentials."""
import re

REGION_SQL='SELECT REGION, ORDER_COUNT, PAID_REVENUE FROM SF_FRAMEWORKS.F41_READONLY_MCP.MCP_REGION_SALES WHERE REGION=%s'
HEALTH_SQL='SELECT PIPELINE, STATUS, ERROR_COUNT FROM SF_FRAMEWORKS.F41_READONLY_MCP.MCP_PIPELINE_HEALTH ORDER BY PIPELINE LIMIT 50'


def region_query(region):
    region=region.upper().strip()
    if not re.fullmatch(r'[A-Z]{2}',region): raise ValueError('Use a two-letter region')
    return REGION_SQL,(region,)


def health_query(): return HEALTH_SQL,()
