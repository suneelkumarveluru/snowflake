"""A strictly read-only client workflow: retrieve approved metrics and produce evidence, not actions."""
import asyncio
import os
import sys
from pathlib import Path


async def run():
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client
    config=StdioServerParameters(command=sys.executable,args=[str(Path(__file__).with_name('server.py'))],
        env={'SNOWFLAKE_CONNECTION_NAME':os.environ['SNOWFLAKE_CONNECTION_NAME']})
    async with stdio_client(config) as (reader,writer):
        async with ClientSession(reader,writer) as session:
            await session.initialize()
            for tool,args in [('region_sales',{'region':'US'}),('pipeline_health',{})]:
                result=await session.call_tool(tool,args)
                print(tool,result.content)


if __name__=='__main__': asyncio.run(run())
