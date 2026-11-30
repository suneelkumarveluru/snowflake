from pathlib import Path
import importlib.util
import unittest

ROOT=Path(__file__).resolve().parents[1]/'frameworks'


def module(name, relative):
    spec=importlib.util.spec_from_file_location(name,ROOT/relative)
    result=importlib.util.module_from_spec(spec); spec.loader.exec_module(result); return result


class IntegrationTests(unittest.TestCase):
    def test_snowpipe_paths_and_host(self):
        m=module('submit_files','33_snowpipe_ingestion/submit_files.py')
        url,body=m.make_request('demo-account',['batch1/orders.jsonl'])
        self.assertIn('demo-account.snowflakecomputing.com',url)
        self.assertEqual(body,{'files':[{'path':'batch1/orders.jsonl'}]})
        for account,paths in [('evil.example',['a.jsonl']),('demo-account',['../other.jsonl']),('demo-account',['a.jsonl','a.jsonl'])]:
            with self.assertRaises(ValueError): m.make_request(account,paths)

    def test_stream_partition_offsets(self):
        m=module('stream_client','34_snowpipe_streaming/stream_client.py')
        partitions=m.read_partitions(ROOT/'34_snowpipe_streaming/events.jsonl')
        self.assertEqual(len(partitions),2)
        self.assertEqual([x['source_offset'] for x in m.pending_rows(partitions[0],'0')],[1])
        self.assertEqual(m.pending_rows(partitions[0],'1'),[])
        with self.assertRaises(ValueError): m.pending_rows([{'source_offset':3}],'1')

    def test_analyst_draft_request(self):
        m=module('analyst_client','40_cortex_analyst/analyst_client.py')
        url,body=m.make_request('example-account','Which region has most paid revenue?')
        self.assertTrue(url.endswith('/cortex/analyst/message'))
        self.assertEqual(body['semantic_view'],'SF_FRAMEWORKS.F40_CORTEX_ANALYST.SALES_SEMANTIC')
        with self.assertRaises(ValueError): m.make_request('example-account','')

    def test_mcp_fixed_query_and_parameters(self):
        m=module('mcp_queries','41_readonly_mcp/queries.py')
        query,params=m.region_query('us')
        self.assertEqual(params,('US',))
        self.assertIn('WHERE REGION=%s',query)
        with self.assertRaises(ValueError): m.region_query('US; DROP TABLE')
        self.assertTrue(m.health_query()[0].startswith('SELECT '))

    def test_migration_history_and_checksum_guard(self):
        m=module('migrate','50_versioned_cicd_migrations/migrate.py')
        migrations=m.plan(ROOT/'50_versioned_cicd_migrations/migrations')
        self.assertEqual([x[0] for x in migrations],[1,2])
        m.validate_history(migrations,{1:migrations[0][2]})
        for history in [{1:'bad'},{2:migrations[1][2]},{3:'missing'}]:
            with self.assertRaises(RuntimeError): m.validate_history(migrations,history)
