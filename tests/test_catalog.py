from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
from run_framework import load_catalog, select_frameworks, schema, ROOT


class CatalogTests(unittest.TestCase):
    def setUp(self): self.catalog = load_catalog()

    def test_framework_count_and_unique_schemas(self):
        self.assertGreaterEqual(len(self.catalog), 25)
        self.assertEqual(len({schema(r) for r in self.catalog}), len(self.catalog))

    def test_every_framework_has_tests_and_implementation(self):
        for r in self.catalog:
            with self.subTest(framework=r['id']):
                directory = ROOT / 'frameworks' / f"{r['id']}_{r['slug']}"
                code = (directory / 'framework.sql').read_text().upper()
                checks = (directory / 'verify.sql').read_text().upper()
                self.assertIn('CREATE OR REPLACE', code)
                self.assertIn('SELECT', checks)
                self.assertIn('PASSED', checks)
                self.assertGreater(len(code), 200)

    def test_live_ai_is_opt_in(self):
        ai = [r for r in self.catalog if r.get('live_ai')]
        self.assertGreaterEqual(len(ai), 3)
        for r in ai:
            d = ROOT / 'frameworks' / f"{r['id']}_{r['slug']}"
            self.assertTrue((d / 'live.sql').is_file())
            self.assertNotIn('AI_COMPLETE(', (d/'framework.sql').read_text())
            self.assertNotIn('AI_CLASSIFY(', (d/'framework.sql').read_text())

    def test_advanced_requires_explicit_opt_in(self):
        default = select_frameworks(self.catalog, [], True)
        self.assertTrue(all(not r.get('advanced') for r in default))
        self.assertEqual(len(select_frameworks(self.catalog, [], True, True)), len(self.catalog))
        with self.assertRaises(ValueError): select_frameworks(self.catalog, ['22'], False)

    def test_unknown_framework(self):
        with self.assertRaises(ValueError): select_frameworks(self.catalog, ['99'], False)
