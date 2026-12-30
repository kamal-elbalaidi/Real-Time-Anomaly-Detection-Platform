import unittest

from src.dashboard.catalogue import OUTPUT, build


class CatalogueTests(unittest.TestCase):
    def test_published_catalogue_matches_schema(self):
        self.assertEqual(OUTPUT.read_text(encoding="utf-8"), build())

    def test_table_and_key_coverage(self):
        html = build()
        self.assertEqual(html.count("<section data-title="), 4)
        self.assertEqual(html.count("scope='row'"), 52)
        self.assertEqual(html.count("<td>Clé primaire</td>"), 9)
