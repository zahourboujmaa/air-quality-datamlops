import unittest
from unittest.mock import patch
import kan15 as k


class TestHistory(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = list(k.generate())

    def test_repeat(self):
        self.assertEqual(self.rows,list(k.generate()))
        k.check(self.rows)

    def test_gap(self):
        with self.assertRaises(ValueError):
            k.check(self.rows[12:])

    def test_duplicate(self):
        with self.assertRaises(ValueError):
            k.check([self.rows[0]]+self.rows)

    def test_values(self):
        for r in self.rows:
            self.assertTrue(0 <= r[4] <= r[5])
            self.assertEqual(r[-1], r[4]>75 or r[5]>150)

    def test_guard(self):
        with self.assertRaises(ValueError):
            k.psql("air_quality_db","SELECT 1;")

    @patch('kan15.psql',side_effect=['1','unknown'])
    def test_foreign_table(self, call):
        with self.assertRaises(RuntimeError):
            k.load(self.rows)
        self.assertEqual(call.call_count,2)

    @patch('kan15.psql',side_effect=['','', 'empty', 'CAP_001|168|0|166\nCAP_002|168|0|166\nCAP_003|168|0|166'])
    def test_sql_generation(self, call):
        with patch('builtins.print'):
            k.load(self.rows)
        db,sql = call.call_args.args
        self.assertEqual(db,k.DB)
        self.assertIn('\n\\.\n',sql)
        self.assertEqual(sql.count('INSERT INTO public.air_quality_measurements'),2)
        self.assertNotIn('DELETE ',sql)
