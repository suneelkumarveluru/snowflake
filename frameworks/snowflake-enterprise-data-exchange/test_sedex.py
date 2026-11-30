import unittest
from datetime import date
from sedex import ident,window
class Tests(unittest.TestCase):
    def test_identifier(self):
        self.assertEqual(ident("MEMBER_ID"),"MEMBER_ID")
        with self.assertRaises(ValueError): ident("A; DROP TABLE X")
    def test_day(self):
        self.assertEqual(window("DAY","","2026-02-01"),(date(2026,1,31),date(2026,2,1)))
    def test_month(self):
        self.assertEqual(window("MONTH","","2026-02-15"),(date(2026,1,1),date(2026,2,1)))
    def test_invalid(self):
        with self.assertRaises(ValueError): window("FIXED","2026-02-01","2026-01-01")
if __name__=="__main__": unittest.main()
