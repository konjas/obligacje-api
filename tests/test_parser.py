"""Testy ekstrakcji metadanych z nagłówka PDF-a tabeli odsetkowej."""
import unittest

from app.parser import _extract_sale_start


class SaleStartTest(unittest.TestCase):
    def test_extracts_first_sale_day(self):
        # Ta sama data występuje w PDF-ie każdego okresu odsetkowego serii;
        # tabela zakłada zakup w tym dniu i jest przesuwana dla późniejszych
        # dat zakupu.
        text = "EDO1236\nNABYTE W DNIACH OD 2026-12-01 DO 2026-12-31\n"
        self.assertEqual(_extract_sale_start(text), "2026-12-01")

    def test_missing_date(self):
        self.assertIsNone(_extract_sale_start("brak daty"))


if __name__ == "__main__":
    unittest.main()
