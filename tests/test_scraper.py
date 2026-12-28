"""Testy scrapera opartego o JSON API obligacjeskarbowe.pl (bez sieci)."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

from app import scraper
from app.config import AppConfig
from app.database import Database

ISSUANCES = [
    {
        "id": "edo1236",
        "name": "EDO1236",
        "category": "edo",
        # celowo w odwrotnej kolejności – scraper ma sortować chronologicznie
        "tables": [
            {"id": 2, "label": "2027-12-01 -> 2028-12-01"},
            {"id": 1, "label": "2026-12-01 -> 2027-12-01"},
        ],
    }
]
CATEGORIES = [{"value": "edo", "label": "Obligacje 10-letnie EDO"}]


def fake_parse(pdf_path):
    return {
        "ticker": "EDO1236",
        "rate_pct": 5.35,
        "period_start": "2026-12-01",
        "entries": [(0, 0.0), (1, 0.01)],
    }


class ScraperTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmp.name)
        self.db = Database(str(self.data_dir / "bonds.db"))
        self.config = AppConfig(
            tickers=["EDO1236"], data_dir=str(self.data_dir), scraper_timeout=5000
        )
        self.requests = []

    def tearDown(self):
        self.tmp.cleanup()

    def make_client(self, handler):
        return httpx.AsyncClient(
            transport=httpx.MockTransport(handler), follow_redirects=True
        )

    def handler(self, issuances=ISSUANCES, archive_issuances=None, issue_name="EDO1236"):
        def handle(request: httpx.Request) -> httpx.Response:
            self.requests.append(str(request.url))
            path = request.url.path
            if path.endswith("treasury-bond-table-filter-options"):
                archive = request.url.params.get("archive") == "true"
                return httpx.Response(
                    200, json=archive_issuances if archive else issuances
                )
            if path.endswith("interest-bond-table-category-choices"):
                return httpx.Response(200, json=CATEGORIES)
            if path.endswith("treasury-bond-table-search"):
                table_id = request.url.params.get("table_id")
                return httpx.Response(
                    200,
                    json={
                        "id": int(table_id),
                        "issue_name": issue_name,
                        "file_url": f"/api/public/table-{table_id}.pdf",
                    },
                )
            if path.endswith(".pdf"):
                return httpx.Response(200, content=b"%PDF-1.5 fake")
            return httpx.Response(404)

        return handle

    async def run_scrape(self, handler):
        client = self.make_client(handler)
        with patch.object(scraper, "_make_client", return_value=client), patch.object(
            scraper, "parse_interest_pdf", side_effect=fake_parse
        ):
            await scraper.scrape_one_ticker(self.config, self.db, "EDO1236")

    async def test_downloads_periods_in_chronological_order(self):
        await self.run_scrape(self.handler())

        periods = self.db.get_periods_with_entries("EDO1236")
        self.assertEqual(
            [p["period_label"] for p in periods],
            ["2026-12-01 -> 2027-12-01", "2027-12-01 -> 2028-12-01"],
        )
        self.assertEqual([p["period_index"] for p in periods], [1, 2])
        self.assertEqual(self.db.get_bond("EDO1236")["product_label"],
                         "Obligacje 10-letnie EDO")
        pdfs = sorted((self.data_dir / "pdfs" / "EDO1236").glob("*.pdf"))
        self.assertEqual(len(pdfs), 2)

    async def test_existing_period_is_skipped(self):
        await self.run_scrape(self.handler())
        self.requests.clear()

        await self.run_scrape(self.handler())

        self.assertFalse(any("table-search" in url for url in self.requests))
        self.assertEqual(len(self.db.get_periods_with_entries("EDO1236")), 2)

    async def test_archive_fallback(self):
        await self.run_scrape(
            self.handler(issuances=[], archive_issuances=ISSUANCES)
        )
        self.assertEqual(len(self.db.get_periods_with_entries("EDO1236")), 2)

    async def test_wrong_issue_in_search_response_stops(self):
        await self.run_scrape(self.handler(issue_name="EDO9999"))
        self.assertEqual(self.db.get_periods_with_entries("EDO1236"), [])


if __name__ == "__main__":
    unittest.main()
