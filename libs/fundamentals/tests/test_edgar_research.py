import unittest

from newsagent.fundamentals.edgar_core import EdgarError
from newsagent.fundamentals.edgar_research import ResearchClient


def p(value, start, end, filed, fp=None, form="10-Q"):
    return {
        "val": value,
        "start": start,
        "end": end,
        "filed": filed,
        "form": form,
        "fy": int(end[:4]),
        "fp": fp,
        "accn": f"ACCESS-{end}",
    }


class TestResearch(unittest.TestCase):
    def setUp(self):
        self.client = ResearchClient(offline=True)
        revenues = [
            p(90, "2023-01-01", "2023-12-31", "2024-02-01", "FY", "10-K"),
            p(100, "2024-01-01", "2024-12-31", "2025-02-01", "FY", "10-K"),
            p(20, "2024-01-01", "2024-03-31", "2024-05-01", "Q1"),
            p(45, "2024-01-01", "2024-06-30", "2024-08-01", "Q2"),
            p(75, "2024-01-01", "2024-09-30", "2024-11-01", "Q3"),
            p(25, "2024-04-01", "2024-06-30", "2024-08-02", "Q2"),
        ]
        assets = [
            p(400, None, "2023-12-31", "2024-02-01", "FY", "10-K"),
            p(500, None, "2024-12-31", "2025-02-01", "FY", "10-K"),
        ]
        equity = [
            p(200, None, "2023-12-31", "2024-02-01", "FY", "10-K"),
            p(220, None, "2024-12-31", "2025-02-01", "FY", "10-K"),
        ]
        ni = [
            p(10, "2023-01-01", "2023-12-31", "2024-02-01", "FY", "10-K"),
            p(12, "2024-01-01", "2024-12-31", "2025-02-01", "FY", "10-K"),
        ]
        self.payload = {
            "cik": 12345,
            "entityName": "Synthetic Corp",
            "facts": {
                "us-gaap": {
                    "Revenues": {"units": {"USD": revenues}},
                    "Assets": {"units": {"USD": assets}},
                    "StockholdersEquity": {"units": {"USD": equity}},
                    "NetIncomeLoss": {"units": {"USD": ni}},
                }
            },
        }
        self.client.companyfacts = lambda ticker: self.payload

    def test_point_in_time_and_fiscal_quarter_reconstruction(self):
        before = self.client.statements("SYN", as_of="2024-10-01", period="quarterly")
        self.assertEqual(before["statements"][0]["end"], "2024-06-30")
        self.assertEqual(before["statements"][0]["metrics"]["revenue"]["value"], 25)
        rows = self.client.statements("SYN", as_of="2025-03-01", period="quarterly")["statements"]
        revs = {r["end"]: r["metrics"]["revenue"] for r in rows}
        self.assertEqual(revs["2024-12-31"]["value"], 25)
        self.assertEqual(revs["2024-12-31"]["derivation"], "ytd_difference")
        self.assertEqual(revs["2024-09-30"]["value"], 30)
        self.assertEqual(revs["2024-06-30"]["derivation"], "reported")

    def test_ttm_missing_never_fabricated(self):
        result = self.client.ttm("SYN", as_of="2025-03-01")["ttm"]
        self.assertTrue(result["complete_quarter_sequence"])
        self.assertEqual(result["metrics"]["revenue"]["value"], 100)
        self.assertIsNone(result["metrics"]["net_income"])

    def test_factors_and_market_inputs(self):
        f = self.client.factors("SYN", as_of="2025-03-01", market_cap=1000, price=20)
        self.assertAlmostEqual(f["factors"]["growth"]["revenue_yoy"], 100 / 90 - 1)
        self.assertAlmostEqual(f["factors"]["quality"]["roe"], 12 / 210)
        self.assertAlmostEqual(f["factors"]["value"]["book_to_market"], 0.22)
        self.assertAlmostEqual(f["factors"]["value"]["pe"], 1000 / 12)
        with self.assertRaises(EdgarError):
            self.client.factors("SYN", market_cap=-2)

    def test_screen_missing_and_validation(self):
        s = self.client.screen(["SYN", "SYN"], as_of="2025-03-01")
        self.assertEqual(len(s["results"]), 1)
        with self.assertRaises(EdgarError):
            self.client.screen(["SYN"], sort_by="value.pe")

    def test_ytd_missing_prior_not_invented(self):
        self.payload["facts"]["us-gaap"]["Revenues"]["units"]["USD"] = [
            p(70, "2024-01-01", "2024-09-30", "2024-11-01", "Q3")
        ]
        rows = self.client.statements("SYN", as_of="2024-12-01", period="quarterly")["statements"]
        self.assertEqual(rows, [])
