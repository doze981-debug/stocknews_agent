import unittest

from newsagent.fundamentals.edgar_core import EdgarClient, EdgarError


def point(val, start, end, filed, form="10-K"):
    out = {"val": val, "end": end, "filed": filed, "form": form, "accn": "123"}
    if start:
        out["start"] = start
    return out


class TestCore(unittest.TestCase):
    def setUp(self):
        self.client = EdgarClient(offline=True)
        self.payload = {
            "cik": 320193,
            "entityName": "Example",
            "facts": {
                "us-gaap": {
                    "Revenues": {
                        "units": {
                            "USD": [
                                point(100, "2022-10-01", "2023-09-30", "2023-11-01"),
                                point(200, "2023-10-01", "2024-09-30", "2024-11-01"),
                                point(220, "2023-10-01", "2024-09-30", "2025-02-01"),
                                point(40, "2024-07-01", "2024-09-30", "2024-11-01", "10-Q"),
                            ]
                        }
                    },
                    "NetIncomeLoss": {
                        "units": {"USD": [point(20, "2023-10-01", "2024-09-30", "2024-11-01")]}
                    },
                    "Assets": {"units": {"USD": [point(500, None, "2024-09-30", "2024-11-01")]}},
                }
            },
        }
        self.client.companyfacts = lambda ticker: self.payload

    def test_as_of(self):
        a = self.client.snapshot("AAPL", "2024-12-31")
        self.assertEqual(a["metrics"]["revenue"]["value"], 200)
        self.assertEqual(a["derived"]["net_margin"], 0.1)
        self.assertEqual(a["metrics"]["assets"]["value"], 500)
        b = self.client.snapshot("AAPL", "2025-03-01")
        self.assertEqual(b["metrics"]["revenue"]["value"], 220)
        c = self.client.snapshot("AAPL", "2024-10-30")
        self.assertEqual(c["metrics"]["revenue"]["value"], 100)

    def test_quarterly_and_missing(self):
        a = self.client.snapshot("AAPL", "2024-12-31", "quarterly")
        self.assertEqual(a["metrics"]["revenue"]["value"], 40)
        self.assertIsNone(a["metrics"]["net_income"])
        self.assertIsNone(a["derived"]["net_margin"])

    def test_future_rejected(self):
        with self.assertRaises(EdgarError):
            self.client.snapshot("AAPL", "2099-01-01")
