import unittest
from unittest.mock import patch, call

from extract import extract_trade_range


def trades(*ids):
    return [{"trade_id": trade_id} for trade_id in ids]


class TestBackfillExtraction(unittest.TestCase):

    @patch("extract.extract")
    def test_complete_range(self, mock_extract):
        mock_extract.side_effect = [
            (trades(105, 104, 103), "103"),
            (trades(102, 101, 100), "100")
        ]

        items, pages = extract_trade_range(
            "test_url", 101, 105, limit=3
        )

        self.assertEqual(
            [item["trade_id"] for item in items],
            [105, 104, 103, 102, 101]
        )
        self.assertEqual(pages, 2)

        self.assertEqual(
            mock_extract.call_args_list,
            [
                call("test_url", 3, "106"),
                call("test_url", 3, "103")
            ]
        )

    @patch("extract.extract")
    def test_missing_trade(self, mock_extract):
        mock_extract.return_value = (
            trades(105, 103, 102), "102"
        )

        with self.assertRaises(RuntimeError):
            extract_trade_range("test_url", 101, 105)

    @patch("extract.extract")
    def test_page_limit(self, mock_extract):
        mock_extract.return_value = (
            trades(105, 104), "104"
        )

        with self.assertRaises(RuntimeError):
            extract_trade_range(
                "test_url", 101, 105, limit=2, max_pages=1
            )

    @patch("extract.extract")
    def test_repeated_cursor(self, mock_extract):
        mock_extract.return_value = (
            trades(105, 104), "106"
        )

        with self.assertRaises(RuntimeError):
            extract_trade_range("test_url", 101, 105)

    def test_invalid_range(self):
        with self.assertRaises(ValueError):
            extract_trade_range("test_url", 105, 101)


if __name__ == "__main__":
    unittest.main()