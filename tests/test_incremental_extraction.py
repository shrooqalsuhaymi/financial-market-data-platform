import unittest
from unittest.mock import patch

from extract import extract_incremental


def trades(*ids):
    return [{"trade_id": trade_id} for trade_id in ids]


class TestIncrementalExtraction(unittest.TestCase):

    @patch("extract.extract")
    def test_multiple_pages(self, mock_extract):
        mock_extract.side_effect = [
            (trades(105, 104, 103), "103"),
            (trades(102, 101, 100), "100")
        ]

        items, watermark, pages = extract_incremental(
            "test_url", 3, 100
        )

        self.assertEqual(
            [item["trade_id"] for item in items],
            [105, 104, 103, 102, 101]
        )
        self.assertEqual(watermark, 105)
        self.assertEqual(pages, 2)

    @patch("extract.extract")
    def test_no_new_trades(self, mock_extract):
        mock_extract.return_value = (
            trades(100, 99, 98), "98"
        )

        items, watermark, pages = extract_incremental(
            "test_url", 3, 100
        )

        self.assertEqual(items, [])
        self.assertEqual(watermark, 100)

    @patch("extract.extract")
    def test_page_limit(self, mock_extract):
        mock_extract.return_value = (
            trades(105, 104, 103), "103"
        )

        with self.assertRaises(RuntimeError):
            extract_incremental("test_url", 3, 100, max_pages=1)

    @patch("extract.extract")
    def test_missing_watermark(self, mock_extract):
        mock_extract.return_value = (
            trades(102, 101, 99), "99"
        )

        with self.assertRaises(RuntimeError):
            extract_incremental("test_url", 3, 100)

    @patch("extract.extract")
    def test_repeated_cursor(self, mock_extract):
        mock_extract.side_effect = [
            (trades(106, 105, 104), "104"),
            (trades(103, 102, 101), "104")
        ]

        with self.assertRaises(RuntimeError):
            extract_incremental("test_url", 3, 100)

    @patch("extract.extract")
    def test_invalid_ordering(self, mock_extract):
        mock_extract.return_value = (
            trades(103, 104, 100), "100"
        )

        with self.assertRaises(RuntimeError):
            extract_incremental("test_url", 3, 100)

    @patch("extract.extract")
    def test_empty_response(self, mock_extract):
        mock_extract.return_value = ([], None)

        with self.assertRaises(RuntimeError):
            extract_incremental("test_url", 3, 100)

    @patch("extract.extract")
    def test_missing_cursor(self, mock_extract):
        mock_extract.return_value = (
            trades(105, 104, 103), None
        )

        with self.assertRaises(RuntimeError):
            extract_incremental("test_url", 3, 100)


if __name__ == "__main__":
    unittest.main()