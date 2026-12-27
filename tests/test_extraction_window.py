import unittest
from unittest.mock import patch

from extract import extract_next_window


class TestExtractionWindow(unittest.TestCase):

    def setUp(self):
        self.url = "test-url"

        for name in [
            "extract",
            "extract_incremental",
            "extract_trade_range"
        ]:
            patcher = patch(f"extract.{name}")
            setattr(self, name, patcher.start())
            self.addCleanup(patcher.stop)

    def test_no_new_trades(self):
        self.extract.return_value = ([{"trade_id": 100}], None)

        result = extract_next_window(self.url, 1000, 100)

        self.assertEqual(result, ([], 100, 1))
        self.extract_incremental.assert_not_called()
        self.extract_trade_range.assert_not_called()

    def test_normal_incremental(self):
        self.extract.return_value = ([{"trade_id": 103}], None)

        items = [
            {"trade_id": 103},
            {"trade_id": 102},
            {"trade_id": 101}
        ]

        self.extract_incremental.return_value = (items, 103, 1)

        result = extract_next_window(self.url, 1000, 100)

        self.assertEqual(result, (items, 103, 2))
        self.extract_trade_range.assert_not_called()

    def test_large_backlog(self):
        self.extract.return_value = ([{"trade_id": 200}], None)

        items = [
            {"trade_id": i}
            for i in range(110, 100, -1)
        ]

        self.extract_trade_range.return_value = (items, 2)

        result = extract_next_window(
            self.url, 5, 100, max_pages=10, max_trades=10
        )

        self.assertEqual(result, (items, 110, 3))

        self.extract_trade_range.assert_called_once_with(
            self.url, 101, 110, 5, 10
        )

        self.extract_incremental.assert_not_called()

    def test_latest_behind_watermark(self):
        self.extract.return_value = ([{"trade_id": 99}], None)

        with self.assertRaises(RuntimeError):
            extract_next_window(self.url, 1000, 100)

    def test_missing_trade(self):
        self.extract.return_value = ([{"trade_id": 103}], None)

        self.extract_incremental.return_value = (
            [{"trade_id": 103}, {"trade_id": 101}],
            103,
            1
        )

        with self.assertRaises(RuntimeError):
            extract_next_window(self.url, 1000, 100)

    def test_catchup_failure(self):
        self.extract.return_value = ([{"trade_id": 200}], None)

        self.extract_trade_range.side_effect = RuntimeError(
            "Extraction failed"
        )

        with self.assertRaises(RuntimeError):
            extract_next_window(
                self.url, 5, 100, max_trades=10
            )


if __name__ == "__main__":
    unittest.main()