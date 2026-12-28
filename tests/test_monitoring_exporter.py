import math
import unittest

from datetime import datetime, timezone
from unittest.mock import patch, Mock, call

import monitoring.exporter as exporter


LABELS = {
    "source": "coinbase",
    "product_id": "BTC-USD"
}


class TestMonitoringExporter(unittest.TestCase):

    def setUp(self):

        self.metrics = exporter.MarketMetrics()

    def sample(self, name, labels):

        return self.metrics.registry.get_sample_value(
            name, labels
        )

    def test_initial_unknown_metrics(self):

        value = self.sample(
            "market_source_latest_trade_id",
            LABELS
        )

        self.assertTrue(math.isnan(value))

        self.assertEqual(
            self.sample(
                "market_monitor_collection_success",
                {"component": "coinbase"}
            ),
            0
        )

    @patch("monitoring.exporter.get_connection")
    def test_database_collection(self, get_connection):

        timestamp = datetime(
            2026, 12, 27, 12, 0,
            tzinfo=timezone.utc
        )

        conn = get_connection.return_value.__enter__.return_value

        cursor = conn.cursor.return_value.__enter__.return_value

        cursor.fetchone.return_value = {
            "watermark": 100,
            "checkpoint_updated_at": timestamp,
            "checkpoint_trade_time": timestamp,
            "latest_saved_trade_id": 100,
            "latest_saved_trade_time": timestamp,
            "saved_ahead_of_checkpoint_id_span": 0,
            "checkpoint_trade_missing": False,
            "gold_latest_minute": timestamp,
            "gold_latest_silver_load": timestamp
        }

        values = exporter.collect_database()

        self.assertEqual(
            values["watermark_trade_id"], 100
        )

        self.assertEqual(
            values["checkpoint_trade_missing"], 0
        )

        self.assertEqual(
            values["silver_latest_trade_timestamp_seconds"],
            timestamp.timestamp()
        )

        self.assertEqual(
            cursor.execute.call_args_list[:2],
            [
                call("SET TRANSACTION READ ONLY"),
                call("SET LOCAL statement_timeout = '5s'")
            ]
        )

    @patch("monitoring.exporter.get_connection")
    def test_missing_pipeline_state(self, get_connection):

        conn = get_connection.return_value.__enter__.return_value

        cursor = conn.cursor.return_value.__enter__.return_value

        cursor.fetchone.return_value = None

        with self.assertRaises(RuntimeError):

            exporter.collect_database()

    @patch("monitoring.exporter.extract")
    def test_source_collection(self, extract):

        extract.return_value = (
            [
                {
                    "trade_id": 105,
                    "time": "2026-12-27T12:00:00Z"
                }
            ],
            "105"
        )

        values = exporter.collect_source()

        self.assertEqual(
            values["source_latest_trade_id"], 105
        )

        extract.assert_called_once_with(
            exporter.API_URL, 1, None
        )

    @patch("monitoring.exporter.extract")
    def test_invalid_source_data(self, extract):

        cases = [
            [],
            [
                {
                    "trade_id": -1,
                    "time": "2026-12-27T12:00:00Z"
                }
            ],
            [
                {
                    "trade_id": "105",
                    "time": "2026-12-27T12:00:00Z"
                }
            ],
            [
                {
                    "trade_id": 105,
                    "time": "2026-12-27T12:00:00"
                }
            ]
        ]

        for items in cases:

            with self.subTest(items=items):

                extract.return_value = (
                    items, None
                )

                with self.assertRaises(
                    (ValueError, RuntimeError)
                ):

                    exporter.collect_source()

    def test_failure_preserves_last_success(self):

        self.metrics.record_success(
            "coinbase",
            {"source_latest_trade_id": 105}
        )

        previous_success = self.sample(
            "market_monitor_last_success_timestamp_seconds",
            {"component": "coinbase"}
        )

        self.metrics.record_success(
            "postgres",
            {"watermark_trade_id": 100}
        )

        collector = Mock(
            side_effect=RuntimeError("Simulated failure")
        )

        result = exporter.run_collection(
            self.metrics,
            "coinbase",
            collector
        )

        self.assertFalse(result)

        self.assertEqual(
            self.sample(
                "market_source_latest_trade_id",
                LABELS
            ),
            105
        )

        self.assertEqual(
            self.sample(
                "market_monitor_last_success_timestamp_seconds",
                {"component": "coinbase"}
            ),
            previous_success
        )

        self.assertEqual(
            self.sample(
                "market_monitor_collection_success",
                {"component": "coinbase"}
            ),
            0
        )

        self.assertEqual(
            self.sample(
                "market_monitor_collection_failures_total",
                {"component": "coinbase"}
            ),
            1
        )

        self.assertEqual(
            self.sample(
                "market_monitor_collection_success",
                {"component": "postgres"}
            ),
            1
        )

    def test_collection_recovery(self):

        self.metrics.record_failure("coinbase")

        collector = Mock(
            return_value={
                "source_latest_trade_id": 110
            }
        )

        result = exporter.run_collection(
            self.metrics,
            "coinbase",
            collector
        )

        self.assertTrue(result)

        self.assertEqual(
            self.sample(
                "market_monitor_collection_success",
                {"component": "coinbase"}
            ),
            1
        )

        self.assertEqual(
            self.sample(
                "market_source_latest_trade_id",
                LABELS
            ),
            110
        )

        self.assertEqual(
            self.sample(
                "market_monitor_collection_failures_total",
                {"component": "coinbase"}
            ),
            1
        )


if __name__ == "__main__":

    unittest.main()