import math
import unittest

from unittest.mock import MagicMock, patch

from monitoring import database_audit
from monitoring.exporter import MarketMetrics


def sample_row():

    return {
        "quality_recent_expected_ids": 10000,
        "quality_recent_missing_ids": 0,
        "quality_quarantined_records": 5,
        "quality_quarantined_records_24h": 2,
        "storage_database_bytes": 1000000,
        "storage_silver_trades_bytes": 600000,
        "storage_gold_fact_bytes": 100000,
        "storage_streaming_events_bytes": 50000
    }


class TestDatabaseAudit(unittest.TestCase):

    def test_valid_metrics(self):

        values = database_audit.validate_row(
            sample_row()
        )

        self.assertEqual(
            values["quality_recent_expected_ids"],
            10000
        )

        self.assertEqual(
            values["quality_recent_missing_ids"],
            0
        )

    def test_missing_trade_ids(self):

        row = sample_row()

        row["quality_recent_missing_ids"] = 10

        values = database_audit.validate_row(row)

        self.assertEqual(
            values["quality_recent_missing_ids"],
            10
        )

    def test_invalid_missing_count(self):

        row = sample_row()

        row["quality_recent_missing_ids"] = 10001

        with self.assertRaises(ValueError):

            database_audit.validate_row(row)

    def test_invalid_quarantine_count(self):

        row = sample_row()

        row["quality_quarantined_records_24h"] = 6

        with self.assertRaises(ValueError):

            database_audit.validate_row(row)

    def test_negative_storage_size(self):

        row = sample_row()

        row["storage_database_bytes"] = -1

        with self.assertRaises(ValueError):

            database_audit.validate_row(row)

    def test_unknown_streaming_size(self):

        row = sample_row()

        row["storage_streaming_events_bytes"] = None

        values = database_audit.validate_row(row)

        self.assertTrue(
            math.isnan(
                values["storage_streaming_events_bytes"]
            )
        )

    def test_no_data(self):

        with self.assertRaises(RuntimeError):

            database_audit.validate_row(None)

    def test_collect_read_only(self):

        conn = MagicMock()
        cursor = MagicMock()

        conn.__enter__.return_value = conn

        conn.cursor.return_value.__enter__.return_value = (
            cursor
        )

        cursor.fetchone.return_value = sample_row()

        with patch.object(
            database_audit,
            "get_connection",
            return_value=conn
        ):

            values = database_audit.collect_database_audit()

        cursor.execute.assert_any_call(
            "SET TRANSACTION READ ONLY"
        )

        cursor.execute.assert_any_call(
            "SET LOCAL statement_timeout = '5s'"
        )

        self.assertEqual(
            values["quality_recent_missing_ids"],
            0
        )

    def test_exporter_metrics(self):

        metrics = MarketMetrics()

        values = database_audit.validate_row(
            sample_row()
        )

        metrics.record_success(
            "database_audit",
            values
        )

        self.assertEqual(
            metrics.registry.get_sample_value(
                "market_storage_database_bytes"
            ),
            1000000
        )

        self.assertEqual(
            metrics.registry.get_sample_value(
                "market_monitor_collection_success",
                {"component": "database_audit"}
            ),
            1
        )


if __name__ == "__main__":

    unittest.main()