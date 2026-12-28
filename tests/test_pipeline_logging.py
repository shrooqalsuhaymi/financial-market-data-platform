import io
import json
import logging
import unittest

from datetime import datetime, timedelta
from unittest.mock import Mock, patch

import main

from pipeline_logging import (
    configure_logging,
    run_context,
    log_event
)


class TestPipelineLogging(unittest.TestCase):

    def setUp(self):

        self.stream = io.StringIO()

        self.previous_settings = []

        for name in ("market_pipeline", "extract"):

            logger = logging.getLogger(name)

            self.previous_settings.append(
                (
                    logger,
                    list(logger.handlers),
                    logger.level,
                    logger.propagate
                )
            )

        self.addCleanup(self.restore_logging)

        configure_logging(self.stream)

        self.logger = logging.getLogger(
            "market_pipeline.test"
        )

    def restore_logging(self):

        for logger, handlers, level, propagate in self.previous_settings:

            logger.handlers[:] = handlers

            logger.setLevel(level)

            logger.propagate = propagate

    def read_logs(self):

        return [
            json.loads(line)
            for line in self.stream.getvalue().splitlines()
        ]

    def test_structured_event(self):

        log_event(
            self.logger,
            "test_event",
            inserted_records=3000
        )

        event = self.read_logs()[0]

        self.assertEqual(event["level"], "INFO")
        self.assertEqual(event["event"], "test_event")

        self.assertEqual(
            event["details"]["inserted_records"],
            3000
        )

        timestamp = datetime.fromisoformat(
            event["timestamp"]
        )

        self.assertEqual(
            timestamp.utcoffset(),
            timedelta(0)
        )

    def test_run_context(self):

        with run_context(
            "incremental", "coinbase", "BTC-USD"
        ) as run_id:

            log_event(self.logger, "first_event")
            log_event(self.logger, "second_event")

        log_event(self.logger, "outside_context")

        events = self.read_logs()

        self.assertEqual(events[0]["run_id"], run_id)
        self.assertEqual(events[1]["run_id"], run_id)

        self.assertEqual(
            events[0]["mode"],
            "incremental"
        )

        self.assertEqual(
            events[0]["product_id"],
            "BTC-USD"
        )

        self.assertNotIn("run_id", events[2])

    def test_unique_run_ids(self):

        with run_context(
            "incremental", "coinbase", "BTC-USD"
        ) as first_id:

            pass

        with run_context(
            "backfill", "coinbase", "BTC-USD"
        ) as second_id:

            pass

        self.assertNotEqual(first_id, second_id)

    def test_no_duplicate_handlers(self):

        configure_logging(self.stream)
        configure_logging(self.stream)

        log_event(self.logger, "single_event")

        self.assertEqual(len(self.read_logs()), 1)

    def test_retry_log_context(self):

        with run_context(
            "incremental", "coinbase", "BTC-USD"
        ) as run_id:

            extract_logger = logging.getLogger("extract")

            extract_logger.warning(
                "REST retry | HTTP 429"
            )

        event = self.read_logs()[0]

        self.assertEqual(event["level"], "WARNING")

        self.assertEqual(event["run_id"], run_id)

        self.assertEqual(
            event["message"],
            "REST retry | HTTP 429"
        )

    def test_successful_run(self):

        action = Mock(return_value="completed")

        with patch("main.configure_logging"):

            result = main.run_logged(
                "incremental", action
            )

        events = self.read_logs()

        self.assertEqual(result, "completed")

        action.assert_called_once()

        self.assertEqual(
            [event["event"] for event in events],
            ["run_started", "run_succeeded"]
        )

        self.assertGreaterEqual(
            events[1]["details"]["duration_seconds"],
            0
        )

        self.assertEqual(
            events[0]["run_id"],
            events[1]["run_id"]
        )

    def test_failed_run(self):

        action = Mock(
            side_effect=RuntimeError("Simulated failure")
        )

        with patch("main.configure_logging"):

            with self.assertRaises(RuntimeError):

                main.run_logged(
                    "incremental", action
                )

        events = self.read_logs()

        self.assertEqual(
            [event["event"] for event in events],
            ["run_started", "run_failed"]
        )

        self.assertEqual(
            events[1]["level"],
            "ERROR"
        )

        self.assertEqual(
            events[1]["details"]["error_type"],
            "RuntimeError"
        )

        self.assertNotIn(
            "Simulated failure",
            json.dumps(events[1])
        )

    def test_context_reset_after_failure(self):

        with self.assertRaises(RuntimeError):

            with run_context(
                "backfill", "coinbase", "BTC-USD"
            ):

                raise RuntimeError("Simulated failure")

        log_event(self.logger, "after_failure")

        event = self.read_logs()[0]

        self.assertNotIn("run_id", event)


if __name__ == "__main__":
    unittest.main()