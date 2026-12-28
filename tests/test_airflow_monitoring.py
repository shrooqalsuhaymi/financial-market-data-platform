import math
import os
import unittest

from datetime import datetime, timezone
from unittest.mock import Mock, patch

from monitoring import airflow_metrics as airflow
from monitoring.exporter import (
    AIRFLOW_FIELDS,
    MarketMetrics
)


def sample_run(state="success", run_type="scheduled"):

    return {
        "state": state,
        "run_type": run_type,
        "run_after": "2026-12-27T17:00:00+00:00",
        "start_date": "2026-12-27T17:00:02+00:00",
        "end_date": "2026-12-27T17:00:26+00:00"
    }


class TestAirflowCollector(unittest.TestCase):

    def setUp(self):

        self.client = Mock()

        self.client.get.side_effect = [
            {
                "scheduler": {"status": "healthy"},
                "dag_processor": {"status": "healthy"}
            },
            {"is_paused": False}
        ]

        patcher = patch.object(
            airflow,
            "get_client",
            return_value=self.client
        )

        patcher.start()

        self.addCleanup(patcher.stop)

    def test_successful_run(self):

        self.client.get_runs.side_effect = [
            {"dag_runs": [sample_run()]},
            {"dag_runs": [], "total_entries": 0}
        ]

        values = airflow.collect_airflow()

        self.assertEqual(values["scheduler_healthy"], 1)
        self.assertEqual(values["dag_processor_healthy"], 1)
        self.assertEqual(values["dag_paused"], 0)
        self.assertEqual(values["last_completed_success"], 1)
        self.assertEqual(values["last_run_duration_seconds"], 24)
        self.assertEqual(values["schedule_delay_seconds"], 2)
        self.assertEqual(values["failed_runs_24h"], 0)

        self.assertEqual(
            values["last_success_timestamp_seconds"],
            datetime.fromisoformat(
                sample_run()["end_date"]
            ).timestamp()
        )

    def test_failed_run_preserves_previous_success(self):

        self.client.get_runs.side_effect = [
            {"dag_runs": [sample_run("failed")]},
            {"dag_runs": [], "total_entries": 0},
            {
                "dag_runs": [
                    {
                        "state": "success",
                        "end_date": "2026-12-27T16:55:26+00:00"
                    }
                ]
            }
        ]

        values = airflow.collect_airflow()

        self.assertEqual(
            values["last_completed_success"], 0
        )

        self.assertEqual(
            values["last_success_timestamp_seconds"],
            datetime.fromisoformat(
                "2026-12-27T16:55:26+00:00"
            ).timestamp()
        )

    def test_no_completed_runs_uses_unknown(self):

        self.client.get_runs.side_effect = [
            {"dag_runs": []},
            {"dag_runs": [], "total_entries": 0}
        ]

        values = airflow.collect_airflow()

        self.assertIsNone(
            values["last_success_timestamp_seconds"]
        )

        self.assertIsNone(
            values["last_completed_success"]
        )

        self.assertIsNone(
            values["last_run_duration_seconds"]
        )

        self.assertIsNone(
            values["schedule_delay_seconds"]
        )

    def test_manual_run_has_no_schedule_delay(self):

        self.client.get_runs.side_effect = [
            {
                "dag_runs": [
                    sample_run(run_type="manual")
                ]
            },
            {"dag_runs": [], "total_entries": 0}
        ]

        self.assertIsNone(
            airflow.collect_airflow()["schedule_delay_seconds"]
        )

    def test_running_run_rejected_as_completed(self):

        self.client.get_runs.return_value = {
            "dag_runs": [sample_run("running")]
        }

        with self.assertRaises(ValueError):

            airflow.collect_airflow()

    def test_failed_count_uses_total_entries(self):

        self.client.get_runs.return_value = {
            "dag_runs": [
                {
                    "state": "failed",
                    "run_after": datetime.now(
                        timezone.utc
                    ).isoformat()
                }
            ],
            "total_entries": 3
        }

        self.assertEqual(
            airflow.get_failed_runs(self.client), 3
        )

    def test_missing_timezone_rejected(self):

        with self.assertRaises(ValueError):

            airflow.parse_timestamp(
                "2026-12-27T17:00:00"
            )

    def test_expired_token_is_refreshed(self):

        client = airflow.AirflowClient()

        client.session = Mock()
        client.token = "old-token"

        expired = Mock(status_code=401)

        valid = Mock(status_code=200)

        valid.json.return_value = {
            "ok": True
        }

        client.session.get.side_effect = [
            expired,
            valid
        ]

        def refresh():

            client.token = "new-token"

        with patch.object(
            client,
            "authenticate",
            side_effect=refresh
        ) as auth:

            self.assertEqual(
                client.get("/test"),
                {"ok": True}
            )

            auth.assert_called_once()

        calls = client.session.get.call_args_list

        self.assertEqual(
            calls[0].kwargs["headers"]["Authorization"],
            "Bearer old-token"
        )

        self.assertEqual(
            calls[1].kwargs["headers"]["Authorization"],
            "Bearer new-token"
        )

    def test_empty_password_does_not_call_api(self):

        client = airflow.AirflowClient()

        client.session = Mock()

        with patch.dict(
            os.environ,
            {"AIRFLOW_MONITOR_PASSWORD": ""}
        ):

            with self.assertRaises(RuntimeError):

                client.authenticate()

        client.session.post.assert_not_called()


class TestAirflowExporter(unittest.TestCase):

    def setUp(self):

        self.metrics = MarketMetrics()

        self.labels = {
            "dag_id": airflow.DAG_ID
        }

    def value(self, name):

        return self.metrics.registry.get_sample_value(
            f"market_airflow_{name}",
            self.labels
        )

    def health(self):

        return self.metrics.registry.get_sample_value(
            "market_monitor_collection_success",
            {"component": "airflow"}
        )

    def test_initial_values_unknown(self):

        self.assertTrue(
            math.isnan(
                self.value("last_completed_success")
            )
        )

        self.assertEqual(self.health(), 0)

    def test_record_samples(self):

        values = dict.fromkeys(
            AIRFLOW_FIELDS, 1
        )

        values["last_run_duration_seconds"] = 24

        values["schedule_delay_seconds"] = None

        self.metrics.record_success(
            "airflow", values
        )

        self.assertEqual(
            self.value("last_run_duration_seconds"), 24
        )

        self.assertTrue(
            math.isnan(
                self.value("schedule_delay_seconds")
            )
        )

        self.assertEqual(self.health(), 1)

    def test_failed_collection_retains_last_good_sample(self):

        values = dict.fromkeys(
            AIRFLOW_FIELDS, 1
        )

        self.metrics.record_success(
            "airflow", values
        )

        self.metrics.record_failure("airflow")

        self.assertEqual(
            self.value("last_completed_success"), 1
        )

        self.assertEqual(self.health(), 0)

    def test_incomplete_samples_rejected(self):

        with self.assertRaises(ValueError):

            self.metrics.record_success(
                "airflow",
                {"dag_paused": 0}
            )

        self.assertEqual(self.health(), 0)


if __name__ == "__main__":

    unittest.main()