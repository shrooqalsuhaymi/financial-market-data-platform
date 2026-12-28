import json
import os

from datetime import datetime, timedelta, timezone
from functools import lru_cache

import requests
from dotenv import load_dotenv


load_dotenv()

AIRFLOW_URL = os.getenv(
    "AIRFLOW_MONITOR_URL",
    "http://127.0.0.1:8080"
).rstrip("/")

DAG_ID = "financial_market_pipeline"
USERNAME = "monitor"


def parse_timestamp(value):

    timestamp = datetime.fromisoformat(value)

    if timestamp.tzinfo is None:
        raise ValueError(
            "Airflow timestamp must include timezone"
        )

    return timestamp


class AirflowClient:

    def __init__(self):

        self.session = requests.Session()
        self.token = None

    def authenticate(self):

        password = os.getenv(
            "AIRFLOW_MONITOR_PASSWORD"
        )

        if not password:
            raise RuntimeError(
                "Airflow monitoring credentials not configured"
            )

        response = self.session.post(
            f"{AIRFLOW_URL}/auth/token",
            json={
                "username": USERNAME,
                "password": password
            },
            timeout=5
        )

        response.raise_for_status()

        self.token = response.json()["access_token"]

    def get(self, path, params=None):

        if self.token is None:
            self.authenticate()

        for attempt in range(2):

            response = self.session.get(
                f"{AIRFLOW_URL}{path}",
                headers={
                    "Authorization": f"Bearer {self.token}"
                },
                params=params,
                timeout=5
            )

            if response.status_code == 401 and attempt == 0:

                self.authenticate()

                continue

            response.raise_for_status()

            return response.json()

        raise RuntimeError(
            "Airflow API authentication failed"
        )

    def get_runs(self, params):

        result = self.get(
            f"/api/v2/dags/{DAG_ID}/dagRuns",
            params=params
        )

        if not isinstance(result.get("dag_runs"), list):
            raise ValueError(
                "Invalid DAG runs response"
            )

        return result


@lru_cache(maxsize=1)
def get_client():

    return AirflowClient()


def get_latest_completed(client):

    result = client.get_runs({
        "limit": 1,
        "state": ["success", "failed"],
        "order_by": "-end_date"
    })

    runs = result["dag_runs"]

    if not runs:
        return None

    run = runs[0]

    if run["state"] not in {"success", "failed"}:
        raise ValueError(
            "Unexpected completed run state"
        )

    return run


def get_last_success(client):

    result = client.get_runs({
        "limit": 1,
        "state": "success",
        "order_by": "-end_date"
    })

    runs = result["dag_runs"]

    if not runs:
        return None

    if runs[0]["state"] != "success":
        raise ValueError(
            "Unexpected successful run state"
        )

    return parse_timestamp(
        runs[0]["end_date"]
    ).timestamp()


def get_failed_runs(client):

    cutoff = (
        datetime.now(timezone.utc)
        - timedelta(hours=24)
    )

    result = client.get_runs({
        "limit": 1,
        "state": "failed",
        "run_after_gte": cutoff.isoformat()
    })

    for run in result["dag_runs"]:

        if run["state"] != "failed":
            raise ValueError(
                "Unexpected failed run state"
            )

        if parse_timestamp(run["run_after"]) < cutoff:
            raise ValueError(
                "Unexpected failed run date"
            )

    count = result["total_entries"]

    if type(count) is not int or count < 0:
        raise ValueError(
            "Invalid failed run count"
        )

    return count


def collect_airflow():

    client = get_client()

    health = client.get(
        "/api/v2/monitor/health"
    )

    dag = client.get(
        f"/api/v2/dags/{DAG_ID}"
    )

    if type(dag["is_paused"]) is not bool:
        raise ValueError(
            "Invalid DAG pause state"
        )

    completed = get_latest_completed(client)

    metrics = {
        "scheduler_healthy": int(
            health["scheduler"]["status"] == "healthy"
        ),
        "dag_processor_healthy": int(
            health["dag_processor"]["status"] == "healthy"
        ),
        "dag_paused": int(dag["is_paused"]),
        "last_completed_success": None,
        "last_success_timestamp_seconds": None,
        "last_run_duration_seconds": None,
        "schedule_delay_seconds": None,
        "failed_runs_24h": get_failed_runs(client)
    }

    if completed is None:
        return metrics

    start = parse_timestamp(
        completed["start_date"]
    )

    end = parse_timestamp(
        completed["end_date"]
    )

    duration = (end - start).total_seconds()

    if duration < 0:
        raise ValueError(
            "Invalid DAG run duration"
        )

    metrics["last_run_duration_seconds"] = duration

    successful = completed["state"] == "success"

    metrics["last_completed_success"] = int(successful)

    if successful:

        metrics["last_success_timestamp_seconds"] = (
            end.timestamp()
        )

    else:

        metrics["last_success_timestamp_seconds"] = (
            get_last_success(client)
        )

    if completed.get("run_type") == "scheduled":

        run_after = parse_timestamp(
            completed["run_after"]
        )

        metrics["schedule_delay_seconds"] = (
            start - run_after
        ).total_seconds()

    return metrics


if __name__ == "__main__":

    print(json.dumps(
        collect_airflow(),
        indent=2
    ))