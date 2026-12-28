import json
import subprocess
from pathlib import Path

import requests
from dotenv import dotenv_values, set_key


ROOT = Path(__file__).resolve().parents[1]
ENV_PATH = ROOT / ".env"

AIRFLOW_URL = "http://127.0.0.1:8080"
USERNAME = "monitor"
DAG_ID = "financial_market_pipeline"


def get_password():
    result = subprocess.run(
        [
            "docker", "compose",
            "-f", "compose.yaml",
            "-f", "compose.airflow.yaml",
            "-f", "compose.streaming.yaml",
            "-f", "compose.monitoring.yaml",
            "exec", "-T", "airflow-api-server",
            "cat", "/opt/airflow/config/passwords.json"
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True
    )

    passwords = json.loads(result.stdout)
    password = passwords.get(USERNAME)

    if not isinstance(password, str) or not password:
        raise RuntimeError("Monitoring password not found")

    return password


def verify_access(password):
    with requests.Session() as session:
        response = session.post(
            f"{AIRFLOW_URL}/auth/token",
            json={
                "username": USERNAME,
                "password": password
            },
            timeout=10
        )

        response.raise_for_status()

        token = response.json()["access_token"]

        print("PASS: Airflow authentication")

        response = session.get(
            f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns",
            headers={
                "Authorization": f"Bearer {token}"
            },
            params={"limit": 1},
            timeout=10
        )

        response.raise_for_status()

        if not isinstance(response.json().get("dag_runs"), list):
            raise RuntimeError("Unexpected Airflow response")

        print("PASS: DAG runs API access")


def main():
    if not ENV_PATH.exists():
        raise FileNotFoundError(".env file not found")

    password = get_password()

    verify_access(password)

    config = dotenv_values(ENV_PATH)

    if config.get("AIRFLOW_MONITOR_PASSWORD") != password:
        set_key(
            str(ENV_PATH),
            "AIRFLOW_MONITOR_PASSWORD",
            password
        )

    print("PASS: Monitoring credentials configured")


if __name__ == "__main__":
    main()