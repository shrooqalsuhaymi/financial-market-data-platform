import base64
import secrets
from pathlib import Path

from dotenv import dotenv_values, set_key


env_path = Path(__file__).resolve().parents[1] / ".env"


def main():
    if not env_path.exists():
        raise FileNotFoundError("Create .env from .env.example first")

    config = dotenv_values(env_path)

    values = {
        "AIRFLOW_DB_PASSWORD": secrets.token_hex(24),
        "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(
            secrets.token_bytes(32)
        ).decode("ascii"),
        "AIRFLOW_JWT_SECRET": secrets.token_hex(32),
        "AIRFLOW_API_SECRET_KEY": secrets.token_hex(32)
    }

    for key, value in values.items():
        if not config.get(key):
            set_key(str(env_path), key, value)

    print("Airflow secrets configured")


if __name__ == "__main__":
    main()