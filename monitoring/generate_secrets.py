import secrets

from pathlib import Path
from dotenv import dotenv_values, set_key


env_path = Path(__file__).resolve().parents[1] / ".env"


def main():

    if not env_path.exists():

        raise FileNotFoundError(
            "Create .env from .env.example first"
        )

    config = dotenv_values(env_path)

    if not config.get("GRAFANA_ADMIN_PASSWORD"):

        set_key(
            str(env_path),
            "GRAFANA_ADMIN_PASSWORD",
            secrets.token_hex(24)
        )

    print("Grafana secret configured")


if __name__ == "__main__":

    main()