import os
import secrets

from pathlib import Path

import psycopg

from psycopg import sql
from dotenv import dotenv_values, set_key

from database import get_connection


ROLE = "market_monitor"

ENV_PATH = (
    Path(__file__).resolve().parents[1] / ".env"
)

QUERY_PATH = (
    Path(__file__).resolve().parent
    / "queries"
    / "pipeline_health.sql"
)

TABLES = [
    "control.pipeline_state",
    "silver.trades",
    "gold.fact_market_minute"
]


def get_monitor_password():

    if not ENV_PATH.exists():

        raise FileNotFoundError(
            "Create .env from .env.example first"
        )

    config = dotenv_values(ENV_PATH)

    password = config.get("MONITOR_DB_PASSWORD")

    if not password:

        password = secrets.token_hex(32)

        set_key(
            str(ENV_PATH),
            "MONITOR_DB_PASSWORD",
            password
        )

    return password


def setup_role(password):

    role = sql.Identifier(ROLE)

    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.execute(
                "SET LOCAL lock_timeout = '5s'"
            )

            cursor.execute(
                "SET LOCAL statement_timeout = '15s'"
            )

            cursor.execute(
                """
                SELECT
                    rolcanlogin,
                    rolsuper,
                    rolcreaterole,
                    rolcreatedb,
                    rolreplication,
                    rolbypassrls,
                    rolinherit,

                    EXISTS (
                        SELECT 1
                        FROM pg_auth_members AS m
                        WHERE m.member = r.oid
                    )

                FROM pg_roles AS r
                WHERE rolname = %s
                """,
                (ROLE,)
            )

            existing_role = cursor.fetchone()

            if existing_role is None:

                cursor.execute(
                    sql.SQL(
                        """
                        CREATE ROLE {}
                        LOGIN
                        NOSUPERUSER
                        NOCREATEROLE
                        NOCREATEDB
                        NOREPLICATION
                        NOBYPASSRLS
                        NOINHERIT
                        PASSWORD {}
                        """
                    ).format(
                        role,
                        sql.Literal(password)
                    )
                )

            else:

                if (
                    not existing_role[0]
                    or any(existing_role[1:])
                ):

                    raise RuntimeError(
                        "Existing monitoring role has unexpected privileges"
                    )

                cursor.execute(
                    sql.SQL(
                        "ALTER ROLE {} PASSWORD {}"
                    ).format(
                        role,
                        sql.Literal(password)
                    )
                )

            cursor.execute(
                "SELECT current_database(), current_user"
            )

            database_name, owner = cursor.fetchone()

            cursor.execute(
                sql.SQL(
                    "GRANT CONNECT ON DATABASE {} TO {}"
                ).format(
                    sql.Identifier(database_name),
                    role
                )
            )

            cursor.execute(
                sql.SQL(
                    "GRANT USAGE ON SCHEMA control, silver, gold TO {}"
                ).format(role)
            )

            cursor.execute(
                sql.SQL(
                    """
                    GRANT SELECT ON TABLE
                        control.pipeline_state,
                        silver.trades,
                        gold.fact_market_minute
                    TO {}
                    """
                ).format(role)
            )

            cursor.execute(
                sql.SQL(
                    """
                    ALTER DEFAULT PRIVILEGES
                    FOR ROLE {}
                    IN SCHEMA gold
                    GRANT SELECT ON TABLES TO {}
                    """
                ).format(
                    sql.Identifier(owner),
                    role
                )
            )

            cursor.execute(
                sql.SQL(
                    """
                    ALTER ROLE {}
                    SET default_transaction_read_only TO on
                    """
                ).format(role)
            )


def verify_permissions(password):

    with psycopg.connect(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=os.environ["DB_NAME"],
        user=ROLE,
        password=password,
        connect_timeout=10
    ) as conn:

        with conn.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    current_user,
                    current_setting('transaction_read_only')
                """
            )

            user, read_only = cursor.fetchone()

            if user != ROLE or read_only != "on":

                raise RuntimeError(
                    "Unexpected connection configuration"
                )

            print("PASS: Monitoring login")

            for table in TABLES:

                cursor.execute(
                    """
                    SELECT
                        has_table_privilege(
                            current_user, %s, 'SELECT'
                        ),

                        has_table_privilege(
                            current_user, %s,
                            'INSERT, UPDATE, DELETE, TRUNCATE'
                        )
                    """,
                    (table, table)
                )

                can_read, can_write = cursor.fetchone()

                if not can_read or can_write:

                    raise RuntimeError(
                        f"Unexpected table privileges: {table}"
                    )

                print(f"PASS: Read-only access to {table}")

            for schema in ["control", "silver", "gold"]:

                cursor.execute(
                    """
                    SELECT has_schema_privilege(
                        current_user, %s, 'CREATE'
                    )
                    """,
                    (schema,)
                )

                can_create = cursor.fetchone()[0]

                if can_create:

                    raise RuntimeError(
                        f"Unexpected CREATE privilege: {schema}"
                    )

            print("PASS: Schema creation restricted")

            cursor.execute(
                QUERY_PATH.read_text(encoding="utf-8")
            )

            if cursor.fetchone() is None:

                raise RuntimeError(
                    "Pipeline state not found"
                )

            print("PASS: Monitoring query")


def main():

    password = get_monitor_password()

    setup_role(password)

    verify_permissions(password)

    print("Monitoring database user configured")


if __name__ == "__main__":

    try:

        main()

    except psycopg.Error as exc:

        print(
            "Database setup failed:",
            type(exc).__name__,
            "| SQLSTATE:",
            exc.sqlstate
        )

        raise SystemExit(1) from None