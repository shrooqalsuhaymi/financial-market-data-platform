import os

import psycopg

from psycopg import sql
from dotenv import dotenv_values

from database import get_connection

from monitoring.setup_database_user import (
    ROLE,
    ENV_PATH
)


def grant_permissions():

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
                sql.SQL(
                    "GRANT USAGE ON SCHEMA staging TO {}"
                ).format(role)
            )

            cursor.execute(
                sql.SQL(
                    """
                    GRANT SELECT (
                        source_id,
                        product_id,
                        rejected_at
                    )
                    ON staging.rejected_trades
                    TO {}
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
                "SET TRANSACTION READ ONLY"
            )

            cursor.execute(
                "SET LOCAL statement_timeout = '5s'"
            )

            cursor.execute(
                """
                SELECT
                    has_column_privilege(
                        current_user,
                        'staging.rejected_trades',
                        'source_id',
                        'SELECT'
                    ),
                    has_column_privilege(
                        current_user,
                        'staging.rejected_trades',
                        'product_id',
                        'SELECT'
                    ),
                    has_column_privilege(
                        current_user,
                        'staging.rejected_trades',
                        'rejected_at',
                        'SELECT'
                    ),
                    has_column_privilege(
                        current_user,
                        'staging.rejected_trades',
                        'payload',
                        'SELECT'
                    ),
                    has_table_privilege(
                        current_user,
                        'staging.rejected_trades',
                        'SELECT'
                    ),
                    has_table_privilege(
                        current_user,
                        'staging.rejected_trades',
                        'INSERT, UPDATE, DELETE, TRUNCATE'
                    ),
                    has_any_column_privilege(
                        current_user,
                        'staging.rejected_trades',
                        'INSERT, UPDATE'
                    ),
                    has_schema_privilege(
                        current_user,
                        'staging',
                        'CREATE'
                    )
                """
            )

            permissions = cursor.fetchone()

            if not all(permissions[:3]):

                raise RuntimeError(
                    "Required column permissions missing"
                )

            if any(permissions[3:]):

                raise RuntimeError(
                    "Unexpected monitoring privileges"
                )

            print("PASS: Limited quarantine access")
            print("PASS: Raw payload access restricted")
            print("PASS: Write permissions restricted")

            from monitoring.database_audit import QUERY_PATH

            cursor.execute(
                QUERY_PATH.read_text(
                    encoding="utf-8"
                )
            )

            if cursor.fetchone() is None:

                raise RuntimeError(
                    "Database audit returned no data"
                )

            print("PASS: Database audit query")


def main():

    config = dotenv_values(ENV_PATH)

    password = config.get(
        "MONITOR_DB_PASSWORD"
    )

    if not password:

        raise RuntimeError(
            "Configure monitoring database user first"
        )

    grant_permissions()

    verify_permissions(password)

    print("Database audit permissions configured")


if __name__ == "__main__":

    main()