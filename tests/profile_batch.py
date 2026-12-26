from argparse import ArgumentParser
from uuid import UUID
from database import get_connection
from transform import SQL_PATH


parser = ArgumentParser()
parser.add_argument("batch_id", type=UUID)
args = parser.parse_args()

conn = get_connection()

try:
    conn.execute("SET LOCAL statement_timeout = '30s'")

    conn.execute(
        """
        INSERT INTO silver.ingestion_batches
            (batch_id, source_id, raw_file_key)
        SELECT batch_id, source_id, raw_file_key
        FROM staging.ingestion_batches
        WHERE batch_id = %s
        ON CONFLICT (batch_id) DO NOTHING
        """,
        (args.batch_id,)
    )

    result = conn.execute(
        "EXPLAIN (ANALYZE, BUFFERS) "
        + SQL_PATH.read_text(encoding="utf-8"),
        (args.batch_id,)
    )

    for row in result:
        print(row[0])

finally:
    conn.rollback()
    conn.close()