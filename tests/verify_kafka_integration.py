import json
import os
import time

from datetime import datetime, timedelta, timezone
from threading import Event
from unittest.mock import patch


EXPECTED_ENV = {
    "GITHUB_ACTIONS": "true",
    "DB_HOST": "127.0.0.1",
    "DB_PORT": "5432",
    "DB_NAME": "financial_market_ci",
    "S3_ENDPOINT": "http://127.0.0.1:8333",
    "S3_BUCKET": "raw-trades-stream-ci",
    "KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:9092",
}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def guard_environment():
    for name, expected in EXPECTED_ENV.items():
        require(
            os.environ.get(name) == expected,
            f"Unsafe CI environment: {name}"
        )


guard_environment()

import boto3

from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from confluent_kafka import (
    Consumer,
    Producer,
    TopicPartition,
    OFFSET_INVALID
)

from database import get_connection
from storage import s3
from streaming import consumer as live
from streaming import archive_consumer as archive
from streaming.archive_storage import (
    BLOCK_SIZE,
    generate_archive_key,
    read_block
)
from verify_streaming_reconciliation import verify


TOPIC = "coinbase.market.events"
PARTITION = 0
PRODUCT = "BTC-USD"
EVENT_COUNT = 1005
BUCKET = os.environ["S3_BUCKET"]
BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]


class SimulatedCommitFailure(RuntimeError):
    pass


def make_event(index):
    received = datetime(
        2026, 1, 1, tzinfo=timezone.utc
    ) + timedelta(milliseconds=index)

    if index == 0:
        event_type = "last_match"
    elif index % 10 == 0:
        event_type = "heartbeat"
    else:
        event_type = "match"

    payload = {
        "type": event_type,
        "product_id": PRODUCT,
        "sequence": index + 1,
        "time": received.isoformat()
    }

    if event_type == "heartbeat":
        payload["last_trade_id"] = 1000000 + index
    else:
        payload.update({
            "trade_id": 1000000 + index,
            "price": str(100 + index % 7),
            "size": "0.01",
            "side": "buy"
        })

    return {
        "schema_version": 1,
        "source": "coinbase",
        "product_id": PRODUCT,
        "event_type": event_type,
        "received_at": received.isoformat(),
        "payload": payload
    }


def prepare_empty_storage():
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(
            connect_timeout=2,
            read_timeout=3,
            retries={"total_max_attempts": 1}
        )
    )

    for attempt in range(1, 31):
        try:
            buckets = {
                item["Name"]
                for item in client.list_buckets().get("Buckets", [])
            }

            if BUCKET not in buckets:
                client.create_bucket(Bucket=BUCKET)

            client.head_bucket(Bucket=BUCKET)

            objects = client.list_objects_v2(
                Bucket=BUCKET,
                MaxKeys=1
            )

            require(
                not objects.get("Contents"),
                "Expected an empty CI archive bucket"
            )

            print("PASS: Empty CI object storage ready")
            return

        except (BotoCoreError, ClientError):
            if attempt == 30:
                raise

            time.sleep(2)


def database_count():
    with get_connection() as conn:
        name = conn.execute(
            "SELECT current_database()"
        ).fetchone()[0]

        require(
            name == EXPECTED_ENV["DB_NAME"],
            "Unexpected database"
        )

        return conn.execute(
            "SELECT COUNT(*) FROM streaming.market_events"
        ).fetchone()[0]


def committed_offset(group_id):
    probe = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group_id,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False
    })

    try:
        partition = probe.committed(
            [TopicPartition(TOPIC, PARTITION)],
            timeout=15
        )[0]

        require(
            partition.error is None,
            f"Offset query failed: {partition.error}"
        )

        return partition.offset

    finally:
        probe.close()


def publish_events():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "streaming-ci-producer",
        "enable.idempotence": True,
        "acks": "all",
        "request.timeout.ms": 10000,
        "delivery.timeout.ms": 30000
    })

    acknowledged = {}
    errors = []

    for index in range(EVENT_COUNT):

        def on_delivery(error, message, event_index=index):
            if error is not None:
                errors.append(str(error))
                return

            if (
                message.topic() != TOPIC
                or message.partition() != PARTITION
            ):
                errors.append("Unexpected Kafka destination")
                return

            acknowledged[event_index] = message.offset()

        producer.produce(
            TOPIC,
            key=PRODUCT.encode("utf-8"),
            value=json.dumps(
                make_event(index)
            ).encode("utf-8"),
            partition=PARTITION,
            on_delivery=on_delivery
        )

        producer.poll(0)

    remaining = producer.flush(60)

    require(remaining == 0, "Undelivered Kafka events")
    require(not errors, str(errors))

    require(
        acknowledged == {
            index: index for index in range(EVENT_COUNT)
        },
        "Kafka acknowledgements or offsets mismatch"
    )

    print(f"PASS: Published {EVENT_COUNT} events")


def simulate_commit_failure(module):

    offsets = []
    calls = 0

    def fail_commit(consumer, messages):
        nonlocal calls

        calls += 1
        offsets.extend(
            message.offset()
            for message in messages
        )

        raise SimulatedCommitFailure(
            "SIMULATED OFFSET COMMIT FAILURE"
        )

    with patch.object(
        module,
        "commit_offsets",
        side_effect=fail_commit
    ):
        try:
            module.main(duration=90)

        except SimulatedCommitFailure:
            print("PASS: Simulated commit failure", module.GROUP_ID)

        else:
            raise AssertionError(
                "Expected commit failure did not occur"
            )

    require(calls == 1, "Unexpected failure count")

    require(
        0 < len(offsets) <= module.BATCH_SIZE,
        "Invalid failed batch size"
    )

    require(
        offsets == list(range(len(offsets))),
        "Failed batch offsets are not a contiguous prefix"
    )

    require(
        committed_offset(module.GROUP_ID) == OFFSET_INVALID,
        "Offset was unexpectedly committed"
    )

    return len(offsets)


def verify_partial_archive(expected_count):
    key = generate_archive_key(TOPIC, PARTITION, 0)

    document, _ = read_block(s3, BUCKET, key)

    require(document is not None, "Archive block missing")

    offsets = [
        record["offset"]
        for record in document["records"]
    ]

    require(
        offsets == list(range(expected_count)),
        "Partial archive offsets mismatch"
    )


def recover(module, persisted_count, archive_mode=False):

    stop_event = Event()
    seen = []
    new_total = 0
    replay_total = 0

    write_name = (
        "archive_batch" if archive_mode else "insert_batch"
    )

    original_write = getattr(module, write_name)
    original_commit = module.commit_offsets

    def track_write(*args):
        nonlocal new_total, replay_total

        result = original_write(*args)

        if archive_mode:
            new_count, replay_count = result
        else:
            new_count = result
            replay_count = len(args[-1]) - new_count

        new_total += new_count
        replay_total += replay_count

        return result

    def track_commit(consumer, messages):
        offsets = [
            message.offset()
            for message in messages
        ]

        require(
            offsets == list(
                range(len(seen), len(seen) + len(messages))
            ),
            "Unexpected replay offsets"
        )

        original_commit(consumer, messages)
        seen.extend(offsets)

        if len(seen) == EVENT_COUNT:
            stop_event.set()

    with patch.object(
        module,
        write_name,
        side_effect=track_write
    ), patch.object(
        module,
        "commit_offsets",
        side_effect=track_commit
    ):
        module.main(
            duration=120,
            stop_event=stop_event
        )

    require(
        seen == list(range(EVENT_COUNT)),
        "Consumer did not finish all events"
    )

    require(
        new_total == EVENT_COUNT - persisted_count,
        "Unexpected number of new events"
    )

    require(
        replay_total == persisted_count,
        "Unexpected number of replayed events"
    )

    require(
        committed_offset(module.GROUP_ID) == EVENT_COUNT,
        "Final committed offset mismatch"
    )

    print(
        f"PASS: Recovery {module.GROUP_ID} | "
        f"new={new_total} | replayed={replay_total}"
    )


def verify_original_events():
    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT
                kafka_offset,
                schema_version,
                source_id,
                product_id,
                event_type,
                received_at,
                payload
            FROM streaming.market_events
            WHERE topic = %s
              AND partition_id = %s
            ORDER BY kafka_offset
            """,
            (TOPIC, PARTITION)
        ).fetchall()

    require(
        len(rows) == EVENT_COUNT,
        "Stored events count mismatch"
    )

    for index, row in enumerate(rows):
        event = make_event(index)

        expected = (
            index,
            event["schema_version"],
            event["source"],
            event["product_id"],
            event["event_type"],
            datetime.fromisoformat(event["received_at"]),
            event["payload"]
        )

        require(
            tuple(row) == expected,
            f"Stored event mismatch at offset {index}"
        )

    print("PASS: Stored events match original fixtures")


def main():
    require(
        BLOCK_SIZE == 1000,
        "Unexpected archive block size"
    )

    require(
        live.TOPIC == archive.TOPIC == TOPIC,
        "Unexpected streaming topic"
    )

    require(
        database_count() == 0,
        "Expected an empty CI database"
    )

    prepare_empty_storage()
    publish_events()

    live_persisted = simulate_commit_failure(live)

    require(
        database_count() == live_persisted,
        "Database data was not persisted before failure"
    )

    archive_persisted = simulate_commit_failure(archive)

    verify_partial_archive(archive_persisted)

    recover(live, live_persisted)
    recover(archive, archive_persisted, archive_mode=True)

    verify_original_events()

    verify(EVENT_COUNT)

    print("PASS: Kafka streaming integration")


if __name__ == "__main__":
    main()