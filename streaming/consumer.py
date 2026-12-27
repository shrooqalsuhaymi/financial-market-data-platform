import argparse
import json
import os
import signal
import time

from threading import Event
from datetime import datetime

from confluent_kafka import Consumer, KafkaException
from psycopg.types.json import Jsonb

from database import get_connection

from streaming.kafka_offsets import (
    assign_safely,
    commit_offsets
)


TOPIC = "coinbase.market.events"
GROUP_ID = "coinbase-live-postgres-v1"

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "127.0.0.1:9092"
)

BATCH_SIZE = 100
POLL_TIMEOUT = 1.0

EVENT_TYPES = {"match", "last_match", "heartbeat"}


INSERT_QUERY = """
    INSERT INTO streaming.market_events (
        topic,
        partition_id,
        kafka_offset,
        schema_version,
        source_id,
        product_id,
        event_type,
        received_at,
        payload
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (topic, partition_id, kafka_offset)
    DO NOTHING;
"""


def parse_message(message):

    if message.error():
        raise KafkaException(message.error())

    event = json.loads(message.value())

    if not isinstance(event, dict):
        raise ValueError("Invalid event")

    if (
        type(event["schema_version"]) is not int
        or event["schema_version"] != 1
    ):
        raise ValueError("Unsupported schema version")

    if event["source"] != "coinbase":
        raise ValueError("Unexpected source")

    if event["event_type"] not in EVENT_TYPES:
        raise ValueError("Unexpected event type")

    payload = event["payload"]

    if not isinstance(payload, dict):
        raise ValueError("Invalid payload")

    if payload.get("product_id") != event["product_id"]:
        raise ValueError("Product mismatch")

    if payload.get("type") != event["event_type"]:
        raise ValueError("Event type mismatch")

    if message.key() != event["product_id"].encode("utf-8"):
        raise ValueError("Kafka key mismatch")

    received_at = datetime.fromisoformat(
        event["received_at"]
    )

    if received_at.utcoffset() is None:
        raise ValueError("Missing timezone")

    return (
        message.topic(),
        message.partition(),
        message.offset(),
        event["schema_version"],
        event["source"],
        event["product_id"],
        event["event_type"],
        received_at,
        Jsonb(payload)
    )


def insert_batch(conn, messages):

    rows = [
        parse_message(message)
        for message in messages
    ]

    with conn.transaction():

        with conn.cursor() as cursor:

            cursor.execute(
                "SET LOCAL statement_timeout = '15s'"
            )

            cursor.execute(
                "SET LOCAL lock_timeout = '5s'"
            )

            cursor.executemany(INSERT_QUERY, rows)

            inserted = cursor.rowcount

            if not 0 <= inserted <= len(rows):
                raise RuntimeError("Invalid insertion count")

    return inserted


def main(duration=30, stop_event=None):

    if duration is not None and duration <= 0:
        raise ValueError("Invalid duration")

    if stop_event is None:
        stop_event = Event()

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "client.id": "coinbase-live-consumer",
            "group.protocol": "classic",
            "partition.assignment.strategy": "range",
            "auto.offset.reset": "error",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False
        }
    )

    received = 0
    inserted = 0

    deadline = (
        time.monotonic() + duration
        if duration is not None
        else None
    )

    try:

        consumer.subscribe(
            [TOPIC],
            on_assign=assign_safely
        )

        print("Consumer subscribed:", TOPIC)

        with get_connection() as conn:

            while not stop_event.is_set():

                remaining = (
                    deadline - time.monotonic()
                    if deadline is not None
                    else POLL_TIMEOUT
                )

                if remaining <= 0:
                    break

                messages = consumer.consume(
                    num_messages=BATCH_SIZE,
                    timeout=min(POLL_TIMEOUT, remaining)
                )

                if not messages:
                    continue

                batch_inserted = insert_batch(
                    conn, messages
                )

                commit_offsets(consumer, messages)

                received += len(messages)
                inserted += batch_inserted

                print(
                    "Batch read:", len(messages),
                    "| Inserted:", batch_inserted,
                    "| Offsets committed"
                )

    finally:

        consumer.close()

    print("Total consumed:", received)
    print("Total inserted:", inserted)
    print("Replayed events:", received - inserted)
    print("Consumer stopped")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    mode = parser.add_mutually_exclusive_group()

    mode.add_argument(
        "--duration",
        type=int,
        default=30
    )

    mode.add_argument(
        "--continuous",
        action="store_true"
    )

    args = parser.parse_args()

    stop_event = Event()

    def request_shutdown(signum, frame):
        stop_event.set()

    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)

    main(
        duration=None if args.continuous else args.duration,
        stop_event=stop_event
    )