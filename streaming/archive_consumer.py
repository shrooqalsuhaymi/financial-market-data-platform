import argparse
import os
import signal
import time

from collections import defaultdict
from threading import Event

from confluent_kafka import Consumer, KafkaException

from storage import s3

from streaming.kafka_offsets import (
    assign_safely,
    commit_offsets
)

from streaming.archive_storage import (
    get_block_start,
    store_block
)


TOPIC = "coinbase.market.events"

GROUP_ID = "coinbase-archive-seaweedfs-v1"

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "127.0.0.1:9092"
)

BUCKET = os.environ["S3_BUCKET"]

BATCH_SIZE = 500
POLL_TIMEOUT = 15.0


def to_archive_record(message):

    if message.error():
        raise KafkaException(message.error())

    timestamp_type, timestamp_ms = message.timestamp()

    return {
        "offset": message.offset(),

        "key": (
            message.key().decode("utf-8")
            if message.key() is not None else None
        ),

        "value": (
            message.value().decode("utf-8")
            if message.value() is not None else None
        ),

        "kafka_timestamp_type": timestamp_type,
        "kafka_timestamp_ms": timestamp_ms
    }


def archive_batch(messages):

    groups = defaultdict(list)

    for message in messages:

        record = to_archive_record(message)

        block_start = get_block_start(
            record["offset"]
        )

        key = (
            message.topic(),
            message.partition(),
            block_start
        )

        groups[key].append(record)

    new_records = 0
    replayed_records = 0

    for (topic, partition_id, _), records in groups.items():

        result = store_block(
            s3,
            BUCKET,
            topic,
            partition_id,
            records
        )

        new_records += result["new_records"]
        replayed_records += result["replayed_records"]

        print("Archive key:", result["key"])

    if new_records + replayed_records != len(messages):
        raise RuntimeError("Archive reconciliation failed")

    return new_records, replayed_records


def main(duration=45, stop_event=None):

    if duration is not None and duration <= 0:
        raise ValueError("Invalid duration")

    if stop_event is None:
        stop_event = Event()

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "client.id": "coinbase-archive-consumer",
            "group.protocol": "classic",
            "partition.assignment.strategy": "range",
            "auto.offset.reset": "error",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False
        }
    )

    consumed = 0
    archived = 0
    replayed = 0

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

        print("Archive consumer subscribed:", TOPIC)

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

            new_count, replay_count = archive_batch(
                messages
            )

            commit_offsets(consumer, messages)

            consumed += len(messages)
            archived += new_count
            replayed += replay_count

            print(
                "Batch read:", len(messages),
                "| Archived:", new_count,
                "| Replayed:", replay_count,
                "| Offsets committed"
            )

    finally:

        consumer.close()

    print("Total consumed:", consumed)
    print("Total archived:", archived)
    print("Replayed events:", replayed)
    print("Archive consumer stopped")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    mode = parser.add_mutually_exclusive_group()

    mode.add_argument(
        "--duration",
        type=int,
        default=45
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