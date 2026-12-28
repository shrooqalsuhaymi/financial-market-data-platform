import json
import os

from confluent_kafka import (
    TopicPartition,
    ConsumerGroupTopicPartitions
)

from confluent_kafka.admin import (
    AdminClient,
    OffsetSpec
)


TOPIC = "coinbase.market.events"

GROUPS = [
    "coinbase-live-postgres-v1",
    "coinbase-archive-seaweedfs-v1"
]

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "127.0.0.1:9092"
)

REQUEST_TIMEOUT = 5


def calculate_lag(earliest, latest, committed):

    if earliest < 0 or latest < earliest:

        raise ValueError("Invalid partition offset range")

    if committed is None or committed < 0:

        return {
            "committed_offset": None,
            "lag": None,
            "state": "missing",
            "retention_risk": int(earliest > 0)
        }

    if committed < earliest:

        return {
            "committed_offset": committed,
            "lag": None,
            "state": "expired",
            "retention_risk": 1
        }

    if committed > latest:

        return {
            "committed_offset": committed,
            "lag": None,
            "state": "ahead",
            "retention_risk": 0
        }

    return {
        "committed_offset": committed,
        "lag": latest - committed,
        "state": "valid",
        "retention_risk": 0
    }


def get_partitions(admin):

    metadata = admin.list_topics(
        timeout=REQUEST_TIMEOUT
    )

    topic = metadata.topics.get(TOPIC)

    if topic is None or topic.error is not None:

        raise RuntimeError("Kafka topic unavailable")

    partitions = sorted(topic.partitions.keys())

    if not partitions:

        raise RuntimeError("Kafka topic has no partitions")

    return partitions


def get_group_offsets(admin, group, partitions):

    requested = [
        TopicPartition(TOPIC, partition)
        for partition in partitions
    ]

    request = ConsumerGroupTopicPartitions(
        group,
        requested
    )

    futures = admin.list_consumer_group_offsets(
        [request],
        request_timeout=REQUEST_TIMEOUT
    )

    result = futures[group].result(
        timeout=REQUEST_TIMEOUT + 1
    )

    offsets = {
        partition: None
        for partition in partitions
    }

    for item in result.topic_partitions or []:

        if item.error is not None:

            raise RuntimeError(
                "Unable to read committed offset"
            )

        if (
            item.topic == TOPIC
            and item.partition in offsets
        ):

            offsets[item.partition] = item.offset

    return offsets


def get_partition_offsets(admin, partitions, offset_spec):

    request = {
        TopicPartition(TOPIC, partition): offset_spec

        for partition in partitions
    }

    futures = admin.list_offsets(
        request,
        request_timeout=REQUEST_TIMEOUT
    )

    offsets = {}

    for partition, future in futures.items():

        result = future.result(
            timeout=REQUEST_TIMEOUT + 1
        )

        offsets[partition.partition] = result.offset

    return offsets


def collect_kafka():

    admin = AdminClient(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": "market-monitoring"
        }
    )

    partitions = get_partitions(admin)

    committed_offsets = {}

    for group in GROUPS:

        committed_offsets[group] = get_group_offsets(
            admin, group, partitions
        )

    earliest_offsets = get_partition_offsets(
        admin,
        partitions,
        OffsetSpec.earliest()
    )

    latest_offsets = get_partition_offsets(
        admin,
        partitions,
        OffsetSpec.latest()
    )

    samples = []

    for group in GROUPS:

        for partition in partitions:

            earliest = earliest_offsets[partition]
            latest = latest_offsets[partition]

            committed = committed_offsets[group][partition]

            status = calculate_lag(
                earliest,
                latest,
                committed
            )

            samples.append(
                {
                    "consumer_group": group,
                    "topic": TOPIC,
                    "partition": partition,
                    "earliest_offset": earliest,
                    "latest_offset": latest,
                    **status
                }
            )

    return samples


if __name__ == "__main__":

    samples = collect_kafka()

    print(
        json.dumps(
            samples,
            indent=2
        )
    )