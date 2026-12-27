from confluent_kafka import (
    KafkaException,
    TopicPartition,
    OFFSET_INVALID
)


def choose_start_offset(committed, low, high):

    if low < 0 or high < low:
        raise RuntimeError("Invalid Kafka offset bounds")

    if committed == OFFSET_INVALID:

        if low != 0:

            raise RuntimeError(
                "No checkpoint and earliest offsets "
                "are no longer available"
            )

        return low

    if not low <= committed <= high:

        raise RuntimeError(
            f"Checkpoint outside available range: "
            f"committed={committed}, low={low}, high={high}"
        )

    return committed


def assign_safely(consumer, partitions):

    committed = consumer.committed(
        partitions,
        timeout=10
    )

    assignments = []

    for partition in committed:

        if partition.error is not None:
            raise KafkaException(partition.error)

        low, high = consumer.get_watermark_offsets(
            TopicPartition(
                partition.topic,
                partition.partition
            ),
            timeout=10,
            cached=False
        )

        start = choose_start_offset(
            partition.offset,
            low,
            high
        )

        assignments.append(
            TopicPartition(
                partition.topic,
                partition.partition,
                start
            )
        )

        print(
            "Assigned:", partition.topic,
            "| Partition:", partition.partition,
            "| Start offset:", start,
            "| Available range:", low, high
        )

    consumer.assign(assignments)


def commit_offsets(consumer, messages):

    offsets = {}

    for message in messages:

        key = (
            message.topic(),
            message.partition()
        )

        next_offset = message.offset() + 1

        offsets[key] = max(
            offsets.get(key, 0),
            next_offset
        )

    partitions = [
        TopicPartition(topic, partition, offset)
        for (topic, partition), offset in offsets.items()
    ]

    committed = consumer.commit(
        offsets=partitions,
        asynchronous=False
    )

    for partition in committed:

        if partition.error is not None:
            raise KafkaException(partition.error)