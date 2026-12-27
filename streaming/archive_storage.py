import json
import time

from botocore.exceptions import ClientError


BLOCK_SIZE = 1000
ARCHIVE_PREFIX = "streaming/market-events/v1"


def get_block_start(offset):

    if type(offset) is not int or offset < 0:
        raise ValueError("Invalid offset")

    return (offset // BLOCK_SIZE) * BLOCK_SIZE


def generate_archive_key(
    topic, partition_id, block_start,
    prefix=ARCHIVE_PREFIX
):

    return (
        f"{prefix}/topic={topic}/"
        f"partition={partition_id}/"
        f"offset_start={block_start:020d}.json"
    )


def read_block(s3, bucket, key):

    try:
        response = s3.get_object(
            Bucket=bucket,
            Key=key
        )

    except ClientError as error:

        code = error.response["Error"]["Code"]

        if code in {"NoSuchKey", "NotFound", "404"}:
            return None, None

        raise

    body = response["Body"]

    try:
        document = json.loads(body.read())
    finally:
        body.close()

    return document, response["ETag"]


def index_records(records, block_start):

    indexed = {}

    for record in records:

        offset = record["offset"]

        if get_block_start(offset) != block_start:
            raise ValueError("Offset outside block")

        if offset in indexed:
            raise ValueError("Duplicate offset in block")

        indexed[offset] = record

    return indexed


def validate_document(document, metadata):

    for name, expected in metadata.items():

        if document.get(name) != expected:
            raise ValueError("Archive metadata mismatch")

    return index_records(
        document["records"],
        metadata["block_start"]
    )


def store_block(
    s3, bucket, topic, partition_id, records,
    prefix=ARCHIVE_PREFIX
):

    if not records:
        raise ValueError("Empty archive batch")

    block_start = get_block_start(
        records[0]["offset"]
    )

    key = generate_archive_key(
        topic, partition_id, block_start, prefix
    )

    metadata = {
        "archive_version": 1,
        "topic": topic,
        "partition_id": partition_id,
        "block_start": block_start,
        "block_end": block_start + BLOCK_SIZE - 1
    }

    incoming = index_records(records, block_start)

    for attempt in range(3):

        document, etag = read_block(
            s3, bucket, key
        )

        if document is None:
            existing = {}
            condition = {"IfNoneMatch": "*"}

        else:
            existing = validate_document(
                document, metadata
            )

            condition = {"IfMatch": etag}

        new_records = 0

        for offset, record in incoming.items():

            if offset in existing:

                if existing[offset] != record:
                    raise ValueError(
                        f"Conflicting archive event: {offset}"
                    )

            else:
                existing[offset] = record
                new_records += 1

        if new_records == 0:

            return {
                "key": key,
                "new_records": 0,
                "replayed_records": len(records)
            }

        updated = {
            **metadata,
            "records": [
                existing[offset]
                for offset in sorted(existing)
            ]
        }

        body = json.dumps(
            updated,
            ensure_ascii=False,
            separators=(",", ":")
        ).encode("utf-8")

        try:

            s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=body,
                ContentType="application/json",
                **condition
            )

        except ClientError as error:

            status = error.response[
                "ResponseMetadata"
            ]["HTTPStatusCode"]

            if status in {409, 412} and attempt < 2:
                time.sleep(0.2 * (attempt + 1))
                continue

            raise

        stored, _ = read_block(s3, bucket, key)

        verified = validate_document(stored, metadata)

        for offset, record in existing.items():

            if verified.get(offset) != record:
                raise RuntimeError(
                    "Archive verification failed"
                )

        return {
            "key": key,
            "new_records": new_records,
            "replayed_records": len(records) - new_records
        }

    raise RuntimeError("Archive write failed")