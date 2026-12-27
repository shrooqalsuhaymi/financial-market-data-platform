import os
import unittest

from uuid import uuid4

from storage import s3

from streaming.archive_storage import (
    get_block_start,
    generate_archive_key,
    read_block,
    store_block
)


class TestArchiveStorage(unittest.TestCase):

    def test_archive_lifecycle(self):

        bucket = os.environ["S3_BUCKET"]
        prefix = f"test/archive/{uuid4().hex}"
        topic = "test.market.events"

        key1 = generate_archive_key(
            topic, 0, 0, prefix
        )

        key2 = generate_archive_key(
            topic, 0, 1000, prefix
        )

        def save(records):
            return store_block(
                s3, bucket, topic, 0, records, prefix
            )

        record0 = {"offset": 0, "value": "event-0"}
        record1 = {"offset": 1, "value": "event-1"}
        record2 = {"offset": 2, "value": "event-2"}

        try:

            result = save([record0, record1])

            self.assertEqual(result["new_records"], 2)

            print("PASS: Archive creation")

            result = save([record1, record2])

            self.assertEqual(result["new_records"], 1)
            self.assertEqual(result["replayed_records"], 1)

            print("PASS: Partial replay and append")

            result = save([record0, record1, record2])

            self.assertEqual(result["new_records"], 0)
            self.assertEqual(result["replayed_records"], 3)

            print("PASS: Full replay")

            with self.assertRaises(ValueError):
                save([{
                    "offset": 1,
                    "value": "conflicting-event"
                }])

            print("PASS: Conflicting event rejected")

            document, _ = read_block(
                s3, bucket, key1
            )

            self.assertEqual(
                document["records"],
                [record0, record1, record2]
            )

            print("PASS: Archive integrity preserved")

            save([{
                "offset": 1000,
                "value": "event-1000"
            }])

            document, _ = read_block(
                s3, bucket, key2
            )

            self.assertEqual(document["block_start"], 1000)

            print("PASS: New archive block")

        finally:

            for key in [key1, key2]:

                s3.delete_object(
                    Bucket=bucket,
                    Key=key
                )

    def test_block_boundaries(self):

        self.assertEqual(get_block_start(0), 0)
        self.assertEqual(get_block_start(999), 0)
        self.assertEqual(get_block_start(1000), 1000)
        self.assertEqual(get_block_start(1999), 1000)

        with self.assertRaises(ValueError):
            get_block_start(-1)


if __name__ == "__main__":
    unittest.main()