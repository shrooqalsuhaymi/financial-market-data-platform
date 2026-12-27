import unittest

from confluent_kafka import OFFSET_INVALID

from streaming.kafka_offsets import choose_start_offset


class TestStreamingOffsets(unittest.TestCase):

    def test_new_group(self):

        self.assertEqual(
            choose_start_offset(OFFSET_INVALID, 0, 100),
            0
        )

    def test_resume(self):

        self.assertEqual(
            choose_start_offset(50, 0, 100),
            50
        )

    def test_fully_caught_up(self):

        self.assertEqual(
            choose_start_offset(100, 0, 100),
            100
        )

    def test_expired_offset(self):

        with self.assertRaises(RuntimeError):
            choose_start_offset(20, 50, 100)

    def test_offset_ahead_of_broker(self):

        with self.assertRaises(RuntimeError):
            choose_start_offset(150, 0, 100)

    def test_new_group_with_expired_history(self):

        with self.assertRaises(RuntimeError):
            choose_start_offset(OFFSET_INVALID, 50, 100)

    def test_invalid_bounds(self):

        with self.assertRaises(RuntimeError):
            choose_start_offset(50, 100, 20)


if __name__ == "__main__":
    unittest.main()