import unittest

from monitoring.kafka_metrics import calculate_lag


class TestKafkaMonitoring(unittest.TestCase):

    def test_zero_lag(self):

        result = calculate_lag(0, 100, 100)

        self.assertEqual(result["lag"], 0)
        self.assertEqual(result["state"], "valid")

    def test_positive_lag(self):

        result = calculate_lag(0, 100, 75)

        self.assertEqual(result["lag"], 25)
        self.assertEqual(result["state"], "valid")

    def test_missing_offset(self):

        result = calculate_lag(0, 100, None)

        self.assertIsNone(result["lag"])
        self.assertEqual(result["state"], "missing")
        self.assertEqual(result["retention_risk"], 0)

    def test_missing_offset_after_retention(self):

        result = calculate_lag(50, 100, -1001)

        self.assertIsNone(result["lag"])
        self.assertEqual(result["state"], "missing")
        self.assertEqual(result["retention_risk"], 1)

    def test_expired_offset(self):

        result = calculate_lag(50, 100, 25)

        self.assertIsNone(result["lag"])
        self.assertEqual(result["state"], "expired")
        self.assertEqual(result["retention_risk"], 1)

    def test_offset_ahead_of_broker(self):

        result = calculate_lag(0, 100, 110)

        self.assertIsNone(result["lag"])
        self.assertEqual(result["state"], "ahead")

    def test_invalid_partition_range(self):

        with self.assertRaises(ValueError):

            calculate_lag(100, 50, 75)

        with self.assertRaises(ValueError):

            calculate_lag(-1, 100, 50)


if __name__ == "__main__":

    unittest.main()