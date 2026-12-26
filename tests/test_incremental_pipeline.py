import unittest
from unittest.mock import patch, call

import main


def trades(*ids):
    return [{"trade_id": trade_id} for trade_id in ids]


def batch_stats(count, duplicates=0, invalid=0, conflicts=0):
    new = count - duplicates - invalid - conflicts

    return {
        "total_records": count,
        "new_records": new,
        "duplicate_records": duplicates,
        "invalid_records": invalid,
        "conflict_records": conflicts,
        "inserted_records": new,
        "quarantined_records": invalid + conflicts
    }


class TestIncrementalPipeline(unittest.TestCase):

    def setUp(self):
        self.items = trades(105, 104, 103, 102, 101)

        self.mocks = {}

        for name in [
            "get_watermark",
            "extract_incremental",
            "sync_product",
            "process_items",
            "advance_watermark"
        ]:
            patcher = patch.object(main, name)
            self.mocks[name] = patcher.start()
            self.addCleanup(patcher.stop)

        size_patch = patch.object(main, "batch_size", 2)
        size_patch.start()
        self.addCleanup(size_patch.stop)

        self.mocks["get_watermark"].return_value = 100

        self.mocks["extract_incremental"].return_value = (
            self.items, 105, 2
        )

        self.mocks["process_items"].side_effect = (
            lambda items, ingested_at: batch_stats(len(items))
        )

        self.mocks["advance_watermark"].side_effect = (
            lambda source, product, old, new: new
        )

    def test_batch_order(self):
        batches = list(
            main.iter_batches_oldest_first(self.items, 2)
        )

        self.assertEqual(
            batches,
            [
                trades(102, 101),
                trades(104, 103),
                trades(105)
            ]
        )

    def test_successful_processing(self):
        main.run_incremental()

        self.assertEqual(
            self.mocks["advance_watermark"].call_args_list,
            [
                call("coinbase", "BTC-USD", 100, 102),
                call("coinbase", "BTC-USD", 102, 104),
                call("coinbase", "BTC-USD", 104, 105)
            ]
        )

    def test_second_batch_failure(self):
        self.mocks["process_items"].side_effect = [
            batch_stats(2),
            RuntimeError("Simulated failure")
        ]

        with self.assertRaises(RuntimeError):
            main.run_incremental()

        self.mocks["advance_watermark"].assert_called_once_with(
            "coinbase", "BTC-USD", 100, 102
        )

        self.assertEqual(
            self.mocks["process_items"].call_count, 2
        )

    def test_invalid_records(self):
        self.mocks["process_items"].side_effect = None
        self.mocks["process_items"].return_value = batch_stats(
            2, invalid=1
        )

        with self.assertRaises(RuntimeError):
            main.run_incremental()

        self.mocks["advance_watermark"].assert_not_called()

    def test_no_new_data(self):
        self.mocks["extract_incremental"].return_value = (
            [], 100, 1
        )

        main.run_incremental()

        self.mocks["process_items"].assert_not_called()
        self.mocks["advance_watermark"].assert_not_called()

    def test_checkpoint_failure(self):
        self.mocks["advance_watermark"].side_effect = (
            RuntimeError("Checkpoint update failed")
        )

        with self.assertRaises(RuntimeError):
            main.run_incremental()

        self.assertEqual(
            self.mocks["process_items"].call_count, 1
        )


if __name__ == "__main__":
    unittest.main()