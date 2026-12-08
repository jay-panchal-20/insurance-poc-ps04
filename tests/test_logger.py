import logging
import unittest
from types import SimpleNamespace

from insurance_lakehouse.common.logger import (
    get_logger,
    log_context,
    log_pipeline_summary,
    stream_batch_metrics,
)


class TestLakehouseLogger(unittest.TestCase):
    def test_formatter_includes_layer_and_source(self):
        logger = get_logger("test.lakehouse.logger")
        with self.assertLogs("test.lakehouse.logger", level="INFO") as captured:
            with log_context(layer="SILVER", source="VEHICLE"):
                logger.info("Processing started")

        line = captured.records[0]
        self.assertEqual(line.getMessage(), "Processing started")
        self.assertEqual(line.layer, "SILVER")
        self.assertEqual(line.source, "VEHICLE")

    def test_stream_metrics_use_existing_progress_only(self):
        query = SimpleNamespace(
            recentProgress=[
                {
                    "numInputRows": 10,
                    "sink": {"numOutputRows": -1},
                    "sources": [{"endOffset": {"oltp-cdc": {"0": 4, "1": 6}}}],
                },
                {
                    "numInputRows": 5,
                    "sink": {"numOutputRows": 5},
                    "sources": [],
                },
            ]
        )

        metrics = stream_batch_metrics(query)

        self.assertEqual(metrics["batches"], 2)
        self.assertEqual(metrics["input_rows"], 15)
        self.assertEqual(metrics["output_rows"], 5)
        self.assertEqual(metrics["partitions"], ["0", "1"])

    def test_summary_does_not_require_spark(self):
        logger = get_logger("insurance_lakehouse")
        with self.assertLogs("insurance_lakehouse", level="INFO") as captured:
            log_pipeline_summary(
                pipeline="GOLD",
                status="SUCCESS",
                duration_seconds=1.5,
                details=["Total Views: 1"],
            )

        messages = [record.getMessage() for record in captured.records]
        self.assertIn("Final Status: SUCCESS", messages)
        self.assertIn("Total Views: 1", messages)
        self.assertTrue(logger.handlers)


if __name__ == "__main__":
    unittest.main()
