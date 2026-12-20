import json
from pathlib import Path
import unittest
from lab import run


class QueuePlanTests(unittest.TestCase):
    def test_real_shape_and_confirmed_history(self):
        result = run({"text": Path("queue-export.json").read_text(), "options": {"now_epoch_s": 1000}})
        self.assertEqual([(p["job_id"], p["earliest_epoch_s"], p["next_attempt"]) for
                          p in result["replay_manifest"]], [("message-01", 1060, 3)])
        self.assertEqual([r["reason"] for r in result["hold_for_review"]],
                         ["already-completed", "no-failure-confirmation"])

    def test_budget_fifo_and_receive_count_not_failure_state(self):
        data = {"Messages": [{"MessageId": "a"}, {"MessageId": "b"},
                             {"MessageId": "fifo", "Attributes": {"MessageGroupId": "g"}}],
                "failures": [{"id": x, "status": "retryable", "at_epoch_s": 990, "attempts": 1}
                             for x in ("a", "b", "fifo")]}
        report = run({"text": json.dumps(data),
                      "options": {"now_epoch_s": 1000, "replays_per_minute": 1}})
        self.assertEqual([x["earliest_epoch_s"] for x in report["replay_manifest"]], [1020, 1080])
        self.assertEqual(report["hold_for_review"][0]["reason"], "fifo-order-needs-review")

    def test_no_body_or_receipt_handle_in_output(self):
        result = run({"text": json.dumps({"Messages": [{"MessageId": "x", "Body": "sensitive",
                                                       "ReceiptHandle": "sensitive"}]})})
        self.assertNotIn("sensitive", json.dumps(result))
