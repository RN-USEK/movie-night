"""Explain summaries do not need a running MongoDB."""

import unittest

from mongo.index_study import summarize_explain


class ExplainSummaryTests(unittest.TestCase):
    def test_aggregate_summary_uses_the_final_stage_count(self):
        explain = {
            "stages": [
                {
                    "$cursor": {
                        "queryPlanner": {
                            "winningPlan": {
                                "stage": "FETCH",
                                "inputStage": {"stage": "IXSCAN"},
                            }
                        },
                        "executionStats": {
                            "nReturned": 40,
                            "totalDocsExamined": 40,
                            "totalKeysExamined": 40,
                            "executionTimeMillis": 1,
                        },
                    },
                    "nReturned": 40,
                },
                {"$unwind": {}, "nReturned": 199},
                {"$match": {}, "nReturned": 40},
                {"$sort": {}, "nReturned": 20},
                {"$project": {}, "nReturned": 20},
            ]
        }
        summary = summarize_explain(explain)
        self.assertEqual(summary["nReturned"], 20)
        self.assertEqual(summary["documentsExamined"], 40)
        self.assertEqual(summary["winningPlan"], "FETCH -> IXSCAN")
        self.assertTrue(summary["pipelineSort"])
        self.assertEqual(
            summary["laterStages"],
            ["$unwind", "$match", "$sort", "$project"],
        )


if __name__ == "__main__":
    unittest.main()
