"""Cleaning rules and the adjusted-rating formula, without Spark."""

import unittest

from spark.rules import (
    adjusted_rating,
    check_rating_reconciliation,
    check_tag_reconciliation,
    is_half_star,
    rating_reason,
    tag_reason,
)


class RatingRuleTests(unittest.TestCase):
    def test_half_star_bounds(self):
        for value in (0.5, 1.0, 3.5, 5.0):
            self.assertTrue(is_half_star(value))
        for value in (0.0, 0.4, 4.2, 5.5, 6.0):
            self.assertFalse(is_half_star(value))

    def test_rejection_order_is_disjoint(self):
        self.assertEqual(rating_reason(None, 1, 4.0, 10), "parse_failure")
        self.assertEqual(rating_reason(0, 1, 4.0, 10), "missing_id")
        self.assertEqual(rating_reason(1, 1, 6.0, 10), "invalid_rating")
        self.assertEqual(rating_reason(1, 1, 4.0, -1), "invalid_timestamp")
        self.assertIsNone(rating_reason(1, 1, 4.0, 10))

    def test_blank_tag_is_rejected_after_the_timestamp_check(self):
        self.assertEqual(tag_reason(1, 1, None, -5), "invalid_timestamp")
        self.assertEqual(tag_reason(1, 1, None, 10), "blank_tag")
        self.assertIsNone(tag_reason(1, 1, "paris", 10))

    def test_adjusted_rating_shrinks_toward_the_mean(self):
        self.assertAlmostEqual(adjusted_rating(10, 2, 3.0, 50), (10 + 150) / 52)

    def test_rating_buckets_must_add_up(self):
        counts = {
            "inputRows": 10,
            "rejectedRows": 4,
            "validRows": 6,
            "parseFailures": 2,
            "missingIds": 1,
            "invalidRatings": 1,
            "invalidTimestamps": 0,
            "duplicateRowsRemoved": 2,
            "dedupedRows": 4,
            "cohortExcluded": 1,
            "inCohortRows": 3,
            "missingForeignKeyRows": 1,
            "finalRows": 2,
        }
        check_rating_reconciliation(counts)
        counts["finalRows"] = 3
        with self.assertRaises(ValueError):
            check_rating_reconciliation(counts)

    def test_tag_buckets_must_add_up(self):
        counts = {
            "inputRows": 5,
            "rejectedRows": 1,
            "validRows": 4,
            "parseFailures": 0,
            "missingIds": 0,
            "invalidTimestamps": 0,
            "blankTags": 1,
            "duplicateRowsRemoved": 1,
            "dedupedRows": 3,
            "missingForeignKeyRows": 1,
            "finalRows": 2,
        }
        check_tag_reconciliation(counts)


if __name__ == "__main__":
    unittest.main()
