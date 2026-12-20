"""ALS list rules and the shared RMSE definition. No Spark session."""

import unittest
from datetime import datetime, timezone

from config import ALS_CUTOFF_EPOCH, ALS_LIST_SIZE
from spark.recommend import assemble_list, rank_cutoff, rmse


def _popular(count: int = 12) -> list[dict]:
    return [{"movieId": 100 + index, "title": f"Popular {index}"} for index in range(count)]


class RecommendTests(unittest.TestCase):
    def test_cutoff_is_the_start_of_2020_utc(self):
        instant = datetime(2020, 1, 1, tzinfo=timezone.utc)
        self.assertEqual(int(instant.timestamp()), ALS_CUTOFF_EPOCH)

    def test_rmse_uses_the_same_rows(self):
        self.assertAlmostEqual(rmse([(4.0, 4.0), (2.0, 4.0)]), 2 ** 0.5)
        with self.assertRaises(ValueError):
            rmse([])

    def test_scores_break_ties_toward_the_smaller_movie(self):
        label, items = assemble_list(
            [
                {"movieId": 8, "title": "Later", "score": 4.0},
                {"movieId": 3, "title": "Earlier", "score": 4.0},
                {"movieId": 5, "title": "Higher", "score": 4.5},
            ],
            rated_ids=set(),
            popular=_popular(),
            limit=2,
        )
        self.assertEqual(label, "als")
        self.assertEqual([item["movieId"] for item in items], [5, 3])
        self.assertEqual([item["rank"] for item in items], [1, 2])

    def test_rated_titles_are_skipped_and_the_shortage_is_filled(self):
        label, items = assemble_list(
            [
                {"movieId": 1, "title": "Seen", "score": 5.0},
                {"movieId": 2, "title": "New", "score": 4.0},
            ],
            rated_ids={1, 100},
            popular=_popular(),
            limit=3,
        )
        self.assertEqual(label, "mixed")
        self.assertEqual([item["movieId"] for item in items], [2, 101, 102])
        self.assertEqual(items[0]["method"], "als")
        self.assertIsNone(items[1]["score"])
        self.assertEqual(items[1]["method"], "popular_fallback")
        self.assertEqual(len({item["movieId"] for item in items}), 3)

    def test_a_short_catalogue_is_rejected(self):
        with self.assertRaises(ValueError):
            assemble_list(
                [{"movieId": 1, "title": "Only", "score": 1.0}],
                rated_ids=set(),
                popular=[],
                limit=ALS_LIST_SIZE,
            )

    def test_rank_cutoffs_are_nested_for_the_course_cohort(self):
        self.assertEqual(
            [rank_cutoff(16_000, fraction) for fraction in (0.10, 0.50, 1.00)],
            [1_600, 8_000, 16_000],
        )


if __name__ == "__main__":
    unittest.main()
