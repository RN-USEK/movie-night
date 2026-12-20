"""Parser and cohort checks that do not need MongoDB."""

import unittest
from collections import Counter
from pathlib import Path

from mongo.cohort import select_cohort
from mongo.parse import (
    normalize_tag,
    parse_genres,
    parse_release_year,
    release_decade,
    title_sort_key,
    top_tags,
)


ROOT = Path(__file__).resolve().parents[1]


class ParseTests(unittest.TestCase):
    def test_trailing_year_ignores_surrounding_space_and_ranges(self):
        self.assertEqual(parse_release_year("Amélie (2001)"), 2001)
        self.assertEqual(parse_release_year("The Trailing Space (1948) "), 1948)
        self.assertIsNone(parse_release_year("No Year Title"))
        self.assertIsNone(parse_release_year("Death Note Range (2006–2007)"))
        self.assertEqual(release_decade(2001), 2000)
        self.assertIsNone(release_decade(None))

    def test_genres_and_title_sort(self):
        self.assertEqual(parse_genres("Action|Action|Sci-Fi"), ["Action", "Sci-Fi"])
        self.assertEqual(parse_genres("(no genres listed)"), [])
        self.assertEqual(title_sort_key("Amélie (2001)"), "amélie (2001)")

    def test_tag_ranking_breaks_ties_by_text(self):
        self.assertEqual(normalize_tag("  Too   Much   Space "), "too much space")
        self.assertIsNone(normalize_tag("   "))
        counts = Counter(
            {
                "paris": 3,
                "french": 2,
                "café": 2,
                "romance": 1,
                "whimsical": 1,
                "oscar": 1,
                "cafe": 1,
                "sixth-should-drop": 1,
            }
        )
        self.assertEqual(
            top_tags(counts),
            [
                {"tag": "paris", "applications": 3},
                {"tag": "café", "applications": 2},
                {"tag": "french", "applications": 2},
                {"tag": "cafe", "applications": 1},
                {"tag": "oscar", "applications": 1},
            ],
        )

    def test_cohort_is_stable_and_one_based(self):
        first = select_cohort({1, 2, 3, 4, 5}, 4)
        second = select_cohort({5, 4, 3, 2, 1}, 4)
        self.assertEqual(first, second)
        self.assertEqual([rank for _user, rank in first], [1, 2, 3, 4])
        self.assertEqual(len({user for user, _rank in first}), 4)


class FixtureTests(unittest.TestCase):
    def test_smoke_files_exist(self):
        fixture = ROOT / "tests" / "fixtures" / "smoke"
        for name in ("movies.csv", "ratings.csv", "tags.csv"):
            self.assertTrue((fixture / name).is_file(), name)


if __name__ == "__main__":
    unittest.main()
