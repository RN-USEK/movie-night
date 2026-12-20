"""Checks for query normalization that do not need MongoDB."""

import unittest

from mongo.queries import canonical_tag, title_prefix_pattern


class QueryInputTests(unittest.TestCase):
    def test_prefix_is_normalized_anchored_and_escaped(self):
        self.assertEqual(title_prefix_pattern("  Toy Story "), "^toy story")
        self.assertEqual(title_prefix_pattern("toy."), r"^toy\.")
        self.assertEqual(title_prefix_pattern("Amélie"), "^amélie")

    def test_empty_prefix_and_tag_are_rejected(self):
        for value in ("", "   "):
            with self.assertRaises(ValueError):
                title_prefix_pattern(value)
            with self.assertRaises(ValueError):
                canonical_tag(value)

    def test_tag_collapses_case_and_whitespace(self):
        self.assertEqual(canonical_tag("  Sci  Fi "), "sci fi")


if __name__ == "__main__":
    unittest.main()
