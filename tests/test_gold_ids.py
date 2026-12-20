"""Gold document ids do not need MongoDB or Spark."""

import unittest

from mongo.gold import document_id


class GoldIdTests(unittest.TestCase):
    def test_id_includes_the_run_and_the_grain(self):
        self.assertEqual(document_id("20261110T100713Z", 318), "20261110T100713Z:318")
        self.assertEqual(
            document_id("20261110T100713Z", "Drama", 1990),
            "20261110T100713Z:Drama:1990",
        )

    def test_empty_parts_are_rejected(self):
        with self.assertRaises(ValueError):
            document_id("", 1)
        with self.assertRaises(ValueError):
            document_id("run", "")


if __name__ == "__main__":
    unittest.main()
