"""Cleaning and metric rules shared by the checks and the report text.

Spark applies the same acceptance order in SQL. A row is counted in the
first reason that matches, so the reason totals add up to the rejected rows.
"""

from __future__ import annotations


def is_half_star(rating: float) -> bool:
    """True for 0.5, 1.0, ... 5.0."""
    if rating < 0.5 or rating > 5.0:
        return False
    doubled = rating * 2
    return abs(doubled - round(doubled)) < 1e-6


def rating_reason(
    user_id: int | None,
    movie_id: int | None,
    rating: float | None,
    timestamp: int | None,
) -> str | None:
    """Return a rejection reason, or None when the rating row is usable."""
    if user_id is None or movie_id is None or rating is None or timestamp is None:
        return "parse_failure"
    if user_id < 1 or movie_id < 1:
        return "missing_id"
    if not is_half_star(rating):
        return "invalid_rating"
    if timestamp < 0:
        return "invalid_timestamp"
    return None


def tag_reason(
    user_id: int | None,
    movie_id: int | None,
    tag: str | None,
    timestamp: int | None,
) -> str | None:
    """Return a rejection reason, or None when the tag event is usable."""
    if user_id is None or movie_id is None or timestamp is None:
        return "parse_failure"
    if user_id < 1 or movie_id < 1:
        return "missing_id"
    if timestamp < 0:
        return "invalid_timestamp"
    if tag is None or tag == "":
        return "blank_tag"
    return None


def adjusted_rating(rating_sum: float, rating_count: int, cohort_mean: float, prior: int) -> float:
    """Shrink a title's mean toward the cohort mean."""
    if rating_count < 0 or prior < 0:
        raise ValueError("rating counts and the prior must be nonnegative")
    return (rating_sum + prior * cohort_mean) / (rating_count + prior)


def check_rating_reconciliation(counts: dict) -> None:
    """The rating buckets have to add back to the input rows."""
    rejected = (
        counts["parseFailures"]
        + counts["missingIds"]
        + counts["invalidRatings"]
        + counts["invalidTimestamps"]
    )
    _expect(counts["rejectedRows"], rejected, "rating rejection reasons")
    _expect(counts["inputRows"], counts["rejectedRows"] + counts["validRows"], "rating input")
    _expect(
        counts["validRows"],
        counts["duplicateRowsRemoved"] + counts["dedupedRows"],
        "rating duplicates",
    )
    _expect(
        counts["dedupedRows"],
        counts["cohortExcluded"] + counts["inCohortRows"],
        "rating cohort split",
    )
    _expect(
        counts["inCohortRows"],
        counts["missingForeignKeyRows"] + counts["finalRows"],
        "rating movie ids",
    )


def check_tag_reconciliation(counts: dict) -> None:
    """Tag cleaning has no cohort filter. The other buckets still have to add up."""
    rejected = (
        counts["parseFailures"]
        + counts["missingIds"]
        + counts["invalidTimestamps"]
        + counts["blankTags"]
    )
    _expect(counts["rejectedRows"], rejected, "tag rejection reasons")
    _expect(counts["inputRows"], counts["rejectedRows"] + counts["validRows"], "tag input")
    _expect(
        counts["validRows"],
        counts["duplicateRowsRemoved"] + counts["dedupedRows"],
        "tag duplicates",
    )
    _expect(
        counts["dedupedRows"],
        counts["missingForeignKeyRows"] + counts["finalRows"],
        "tag movie ids",
    )


def _expect(actual: int, expected: int, label: str) -> None:
    if actual != expected:
        raise ValueError(f"{label} did not reconcile: {actual} != {expected}")
