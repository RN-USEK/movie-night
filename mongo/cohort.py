"""Deterministic user cohort for the course and smoke profiles.

Sort distinct valid user ids by SHA-256("movie-night-v1:" + decimal id),
break ties by numeric id, and take the first cohort_size users. sampleRank
is the one-based position in that order.
"""

import hashlib

from config import COHORT_SALT


def cohort_sort_key(user_id: int) -> tuple[bytes, int]:
    digest = hashlib.sha256(f"{COHORT_SALT}{user_id}".encode("utf-8")).digest()
    return (digest, user_id)


def select_cohort(user_ids: set[int], cohort_size: int) -> list[tuple[int, int]]:
    """Return (user_id, sample_rank) pairs in sampleRank order."""
    if cohort_size < 1:
        raise ValueError("cohort_size must be at least 1")
    ordered = sorted(user_ids, key=cohort_sort_key)
    chosen = ordered[:cohort_size]
    return [(user_id, rank) for rank, user_id in enumerate(chosen, start=1)]
