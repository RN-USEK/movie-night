"""Pure helpers for the ALS serving list and the RMSE comparison.

Spark produces the candidates. These functions decide the ten stored titles
and the metric, so the tie-break and the fallback can be checked without a
cluster.
"""

from __future__ import annotations

import math


def rmse(pairs: list[tuple[float, float]]) -> float:
    """Root mean squared error. Each pair is (actual, predicted) on the same row."""
    if not pairs:
        raise ValueError("RMSE needs at least one row")
    total = sum((actual - predicted) ** 2 for actual, predicted in pairs)
    return math.sqrt(total / len(pairs))


def assemble_list(
    candidates: list[dict],
    rated_ids: set[int],
    popular: list[dict],
    limit: int = 10,
) -> tuple[str, list[dict]]:
    """Ten titles: model scores first, then popular titles the viewer has not rated.

    Score ties keep the smaller movie id. A title already rated, or already
    chosen, is skipped. The list method is als, popular_fallback, or mixed.
    """
    if limit < 1:
        raise ValueError("list size must be positive")
    chosen: list[dict] = []
    seen = {int(movie_id) for movie_id in rated_ids}
    ordered = sorted(
        candidates,
        key=lambda row: (-float(row["score"]), int(row["movieId"])),
    )
    for row in ordered:
        movie_id = int(row["movieId"])
        if movie_id in seen:
            continue
        chosen.append(
            {
                "movieId": movie_id,
                "title": row["title"],
                "score": float(row["score"]),
                "method": "als",
            }
        )
        seen.add(movie_id)
        if len(chosen) == limit:
            break
    for row in popular:
        if len(chosen) == limit:
            break
        movie_id = int(row["movieId"])
        if movie_id in seen:
            continue
        chosen.append(
            {
                "movieId": movie_id,
                "title": row["title"],
                "score": None,
                "method": "popular_fallback",
            }
        )
        seen.add(movie_id)
    if len(chosen) < limit:
        raise ValueError(f"only {len(chosen)} eligible titles, need {limit}")
    for rank, item in enumerate(chosen, start=1):
        item["rank"] = rank
    methods = {item["method"] for item in chosen}
    if methods == {"als"}:
        label = "als"
    elif methods == {"popular_fallback"}:
        label = "popular_fallback"
    else:
        label = "mixed"
    return label, chosen


def rank_cutoff(cohort_size: int, fraction: float) -> int:
    """Largest sampleRank included in a nested fraction of the cohort."""
    if cohort_size < 1:
        raise ValueError("cohort size must be positive")
    if not 0 < fraction <= 1:
        raise ValueError("fraction must be between 0 and 1")
    cutoff = int(round(cohort_size * fraction))
    if cutoff < 1:
        raise ValueError("fraction keeps no users")
    return cutoff
