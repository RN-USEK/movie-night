"""Bounded PyMongo reads for the dashboard charts.

Each find uses the index built for that chart. The caller passes the active
run id, so a genre change issues a new query against that same snapshot.
"""

from __future__ import annotations

from pymongo.database import Database

from mongo.gold import PIPELINE_STATE_ID


def active_state(db: Database) -> dict | None:
    """The published snapshot the page should read. Missing means nothing is live."""
    return db.pipeline_state.find_one({"_id": PIPELINE_STATE_ID})


def genre_names(db: Database, run_id: str) -> list[str]:
    names = db.gold_genre_decade.distinct("genre", {"runId": run_id})
    return sorted(name for name in names if name)


def scatter_points(db: Database, run_id: str, genre: str, minimum: int, cap: int) -> dict:
    """Up to `cap` of the genre's most-rated titles at or above the minimum."""
    query = {"runId": run_id, "genres": genre, "ratingCount": {"$gte": int(minimum)}}
    projection = {
        "_id": 0,
        "movieId": 1,
        "title": 1,
        "ratingCount": 1,
        "meanRating": 1,
        "adjustedRating": 1,
    }
    rows = list(
        db.gold_movie_scores.find(query, projection)
        .hint("gold_scores_volume")
        .sort([("ratingCount", -1), ("movieId", 1)])
        .limit(int(cap))
    )
    total = db.gold_movie_scores.count_documents(query)
    return {"rows": rows, "total": total, "capped": total > len(rows)}


def hidden_gems(
    db: Database,
    run_id: str,
    genre: str,
    low: int,
    high: int,
    limit: int,
) -> list[dict]:
    """Highest adjusted rating inside the volume window. Ties break toward movie id."""
    query = {
        "runId": run_id,
        "genres": genre,
        "ratingCount": {"$gte": int(low), "$lte": int(high)},
    }
    projection = {
        "_id": 0,
        "movieId": 1,
        "title": 1,
        "ratingCount": 1,
        "adjustedRating": 1,
    }
    return list(
        db.gold_movie_scores.find(query, projection)
        .hint("gold_scores_gems")
        .sort([("adjustedRating", -1), ("movieId", 1)])
        .limit(int(limit))
    )


def decade_counts(db: Database, run_id: str, genre: str) -> list[dict]:
    """Rating counts by the decade the movie was released."""
    projection = {
        "_id": 0,
        "releaseDecade": 1,
        "ratingCount": 1,
        "movieCount": 1,
        "meanRating": 1,
    }
    return list(
        db.gold_genre_decade.find({"runId": run_id, "genre": genre}, projection)
        .hint("gold_decade_genre")
        .sort([("releaseDecade", 1)])
        .limit(50)
    )


def for_you_viewers(db: Database, run_id: str) -> list[dict]:
    """Serving users that have a stored list, lowest sample rank first."""
    return list(
        db.gold_for_you.find(
            {"runId": run_id},
            {"_id": 0, "userId": 1, "sampleRank": 1, "method": 1},
        ).sort([("sampleRank", 1), ("userId", 1)])
    )


def for_you_list(db: Database, run_id: str, user_id: int) -> dict | None:
    """One user's ten titles. The id is the run plus the user."""
    return db.gold_for_you.find_one({"_id": f"{run_id}:{int(user_id)}"}, {"_id": 0})


def popular_titles(db: Database, run_id: str, limit: int = 10) -> list[dict]:
    """Most-rated titles in the snapshot, for a viewer with no published list."""
    return list(
        db.gold_movie_scores.find(
            {"runId": run_id},
            {"_id": 0, "movieId": 1, "title": 1, "ratingCount": 1, "adjustedRating": 1},
        )
        .sort([("ratingCount", -1), ("movieId", 1)])
        .limit(int(limit))
    )


def divisive_titles(db: Database, run_id: str, limit: int) -> list[dict]:
    """Widest rating spread among titles that already cleared the A5 volume floor."""
    projection = {
        "_id": 0,
        "movieId": 1,
        "title": 1,
        "ratingCount": 1,
        "p25": 1,
        "median": 1,
        "p75": 1,
        "iqr": 1,
        "rank": 1,
    }
    return list(
        db.gold_divisive.find({"runId": run_id}, projection)
        .hint("gold_divisive_rank")
        .sort([("rank", 1)])
        .limit(int(limit))
    )


def collection_tags(db: Database, run_id: str, genre: str, limit: int) -> list[dict]:
    """Tags enough distinct viewers applied inside one genre, best rank first."""
    projection = {
        "_id": 0,
        "tag": 1,
        "rank": 1,
        "distinctTaggers": 1,
        "applications": 1,
    }
    return list(
        db.gold_collection_tags.find({"runId": run_id, "genre": genre}, projection)
        .hint("gold_tags_genre")
        .sort([("rank", 1)])
        .limit(int(limit))
    )


def monthly_shares(db: Database, run_id: str, genre: str) -> list[dict]:
    """The genre's share of each month's rating events, oldest month first."""
    projection = {
        "_id": 0,
        "ratingMonth": 1,
        "genreRatingCount": 1,
        "allRatingCount": 1,
        "ratingShare": 1,
        "partialMonth": 1,
    }
    return list(
        db.gold_genre_monthly.find({"runId": run_id, "genre": genre}, projection)
        .hint("gold_monthly_genre")
        .sort([("ratingMonth", 1)])
        .limit(600)
    )
