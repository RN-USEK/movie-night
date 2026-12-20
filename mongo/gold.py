"""Gold collections published by Spark and read by the dashboard.

A document id is the run id plus the row's grain, so publishing the same
run again replaces those rows and leaves any earlier run in place until
the new snapshot has been checked.
"""

from __future__ import annotations

from config import ALS_LIST_SIZE

PIPELINE_STATE_ID = "active"

SCORE_INDEXES = [
    (
        [("runId", 1), ("genres", 1), ("ratingCount", -1), ("movieId", 1)],
        "gold_scores_volume",
    ),
    (
        [
            ("runId", 1),
            ("genres", 1),
            ("adjustedRating", -1),
            ("movieId", 1),
            ("ratingCount", 1),
        ],
        "gold_scores_gems",
    ),
]
DECADE_INDEXES = [
    ([("runId", 1), ("genre", 1), ("releaseDecade", 1)], "gold_decade_genre"),
]
MONTHLY_INDEXES = [
    ([("runId", 1), ("genre", 1), ("ratingMonth", 1)], "gold_monthly_genre"),
]
FOR_YOU_INDEXES = [
    ([("runId", 1), ("userId", 1)], "gold_for_you_user"),
]
DIVISIVE_INDEXES = [
    ([("runId", 1), ("rank", 1)], "gold_divisive_rank"),
]
TAG_INDEXES = [
    ([("runId", 1), ("genre", 1), ("rank", 1)], "gold_tags_genre"),
]

_INT = {"bsonType": "int"}
_NUMBER = {"bsonType": "double"}
_STRING = {"bsonType": "string", "minLength": 1}

SCORE_SCHEMA = {
    "bsonType": "object",
    "required": [
        "_id",
        "runId",
        "movieId",
        "title",
        "genres",
        "releaseDecade",
        "ratingCount",
        "meanRating",
        "adjustedRating",
    ],
    "additionalProperties": False,
    "properties": {
        "_id": _STRING,
        "runId": _STRING,
        "movieId": {**_INT, "minimum": 1},
        "title": _STRING,
        "genres": {
            "bsonType": "array",
            "items": _STRING,
        },
        "releaseDecade": {"bsonType": ["int", "null"]},
        "ratingCount": {**_INT, "minimum": 1},
        "meanRating": _NUMBER,
        "adjustedRating": _NUMBER,
    },
}

DECADE_SCHEMA = {
    "bsonType": "object",
    "required": [
        "_id",
        "runId",
        "genre",
        "releaseDecade",
        "ratingCount",
        "movieCount",
        "meanRating",
    ],
    "additionalProperties": False,
    "properties": {
        "_id": _STRING,
        "runId": _STRING,
        "genre": _STRING,
        "releaseDecade": _INT,
        "ratingCount": {**_INT, "minimum": 1},
        "movieCount": {**_INT, "minimum": 1},
        "meanRating": _NUMBER,
    },
}

MONTHLY_SCHEMA = {
    "bsonType": "object",
    "required": [
        "_id",
        "runId",
        "genre",
        "ratingMonth",
        "genreRatingCount",
        "allRatingCount",
        "ratingShare",
        "partialMonth",
    ],
    "additionalProperties": False,
    "properties": {
        "_id": _STRING,
        "runId": _STRING,
        "genre": _STRING,
        "ratingMonth": {"bsonType": "string", "pattern": r"^[0-9]{4}-[0-9]{2}$"},
        "genreRatingCount": {**_INT, "minimum": 0},
        "allRatingCount": {**_INT, "minimum": 1},
        "ratingShare": {"bsonType": "double", "minimum": 0},
        "partialMonth": {"bsonType": "bool"},
    },
}

_ITEM = {
    "bsonType": "object",
    "required": ["rank", "movieId", "title", "method"],
    "additionalProperties": False,
    "properties": {
        "rank": {**_INT, "minimum": 1, "maximum": ALS_LIST_SIZE},
        "movieId": {**_INT, "minimum": 1},
        "title": _STRING,
        "score": {"bsonType": ["double", "null"]},
        "method": {"enum": ["als", "popular_fallback"]},
    },
}

FOR_YOU_SCHEMA = {
    "bsonType": "object",
    "required": ["_id", "runId", "userId", "sampleRank", "method", "items"],
    "additionalProperties": False,
    "properties": {
        "_id": _STRING,
        "runId": _STRING,
        "userId": {**_INT, "minimum": 1},
        "sampleRank": {**_INT, "minimum": 1},
        "method": {"enum": ["als", "mixed", "popular_fallback"]},
        "items": {
            "bsonType": "array",
            "minItems": ALS_LIST_SIZE,
            "maxItems": ALS_LIST_SIZE,
            "items": _ITEM,
        },
    },
}

DIVISIVE_SCHEMA = {
    "bsonType": "object",
    "required": [
        "_id",
        "runId",
        "movieId",
        "title",
        "ratingCount",
        "p25",
        "median",
        "p75",
        "iqr",
        "rank",
    ],
    "additionalProperties": False,
    "properties": {
        "_id": _STRING,
        "runId": _STRING,
        "movieId": {**_INT, "minimum": 1},
        "title": _STRING,
        "ratingCount": {**_INT, "minimum": 1},
        "p25": _NUMBER,
        "median": _NUMBER,
        "p75": _NUMBER,
        "iqr": {"bsonType": "double", "minimum": 0},
        "rank": {**_INT, "minimum": 1},
    },
}

TAG_SCHEMA = {
    "bsonType": "object",
    "required": [
        "_id",
        "runId",
        "genre",
        "rank",
        "tag",
        "distinctTaggers",
        "applications",
    ],
    "additionalProperties": False,
    "properties": {
        "_id": _STRING,
        "runId": _STRING,
        "genre": _STRING,
        "rank": {**_INT, "minimum": 1},
        "tag": _STRING,
        "distinctTaggers": {**_INT, "minimum": 1},
        "applications": {**_INT, "minimum": 1},
    },
}

PIPELINE_STATE_SCHEMA = {
    "bsonType": "object",
    "required": [
        "_id",
        "activeRunId",
        "profile",
        "publishedAt",
        "cohortSize",
        "ratingEvents",
        "counts",
    ],
    "additionalProperties": False,
    "properties": {
        "_id": {"enum": [PIPELINE_STATE_ID]},
        "activeRunId": _STRING,
        "profile": _STRING,
        "publishedAt": {"bsonType": "date"},
        "cohortSize": {**_INT, "minimum": 1},
        "ratingEvents": {**_INT, "minimum": 1},
        "cohortMean": {"bsonType": ["double", "null"]},
        "counts": {"bsonType": "object"},
    },
}

GOLD_COLLECTIONS = {
    "gold_movie_scores": {"schema": SCORE_SCHEMA, "indexes": SCORE_INDEXES},
    "gold_genre_decade": {"schema": DECADE_SCHEMA, "indexes": DECADE_INDEXES},
    "gold_genre_monthly": {"schema": MONTHLY_SCHEMA, "indexes": MONTHLY_INDEXES},
    "gold_for_you": {"schema": FOR_YOU_SCHEMA, "indexes": FOR_YOU_INDEXES},
    "gold_divisive": {"schema": DIVISIVE_SCHEMA, "indexes": DIVISIVE_INDEXES},
    "gold_collection_tags": {"schema": TAG_SCHEMA, "indexes": TAG_INDEXES},
    "pipeline_state": {"schema": PIPELINE_STATE_SCHEMA, "indexes": []},
}


def document_id(run_id: str, *parts: object) -> str:
    """Stable id for one gold row. A second publish of the same run replaces it."""
    if not run_id:
        raise ValueError("run id is required")
    text = [run_id, *(str(part) for part in parts)]
    if any(part == "" for part in text):
        raise ValueError("gold id parts must be non-empty")
    return ":".join(text)
