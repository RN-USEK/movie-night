"""Operational queries O1–O8.

Each function is the query behind one user story. Results are bounded.
Title search and tag browse normalize the caller's text with the same
rules as the loader, then match that stored form exactly.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any

from pymongo.database import Database

from mongo.loader import save_watchlist, seed_demo, watchlist_id
from mongo.parse import normalize_tag, title_sort_key

CARD_FIELDS = {
    "title": 1,
    "releaseYear": 1,
    "genres": 1,
    "topTags": 1,
    "titleSort": 1,
}
NO_GENRE_MESSAGE = (
    "This movie lists no genres, so there are no similar titles to suggest."
)
MULTI_GENRE_LABEL = (
    "A movie is counted once for each of its genres. "
    "The genre counts can add up to more than the number of movies."
)


_REGEX_META = re.compile(r"([.^$*+?{}\[\]|()\\])")


def title_prefix_pattern(prefix: str) -> str:
    """Return an anchored, case-sensitive pattern for a normalized title prefix."""
    if prefix is None or prefix.strip() == "":
        raise ValueError("title prefix must not be empty")
    normalized = title_sort_key(prefix.strip())
    if normalized == "":
        raise ValueError("title prefix must not be empty")
    return "^" + _REGEX_META.sub(r"\\\1", normalized)


def canonical_tag(tag: str) -> str:
    """Normalize a tag the caller typed. Reject a blank tag."""
    normalized = normalize_tag(tag)
    if normalized is None:
        raise ValueError("tag must not be empty")
    return normalized


def _as_utc(value: datetime) -> datetime:
    """MongoDB returns UTC datetimes without tzinfo. Treat those as UTC."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _jsonable(value: Any) -> Any:
    if isinstance(value, datetime):
        return _as_utc(value).isoformat()
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_jsonable(item) for item in value]
    return value


def _movies(db: Database, collection: str):
    return db[collection]


def movie_card(db: Database, movie_id: int) -> dict:
    """O1. Open one movie card by its catalogue id."""
    document = db.movies.find_one(
        {"_id": int(movie_id)},
        {"title": 1, "releaseYear": 1, "genres": 1, "topTags": 1},
    )
    if document is None:
        return {
            "movieId": int(movie_id),
            "found": False,
            "message": f"No movie with _id {movie_id}.",
        }
    return {
        "movieId": int(document["_id"]),
        "found": True,
        "title": document["title"],
        "releaseYear": document["releaseYear"],
        "genres": document["genres"],
        "topTags": _jsonable(document["topTags"]),
    }


def browse_decade_spec(decade: int, min_year: int) -> dict:
    return {
        "filter": {
            "releaseDecade": int(decade),
            "releaseYear": {"$gte": int(min_year)},
        },
        "projection": dict(CARD_FIELDS),
        "sort": [("titleSort", 1), ("_id", 1)],
        "limit": 25,
    }


def browse_decade(
    db: Database,
    decade: int,
    min_year: int,
    collection: str = "movies",
) -> list[dict]:
    """O2. Alphabetical cards in one decade, from a minimum release year."""
    spec = browse_decade_spec(decade, min_year)
    cursor = (
        _movies(db, collection)
        .find(spec["filter"], spec["projection"])
        .sort(spec["sort"])
        .limit(spec["limit"])
    )
    return [_jsonable(document) for document in cursor]


def search_titles_spec(prefix: str) -> dict:
    pattern = title_prefix_pattern(prefix)
    return {
        "filter": {"titleSort": {"$regex": pattern}},
        "projection": {"title": 1, "releaseYear": 1, "titleSort": 1},
        "sort": [("titleSort", 1), ("_id", 1)],
        "limit": 20,
        "pattern": pattern,
    }


def search_titles(
    db: Database,
    prefix: str,
    collection: str = "movies",
) -> dict:
    """O3. Titles whose normalized form starts with the caller's prefix."""
    spec = search_titles_spec(prefix)
    cursor = (
        _movies(db, collection)
        .find(spec["filter"], spec["projection"])
        .sort(spec["sort"])
        .limit(spec["limit"])
    )
    return {
        "prefix": prefix.strip(),
        "normalizedPrefix": title_sort_key(prefix.strip()),
        "pattern": spec["pattern"],
        "items": [_jsonable(document) for document in cursor],
    }


def _similar_pipeline(genres: list[str], tags: list[str], movie_id: int) -> list[dict]:
    return [
        {
            "$match": {
                "_id": {"$ne": int(movie_id)},
                "genres": {"$in": genres},
            }
        },
        {
            "$addFields": {
                "sharedGenres": {"$setIntersection": ["$genres", genres]},
                "sharedTags": {
                    "$setIntersection": [
                        {
                            "$map": {
                                "input": "$topTags",
                                "as": "entry",
                                "in": "$$entry.tag",
                            }
                        },
                        tags,
                    ]
                },
            }
        },
        {
            "$addFields": {
                "sharedGenreCount": {"$size": "$sharedGenres"},
                "sharedTagCount": {"$size": "$sharedTags"},
            }
        },
        {"$sort": {"sharedGenreCount": -1, "sharedTagCount": -1, "_id": 1}},
        {"$limit": 10},
        {
            "$project": {
                "title": 1,
                "sharedGenreCount": 1,
                "sharedTagCount": 1,
                "sharedGenres": 1,
            }
        },
    ]


def similar_movies(db: Database, movie_id: int) -> dict:
    """O4. Ten other movies that share genres, then tags, with this one."""
    source = db.movies.find_one(
        {"_id": int(movie_id)},
        {"title": 1, "genres": 1, "topTags": 1},
    )
    if source is None:
        return {
            "movieId": int(movie_id),
            "found": False,
            "items": [],
            "message": f"No movie with _id {movie_id}.",
        }
    genres = list(source.get("genres") or [])
    if not genres:
        return {
            "movieId": int(movie_id),
            "found": True,
            "title": source["title"],
            "items": [],
            "message": NO_GENRE_MESSAGE,
        }
    tags = [entry["tag"] for entry in source.get("topTags") or []]
    pipeline = _similar_pipeline(genres, tags, int(movie_id))
    items = [
        _jsonable(document)
        for document in db.movies.aggregate(pipeline, allowDiskUse=True)
    ]
    return {
        "movieId": int(movie_id),
        "found": True,
        "title": source["title"],
        "items": items,
    }


def watchlist_pipeline(user_id: int) -> list[dict]:
    return [
        {"$match": {"userId": int(user_id)}},
        {"$sort": {"addedAt": -1, "_id": 1}},
        {"$limit": 25},
        {
            "$lookup": {
                "from": "movies",
                "localField": "movieId",
                "foreignField": "_id",
                "as": "movie",
            }
        },
        {"$unwind": "$movie"},
        {"$project": {"_id": 0, "title": "$movie.title", "addedAt": 1}},
    ]


def watchlist_titles(db: Database, user_id: int) -> dict:
    """O5. Current watchlist titles, newest save first."""
    if db.user_profiles.find_one({"_id": int(user_id)}, {"_id": 1}) is None:
        return {
            "userId": int(user_id),
            "found": False,
            "items": [],
            "message": f"No user profile with _id {user_id}.",
        }
    items = [
        _jsonable(document)
        for document in db.watchlist.aggregate(watchlist_pipeline(int(user_id)))
    ]
    return {"userId": int(user_id), "found": True, "items": items}


def decade_mix_pipeline(decade: int) -> list[dict]:
    return [
        {"$match": {"releaseDecade": int(decade)}},
        {
            "$facet": {
                "movieCount": [{"$count": "count"}],
                "missingGenreCount": [
                    {"$match": {"genres": {"$size": 0}}},
                    {"$count": "count"},
                ],
                "genreBreakdown": [
                    {"$unwind": "$genres"},
                    {"$group": {"_id": "$genres", "movieCount": {"$sum": 1}}},
                    {"$sort": {"movieCount": -1, "_id": 1}},
                    {
                        "$project": {
                            "_id": 0,
                            "genre": "$_id",
                            "movieCount": 1,
                        }
                    },
                ],
            }
        },
    ]


def _facet_count(rows: list[dict]) -> int:
    if not rows:
        return 0
    return int(rows[0].get("count", 0))


def decade_genre_mix(db: Database, decade: int) -> dict:
    """O6. Genre mix for one release decade. Multi-genre movies count once per genre."""
    raw = next(db.movies.aggregate(decade_mix_pipeline(int(decade))), None)
    if raw is None:
        raw = {"movieCount": [], "missingGenreCount": [], "genreBreakdown": []}
    breakdown = _jsonable(raw["genreBreakdown"])
    return {
        "releaseDecade": int(decade),
        "movieCount": _facet_count(raw["movieCount"]),
        "missingGenreCount": _facet_count(raw["missingGenreCount"]),
        "genreAssignmentCount": sum(item["movieCount"] for item in breakdown),
        "genreCountLabel": MULTI_GENRE_LABEL,
        "genreBreakdown": breakdown,
    }


def tag_browse_pipeline(tag: str) -> list[dict]:
    return [
        {"$match": {"topTags.tag": tag}},
        {"$unwind": "$topTags"},
        {"$match": {"topTags.tag": tag}},
        {"$sort": {"topTags.applications": -1, "_id": 1}},
        {"$limit": 20},
        {
            "$project": {
                "title": 1,
                "tag": "$topTags.tag",
                "applications": "$topTags.applications",
            }
        },
    ]


def movies_for_tag(
    db: Database,
    tag: str,
    collection: str = "movies",
) -> dict:
    """O7. Movies most often described by one normalized tag."""
    normalized = canonical_tag(tag)
    items = [
        _jsonable(document)
        for document in _movies(db, collection).aggregate(tag_browse_pipeline(normalized))
    ]
    return {"tag": normalized, "items": items}


def save_movie(db: Database, user_id: int, movie_id: int, source: str = "user") -> dict:
    """O8. Save a user–movie pair once. A second save keeps the original time."""
    if source is None or source.strip() == "":
        raise ValueError("watchlist source must not be empty")
    first_stamp = datetime.now(timezone.utc).replace(microsecond=0)
    count_before = db.watchlist.count_documents({})
    created = save_watchlist(db, int(user_id), int(movie_id), source.strip(), first_stamp)
    document_id = watchlist_id(int(user_id), int(movie_id))
    stored = db.watchlist.find_one({"_id": document_id})
    if stored is None:
        raise RuntimeError(f"watchlist upsert did not store {document_id}")
    original_stamp = _as_utc(stored["addedAt"])
    created_again = save_watchlist(
        db,
        int(user_id),
        int(movie_id),
        source.strip(),
        original_stamp + timedelta(days=1),
    )
    stored_again = db.watchlist.find_one({"_id": document_id})
    count_after = db.watchlist.count_documents({})
    movie = db.movies.find_one({"_id": int(movie_id)}, {"title": 1})
    return {
        "created": created,
        "repeatCreated": created_again,
        "addedAtUnchanged": _as_utc(stored_again["addedAt"]) == original_stamp,
        "rowCountUnchanged": count_after == count_before + (1 if created else 0),
        "entry": {
            "_id": stored_again["_id"],
            "userId": int(stored_again["userId"]),
            "movieId": int(stored_again["movieId"]),
            "title": None if movie is None else movie["title"],
            "addedAt": _as_utc(stored_again["addedAt"]).isoformat(),
            "source": stored_again["source"],
        },
    }


def discover_tag(db: Database) -> str:
    """Pick a tag that is stored on a loaded movie, preferring movie 1."""
    featured = db.movies.find_one({"_id": 1}, {"topTags": 1})
    if featured and featured.get("topTags"):
        return featured["topTags"][0]["tag"]
    other = db.movies.find_one({"topTags.0": {"$exists": True}}, {"topTags": 1})
    if other is None:
        raise ValueError("no movie has a topTags entry")
    return other["topTags"][0]["tag"]


def read_demo_inputs(db: Database) -> dict:
    """Inputs checked against the loaded catalogue before the read stories."""
    featured = db.movies.find_one(
        {"_id": 1},
        {"titleSort": 1, "releaseYear": 1, "releaseDecade": 1},
    )
    if featured is None:
        raise ValueError("movie 1 is not loaded")
    if featured.get("releaseYear") is None or featured.get("releaseDecade") is None:
        raise ValueError("movie 1 has no release year to browse")
    if db.movies.find_one({"_id": 3}, {"_id": 1}) is None:
        raise ValueError("movie 3 is not loaded")
    prefix = featured["titleSort"].split(" (", 1)[0].strip()
    if prefix == "":
        raise ValueError("movie 1 has an empty normalized title")
    profile = db.user_profiles.find_one({"sampleRank": 3}, {"_id": 1})
    if profile is None:
        raise ValueError("sampleRank 3 is not loaded")
    empty = db.movies.find_one({"genres": {"$size": 0}}, {"_id": 1, "title": 1})
    if empty is None:
        raise ValueError("no movie with an empty genre list is loaded")
    return {
        "movieId": 1,
        "decade": int(featured["releaseDecade"]),
        "minYear": int(featured["releaseYear"]),
        "prefix": prefix,
        "tag": discover_tag(db),
        "emptyGenreMovieId": int(empty["_id"]),
        "o8UserId": int(profile["_id"]),
        "o8MovieId": 3,
    }


def collect_stories(db: Database, profile_name: str) -> dict:
    """Run seed-demo, then save one sample response for each story."""
    from config import EVIDENCE_DIR

    inputs = read_demo_inputs(db)
    seeded_pairs = {row["_id"] for row in seed_demo(db)["rows"]}
    o8_pair = watchlist_id(inputs["o8UserId"], inputs["o8MovieId"])
    if o8_pair in seeded_pairs:
        raise ValueError(f"O8 pair {o8_pair} is already a demo_seed row")
    seeded_user = db.user_profiles.find_one(sort=[("sampleRank", 1)])
    o5_user = int(seeded_user["_id"])

    samples = {
        "O1": {
            "inputs": {"movieId": inputs["movieId"]},
            "result": movie_card(db, inputs["movieId"]),
        },
        "O2": {
            "inputs": {"releaseDecade": inputs["decade"], "minYear": inputs["minYear"]},
            "result": browse_decade(db, inputs["decade"], inputs["minYear"]),
        },
        "O3": {
            "inputs": {"prefix": inputs["prefix"]},
            "result": search_titles(db, inputs["prefix"]),
        },
        "O4": {
            "inputs": {
                "movieId": inputs["movieId"],
                "emptyGenreMovieId": inputs["emptyGenreMovieId"],
            },
            "result": similar_movies(db, inputs["movieId"]),
            "emptyGenres": similar_movies(db, inputs["emptyGenreMovieId"]),
        },
        "O5": {
            "inputs": {"userId": o5_user},
            "result": watchlist_titles(db, o5_user),
        },
        "O6": {
            "inputs": {"releaseDecade": inputs["decade"]},
            "result": decade_genre_mix(db, inputs["decade"]),
        },
        "O7": {
            "inputs": {"tag": inputs["tag"]},
            "result": movies_for_tag(db, inputs["tag"]),
        },
        "O8": {
            "inputs": {
                "userId": inputs["o8UserId"],
                "movieId": inputs["o8MovieId"],
                "source": "user",
            },
            "result": save_movie(db, inputs["o8UserId"], inputs["o8MovieId"], "user"),
        },
    }
    if not samples["O1"]["result"].get("found"):
        raise ValueError("O1 demo movie was not found")
    if not samples["O2"]["result"]:
        raise ValueError("O2 demo returned no cards")
    if not samples["O3"]["result"]["items"]:
        raise ValueError("O3 demo prefix matched no titles")
    if not samples["O4"]["result"]["items"]:
        raise ValueError("O4 demo returned no similar movies")
    if samples["O4"]["emptyGenres"].get("message") != NO_GENRE_MESSAGE:
        raise ValueError("O4 empty-genre case did not return the expected message")
    if not samples["O5"]["result"]["items"]:
        raise ValueError("O5 demo watchlist is empty")
    if samples["O6"]["result"]["movieCount"] <= 0:
        raise ValueError("O6 demo decade has no movies")
    if not samples["O7"]["result"]["items"]:
        raise ValueError("O7 demo tag matched no movies")
    o8 = samples["O8"]["result"]
    if not o8["addedAtUnchanged"] or not o8["rowCountUnchanged"] or o8["repeatCreated"]:
        raise ValueError(f"O8 repeat write did not keep the original row: {o8}")

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    paths = {}
    for story, payload in samples.items():
        body = {"profile": profile_name, "story": story, **payload}
        path = EVIDENCE_DIR / f"{profile_name}-{story}.json"
        path.write_text(json.dumps(body, indent=2, default=str) + "\n", encoding="utf-8")
        paths[story] = str(path)
    return {"profile": profile_name, "paths": paths, "inputs": inputs, "o5UserId": o5_user}
