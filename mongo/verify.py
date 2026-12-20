"""Checks for a loaded profile, including a real validator rejection."""

from __future__ import annotations

import json
from typing import Any

from pymongo.database import Database
from pymongo.errors import WriteError

from config import EVIDENCE_DIR, PROFILES
from mongo.schema import COLLECTIONS

PROBE_INVALID_ID = 2_000_000_001
PROBE_VALID_ID = 2_000_000_002


def _movie(db: Database, movie_id: int) -> dict | None:
    return db.movies.find_one({"_id": int(movie_id)})


def _content_problems(db: Database, profile_name: str) -> list[str]:
    """Spot-check parsed fields that a document count cannot catch."""
    problems: list[str] = []
    if profile_name == "course":
        toy = _movie(db, 1)
        if toy is None:
            return ["course movie 1 is missing"]
        if toy.get("title") != "Toy Story (1995)":
            problems.append(f"movie 1 title is {toy.get('title')!r}")
        if toy.get("releaseYear") != 1995 or toy.get("releaseDecade") != 1990:
            problems.append(
                f"movie 1 year/decade is {toy.get('releaseYear')}/{toy.get('releaseDecade')}"
            )
        if toy.get("genres") != ["Adventure", "Animation", "Children", "Comedy", "Fantasy"]:
            problems.append(f"movie 1 genres are {toy.get('genres')}")
        if toy.get("titleSort") != "toy story (1995)":
            problems.append(f"movie 1 titleSort is {toy.get('titleSort')!r}")
        return problems

    amelie = _movie(db, 1)
    if amelie is None:
        return ["smoke movie 1 is missing"]
    if amelie.get("title") != "Amélie (2001)":
        problems.append(f"smoke movie 1 title is {amelie.get('title')!r}")
    if amelie.get("releaseYear") != 2001 or amelie.get("releaseDecade") != 2000:
        problems.append("smoke movie 1 year was not parsed as 2001 / 2000")
    if amelie.get("genres") != ["Comedy", "Romance"]:
        problems.append(f"smoke movie 1 genres are {amelie.get('genres')}")
    tags = [(item["tag"], int(item["applications"])) for item in amelie.get("topTags", [])]
    expected_tags = [("paris", 3), ("café", 2), ("french", 2), ("cafe", 1), ("oscar", 1)]
    if tags != expected_tags:
        problems.append(f"smoke movie 1 topTags are {tags}")

    untitled_year = _movie(db, 2)
    if untitled_year is None or untitled_year.get("releaseYear") is not None:
        problems.append("smoke movie 2 should keep an unknown release year")
    multi = _movie(db, 3)
    if multi is None or multi.get("genres") != ["Action", "Sci-Fi"]:
        problems.append(f"smoke movie 3 genres are {None if multi is None else multi.get('genres')}")
    bare = _movie(db, 4)
    if bare is None or bare.get("genres") != []:
        problems.append("smoke movie 4 should have no genres")
    ranged = _movie(db, 7)
    if ranged is None or ranged.get("releaseYear") is not None:
        problems.append("smoke movie 7 should keep the year range unknown")
    spaced = _movie(db, 6)
    if spaced is None or spaced.get("releaseYear") != 1948:
        problems.append("smoke movie 6 should parse the year before its trailing space")
    return problems


def _jsonable(value: Any) -> Any:
    return json.loads(json.dumps(value, default=str))


def capture_validator_rejection(db: Database) -> dict:
    """Insert a movie whose genres field is a string, then clean up a valid insert.

    The invalid write must fail closed. The valid write proves the validator
    still accepts a normal document, and deleting it restores the count.
    """
    movies = db.movies
    before = movies.count_documents({})
    invalid = {
        "_id": int(PROBE_INVALID_ID),
        "title": "Validator rejection probe",
        "titleSort": "validator rejection probe",
        "releaseYear": None,
        "releaseDecade": None,
        "genres": "Comedy",
        "topTags": [],
    }
    try:
        movies.insert_one(invalid)
    except WriteError as exc:
        rejection = {
            "code": exc.code,
            "message": exc.details.get("errmsg") if exc.details else str(exc),
            "details": _jsonable(exc.details),
        }
    else:
        movies.delete_one({"_id": int(PROBE_INVALID_ID)})
        raise AssertionError("validator accepted a movie whose genres field is a string")

    valid = {
        "_id": int(PROBE_VALID_ID),
        "title": "Validator acceptance probe",
        "titleSort": "validator acceptance probe",
        "releaseYear": None,
        "releaseDecade": None,
        "genres": ["Comedy"],
        "topTags": [],
    }
    movies.insert_one(valid)
    if movies.find_one({"_id": int(PROBE_VALID_ID)}, {"_id": 1}) is None:
        raise AssertionError("valid probe insert was not stored")
    movies.delete_one({"_id": int(PROBE_VALID_ID)})
    after = movies.count_documents({})
    if after != before:
        raise AssertionError(f"probe cleanup changed the movie count from {before} to {after}")
    if movies.find_one({"_id": int(PROBE_INVALID_ID)}, {"_id": 1}) is not None:
        raise AssertionError("invalid probe document remained in movies")

    evidence = {
        "database": db.name,
        "collection": "movies",
        "attempt": "genres stored as a string instead of an array",
        "movieCountBefore": before,
        "movieCountAfter": after,
        "rejection": rejection,
    }
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE_DIR / f"{db.name}-validator-rejection.json"
    path.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    evidence["evidencePath"] = str(path)
    return evidence


def _validation_options(db: Database, name: str) -> dict:
    info = db.command("listCollections", filter={"name": name})["cursor"]["firstBatch"]
    if not info:
        raise AssertionError(f"collection {name} is missing")
    options = info[0].get("options", {})
    return options


def verify_profile(db: Database, profile_name: str) -> dict:
    if profile_name not in PROFILES:
        raise ValueError(f"unknown profile {profile_name}")
    profile = PROFILES[profile_name]
    if db.name != profile["database"]:
        raise AssertionError(f"connected to {db.name}, expected {profile['database']}")

    problems: list[str] = []
    counts = {}
    for name in COLLECTIONS:
        counts[name] = db[name].count_documents({})
        options = _validation_options(db, name)
        if options.get("validationLevel") != "strict":
            problems.append(f"{name} validationLevel is {options.get('validationLevel')}")
        if options.get("validationAction") != "error":
            problems.append(f"{name} validationAction is {options.get('validationAction')}")
        validator = options.get("validator", {})
        if "$jsonSchema" not in validator:
            problems.append(f"{name} has no $jsonSchema validator")

    counts["moviesPlusProfiles"] = counts["movies"] + counts["user_profiles"]
    if counts["movies"] != profile["expected_movies"]:
        problems.append(
            f"movies count {counts['movies']} != {profile['expected_movies']}"
        )
    if counts["user_profiles"] != profile["cohort_size"]:
        problems.append(
            f"user_profiles count {counts['user_profiles']} != {profile['cohort_size']}"
        )

    ranks = db.user_profiles.distinct("sampleRank")
    if len(ranks) != counts["user_profiles"]:
        problems.append("sampleRank values are not unique")
    if ranks and (min(ranks) != 1 or max(ranks) != counts["user_profiles"]):
        problems.append(
            f"sampleRank range is {min(ranks) if ranks else None}..{max(ranks) if ranks else None}"
        )

    index_names = set(db.movies.index_information())
    for required in ("serving_decade_title", "serving_title_prefix", "serving_tag"):
        if required not in index_names:
            problems.append(f"movies is missing index {required}")
    if "serving_user_recent" not in db.watchlist.index_information():
        problems.append("watchlist is missing index serving_user_recent")
    problems.extend(_content_problems(db, profile_name))

    if problems:
        raise AssertionError("; ".join(problems))

    rejection = capture_validator_rejection(db)
    return {"database": db.name, "counts": counts, "rejection": rejection}
