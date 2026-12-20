"""Load movies, the sampled user cohort, and tag summaries into MongoDB.

Reruns upsert by _id. User-created watchlist rows are not rewritten.
Pass clean=True only when the release or cohort rule changes and saved
watchlist rows should be dropped with the operational collections.
"""

from __future__ import annotations

import csv
import hashlib
import json
import platform
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pymongo
from pymongo import MongoClient, UpdateOne
from pymongo.collection import Collection
from pymongo.database import Database

from config import BATCH_SIZE, COURSE_CHECKSUMS, MANIFEST_DIR, MONGO_URI, PROFILES
from mongo.cohort import select_cohort
from mongo.parse import (
    normalize_tag,
    parse_genres,
    parse_release_year,
    release_decade,
    title_sort_key,
    top_tags,
)
from mongo.schema import COLLECTIONS


def connect(uri: str = MONGO_URI) -> MongoClient:
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")
    return client


def file_md5(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_course_checksums(data_dir: Path) -> dict[str, str]:
    checksums: dict[str, str] = {}
    for name, expected in COURSE_CHECKSUMS.items():
        path = data_dir / name
        if not path.is_file():
            raise FileNotFoundError(f"missing {path}")
        actual = file_md5(path)
        checksums[name] = actual
        if actual != expected:
            raise ValueError(f"{name} md5 {actual} does not match published {expected}")
    return checksums


def ensure_collection(db: Database, name: str, schema: dict, indexes: list) -> None:
    validator = {"$jsonSchema": schema}
    options = {
        "validator": validator,
        "validationLevel": "strict",
        "validationAction": "error",
    }
    if name in db.list_collection_names():
        db.command({"collMod": name, **options})
    else:
        db.create_collection(name, **options)
    collection = db[name]
    for keys, index_name in indexes:
        collection.create_index(keys, name=index_name)


def ensure_operational_collections(db: Database) -> None:
    for name, spec in COLLECTIONS.items():
        ensure_collection(db, name, spec["schema"], spec["indexes"])


def drop_operational_collections(db: Database) -> None:
    for name in COLLECTIONS:
        db[name].drop()


def _as_int32(value: int, label: str) -> int:
    """Return a Python int that PyMongo stores as BSON int32.

    PyMongo 4.19 encodes a Python int as int32 when it fits. The validators
    require bsonType int, so ids and counts must stay inside that range.
    """
    if value < 1 or value > 2_147_483_647:
        raise ValueError(f"{label} {value} is outside positive int32")
    return int(value)


def _read_movies(path: Path) -> tuple[dict[int, dict], Counter]:
    movies: dict[int, dict] = {}
    stats: Counter = Counter()
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        expected = {"movieId", "title", "genres"}
        if reader.fieldnames is None or expected - set(reader.fieldnames):
            raise ValueError(f"{path} must contain columns {sorted(expected)}")
        for row in reader:
            stats["source_rows"] += 1
            try:
                movie_id = int(row["movieId"])
            except (TypeError, ValueError):
                stats["rejected_movie_id"] += 1
                continue
            if movie_id < 1:
                stats["rejected_movie_id"] += 1
                continue
            title = row["title"] if row["title"] is not None else ""
            if title == "":
                stats["rejected_empty_title"] += 1
                continue
            if movie_id in movies:
                stats["duplicate_movie_id"] += 1
            year = parse_release_year(title)
            movies[movie_id] = {
                "_id": _as_int32(movie_id, "movieId"),
                "title": title,
                "titleSort": title_sort_key(title),
                "releaseYear": None if year is None else _as_int32(year, "releaseYear"),
                "releaseDecade": (
                    None if year is None else _as_int32(release_decade(year), "releaseDecade")
                ),
                "genres": parse_genres(row["genres"] or ""),
                "topTags": [],
            }
            if year is None:
                stats["missing_release_year"] += 1
            if not movies[movie_id]["genres"]:
                stats["missing_genres"] += 1
    return movies, stats


def _read_tag_counts(path: Path, movie_ids: set[int]) -> tuple[dict[int, Counter], Counter]:
    counts: dict[int, Counter] = {}
    stats: Counter = Counter()
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        expected = {"userId", "movieId", "tag", "timestamp"}
        if reader.fieldnames is None or expected - set(reader.fieldnames):
            raise ValueError(f"{path} must contain columns {sorted(expected)}")
        for row in reader:
            stats["source_rows"] += 1
            try:
                movie_id = int(row["movieId"])
            except (TypeError, ValueError):
                stats["rejected_movie_id"] += 1
                continue
            if movie_id not in movie_ids:
                stats["unknown_movie"] += 1
                continue
            tag = normalize_tag(row.get("tag"))
            if tag is None:
                stats["blank_tag"] += 1
                continue
            counts.setdefault(movie_id, Counter())[tag] += 1
            stats["counted_applications"] += 1
    return counts, stats


def _read_user_ids(path: Path) -> tuple[set[int], Counter]:
    users: set[int] = set()
    stats: Counter = Counter()
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        expected = {"userId", "movieId", "rating", "timestamp"}
        if reader.fieldnames is None or expected - set(reader.fieldnames):
            raise ValueError(f"{path} must contain columns {sorted(expected)}")
        for row in reader:
            stats["source_rows"] += 1
            if stats["source_rows"] % 5_000_000 == 0:
                print(
                    f"  scanned {stats['source_rows']:,} rating rows, "
                    f"{len(users):,} distinct users",
                    flush=True,
                )
            try:
                user_id = int(row["userId"])
            except (TypeError, ValueError):
                stats["rejected_user_id"] += 1
                continue
            if user_id < 1:
                stats["rejected_user_id"] += 1
                continue
            users.add(user_id)
    print(
        f"  scanned {stats['source_rows']:,} rating rows, "
        f"{len(users):,} distinct users",
        flush=True,
    )
    return users, stats


def _bulk_upsert(collection: Collection, documents: list[dict]) -> int:
    if not documents:
        return 0
    written = 0
    for start in range(0, len(documents), BATCH_SIZE):
        batch = documents[start : start + BATCH_SIZE]
        operations = [
            UpdateOne({"_id": document["_id"]}, {"$set": _fields(document)}, upsert=True)
            for document in batch
        ]
        result = collection.bulk_write(operations, ordered=False)
        written += result.upserted_count + result.modified_count + result.matched_count
    return written


def _fields(document: dict) -> dict:
    return {key: value for key, value in document.items() if key != "_id"}


def _delete_stale(collection: Collection, keep_ids: list) -> int:
    if not keep_ids:
        result = collection.delete_many({})
        return result.deleted_count
    result = collection.delete_many({"_id": {"$nin": keep_ids}})
    return result.deleted_count


def load_profile(db: Database, profile_name: str, clean: bool = False) -> dict:
    if profile_name not in PROFILES:
        raise ValueError(f"unknown profile {profile_name}")
    profile = PROFILES[profile_name]
    data_dir: Path = profile["data_dir"]
    movies_path = data_dir / "movies.csv"
    ratings_path = data_dir / "ratings.csv"
    tags_path = data_dir / "tags.csv"
    for path in (movies_path, ratings_path, tags_path):
        if not path.is_file():
            raise FileNotFoundError(path)

    checksums = (
        verify_course_checksums(data_dir)
        if profile["verify_checksums"]
        else {name: file_md5(data_dir / name) for name in ("movies.csv", "ratings.csv", "tags.csv")}
    )

    if clean:
        print(f"dropping operational collections in {db.name}", flush=True)
        drop_operational_collections(db)
    ensure_operational_collections(db)

    print(f"reading {movies_path}", flush=True)
    movies, movie_stats = _read_movies(movies_path)
    expected_movies = profile["expected_movies"]
    if expected_movies is not None and len(movies) != expected_movies:
        raise ValueError(
            f"{profile_name} produced {len(movies)} movies, expected {expected_movies}"
        )

    print(f"reading {tags_path}", flush=True)
    tag_counts, tag_stats = _read_tag_counts(tags_path, set(movies))
    for movie_id, movie in movies.items():
        ranked = top_tags(tag_counts.get(movie_id, Counter()))
        movie["topTags"] = [
            {"tag": item["tag"], "applications": _as_int32(item["applications"], "applications")}
            for item in ranked
        ]

    print(f"upserting {len(movies):,} movies", flush=True)
    movie_docs = [movies[movie_id] for movie_id in sorted(movies)]
    _bulk_upsert(db.movies, movie_docs)
    removed_movies = _delete_stale(db.movies, [document["_id"] for document in movie_docs])

    print(f"reading {ratings_path}", flush=True)
    user_ids, rating_stats = _read_user_ids(ratings_path)
    cohort = select_cohort(user_ids, profile["cohort_size"])
    if len(cohort) < profile["cohort_size"]:
        raise ValueError(
            f"{profile_name} found {len(cohort)} valid users, "
            f"cohort size is {profile['cohort_size']}"
        )
    profiles = [
        {"_id": _as_int32(user_id, "userId"), "sampleRank": _as_int32(rank, "sampleRank")}
        for user_id, rank in cohort
    ]
    print(f"upserting {len(profiles):,} user profiles", flush=True)
    _bulk_upsert(db.user_profiles, profiles)
    removed_profiles = _delete_stale(
        db.user_profiles, [document["_id"] for document in profiles]
    )

    summary = {
        "profile": profile_name,
        "database": db.name,
        "loadedAt": datetime.now(timezone.utc).isoformat(),
        "python": platform.python_version(),
        "pymongo": pymongo.version,
        "checksums": checksums,
        "cohort": {
            "rule": 'SHA-256("movie-night-v1:" + decimal user id), tie-break numeric user id',
            "cohortSize": profile["cohort_size"],
            "distinctValidUsers": len(user_ids),
            "loadedProfiles": len(profiles),
            "firstUserId": profiles[0]["_id"],
            "lastUserId": profiles[-1]["_id"],
        },
        "counts": {
            "movies": db.movies.count_documents({}),
            "user_profiles": db.user_profiles.count_documents({}),
            "watchlist": db.watchlist.count_documents({}),
        },
        "removedStale": {"movies": removed_movies, "user_profiles": removed_profiles},
        "movies": {key: int(value) for key, value in movie_stats.items()},
        "tags": {key: int(value) for key, value in tag_stats.items()},
        "ratingsScan": {key: int(value) for key, value in rating_stats.items()},
    }
    summary["counts"]["moviesPlusProfiles"] = (
        summary["counts"]["movies"] + summary["counts"]["user_profiles"]
    )
    _write_manifest(profile_name, summary)
    return summary


def _write_manifest(profile_name: str, summary: dict) -> None:
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    payload = json.loads(json.dumps(summary, default=int))
    path = MANIFEST_DIR / f"{profile_name}-load.json"
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {path}", flush=True)


def watchlist_id(user_id: int, movie_id: int) -> str:
    return f"{int(user_id)}:{int(movie_id)}"


def save_watchlist(
    db: Database,
    user_id: int,
    movie_id: int,
    source: str,
    added_at: datetime,
) -> bool:
    """Insert a pair once. A repeat keeps the original addedAt and returns False."""
    if added_at.tzinfo is None:
        raise ValueError("addedAt must be timezone-aware UTC")
    user_key = _as_int32(user_id, "userId")
    movie_key = _as_int32(movie_id, "movieId")
    if db.user_profiles.find_one({"_id": user_key}, {"_id": 1}) is None:
        raise ValueError(f"userId {user_id} is not in user_profiles")
    if db.movies.find_one({"_id": movie_key}, {"_id": 1}) is None:
        raise ValueError(f"movieId {movie_id} is not in movies")
    document_id = watchlist_id(user_id, movie_id)
    result = db.watchlist.update_one(
        {"_id": document_id},
        {
            "$setOnInsert": {
                "userId": user_key,
                "movieId": movie_key,
                "addedAt": added_at,
                "source": source,
            }
        },
        upsert=True,
    )
    return result.upserted_id is not None


def seed_demo(db: Database) -> dict:
    """Create reproducible demo_seed rows for the two lowest sample ranks.

    Timestamps are fixed so the first seed is deterministic. Repeating the
    command keeps those timestamps because the write uses $setOnInsert.
    """
    users = list(
        db.user_profiles.find({}, {"_id": 1, "sampleRank": 1}).sort("sampleRank", 1).limit(2)
    )
    movies = list(db.movies.find({}, {"_id": 1}).sort("_id", 1).limit(2))
    if len(users) < 2 or len(movies) < 2:
        raise ValueError("seed-demo needs at least two profiles and two movies")
    base = datetime(2024, 1, 1, tzinfo=timezone.utc)
    created = []
    for user_offset, user in enumerate(users):
        for movie_offset, movie in enumerate(movies):
            added_at = base.replace(day=1 + user_offset * 2 + movie_offset)
            was_created = save_watchlist(
                db,
                int(user["_id"]),
                int(movie["_id"]),
                "demo_seed",
                added_at,
            )
            created.append(
                {
                    "_id": watchlist_id(int(user["_id"]), int(movie["_id"])),
                    "created": was_created,
                    "addedAt": added_at.isoformat(),
                }
            )
    return {
        "database": db.name,
        "watchlist": db.watchlist.count_documents({}),
        "demoSeed": db.watchlist.count_documents({"source": "demo_seed"}),
        "rows": created,
    }
