"""Publish one verified gold snapshot without hiding the previous one.

Spark writes with replace-by-id. The active run pointer moves only after
the new rows, fields, and indexes check out. A failed publish leaves the
pointer where it was.
"""

from __future__ import annotations

import json
import os
import re
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

if os.name == "nt":
    import msvcrt
else:
    import fcntl

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import EVIDENCE_DIR, GOLD_ROOT, MANIFEST_DIR, MONGO_URI, PROFILES
from mongo.gold import GOLD_COLLECTIONS, PIPELINE_STATE_ID
from mongo.loader import connect, ensure_collection
from spark.session import build_session

_MEAN = re.compile(r"cohort mean of ([0-9]+(?:\.[0-9]+)?)")


def run_publish(profile_name: str) -> dict:
    """Write the latest gold tables for this profile into its own database."""
    profile = PROFILES[profile_name]
    run_id, gold_dir = _latest_gold(profile_name)
    rating_events, cohort_mean = _cohort_facts(profile_name, run_id)
    with _publish_lock(profile_name):
        spark = build_session(f"movie-night-publish-{profile_name}")
        client = connect()
        database = client[profile["database"]]
        try:
            previous = database.pipeline_state.find_one({"_id": PIPELINE_STATE_ID})
            for name, spec in GOLD_COLLECTIONS.items():
                ensure_collection(database, name, spec["schema"], spec["indexes"])
            frames = {
                "gold_movie_scores": _scores(spark, gold_dir / "gold_movie_scores", run_id),
                "gold_genre_decade": _decades(spark, gold_dir / "gold_genre_decade", run_id),
                "gold_genre_monthly": _months(spark, gold_dir / "gold_genre_monthly", run_id),
                "gold_divisive": _divisive(spark, gold_dir / "evidence_divisive", run_id),
                "gold_collection_tags": _tags(spark, gold_dir / "evidence_collection_tags", run_id),
            }
            expected = {name: frame.count() for name, frame in frames.items()}
            for name, frame in frames.items():
                if expected[name] < 1:
                    raise ValueError(f"{name} has no rows to publish")
                _write_collection(frame, profile["database"], name)
            counts = _verify(database, run_id, expected)
            published_at = datetime.now(timezone.utc)
            database.pipeline_state.replace_one(
                {"_id": PIPELINE_STATE_ID},
                {
                    "_id": PIPELINE_STATE_ID,
                    "activeRunId": run_id,
                    "profile": profile_name,
                    "publishedAt": published_at,
                    "cohortSize": int(profile["cohort_size"]),
                    "ratingEvents": int(rating_events),
                    "cohortMean": cohort_mean,
                    "counts": counts,
                },
                upsert=True,
            )
        finally:
            spark.stop()
            client.close()
    summary = {
        "profile": profile_name,
        "database": profile["database"],
        "runId": run_id,
        "previousRunId": None if previous is None else previous.get("activeRunId"),
        "ratingEvents": rating_events,
        "cohortMean": cohort_mean,
        "counts": counts,
        "indexes": {
            name: [index_name for _, index_name in spec["indexes"]]
            for name, spec in GOLD_COLLECTIONS.items()
        },
    }
    path = EVIDENCE_DIR / f"{profile_name}-publish.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    summary["evidencePath"] = str(path)
    return summary


def _latest_gold(profile_name: str) -> tuple[str, Path]:
    pointer = GOLD_ROOT / profile_name / "LATEST"
    if not pointer.is_file():
        raise ValueError(
            f"no gold tables for {profile_name}; run python -m project analytics --profile {profile_name}"
        )
    run_id = pointer.read_text(encoding="utf-8").strip()
    path = GOLD_ROOT / profile_name / run_id
    if not path.is_dir():
        raise ValueError(f"gold pointer {run_id} does not match a directory")
    return run_id, path


def _cohort_facts(profile_name: str, run_id: str) -> tuple[int, float | None]:
    manifest_path = MANIFEST_DIR / f"{profile_name}-silver.json"
    if not manifest_path.is_file():
        raise ValueError(f"missing silver manifest {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("runId") != run_id:
        raise ValueError(
            f"gold run {run_id} does not match silver manifest {manifest.get('runId')}"
        )
    rating_events = int(manifest["ratings"]["finalRows"])
    answer_path = EVIDENCE_DIR / f"{profile_name}-A1.json"
    cohort_mean = None
    if answer_path.is_file():
        answer = json.loads(answer_path.read_text(encoding="utf-8"))
        if answer.get("runId") == run_id:
            match = _MEAN.search(answer.get("denominator", ""))
            if match:
                cohort_mean = float(match.group(1))
    return rating_events, cohort_mean


def _scores(spark: SparkSession, path: Path, run_id: str) -> DataFrame:
    frame = spark.read.parquet(str(path))
    return frame.select(
        F.concat(F.lit(run_id + ":"), F.col("movieId").cast("string")).alias("_id"),
        F.lit(run_id).alias("runId"),
        F.col("movieId").cast("int").alias("movieId"),
        F.col("title"),
        F.col("genres"),
        F.col("releaseDecade").cast("int").alias("releaseDecade"),
        F.col("ratingCount").cast("int").alias("ratingCount"),
        F.col("meanRating").cast("double").alias("meanRating"),
        F.col("adjustedRating").cast("double").alias("adjustedRating"),
    )


def _decades(spark: SparkSession, path: Path, run_id: str) -> DataFrame:
    frame = spark.read.parquet(str(path))
    return frame.select(
        F.concat_ws(
            ":",
            F.lit(run_id),
            F.col("genre"),
            F.col("releaseDecade").cast("string"),
        ).alias("_id"),
        F.lit(run_id).alias("runId"),
        F.col("genre"),
        F.col("releaseDecade").cast("int").alias("releaseDecade"),
        F.col("ratingCount").cast("int").alias("ratingCount"),
        F.col("movieCount").cast("int").alias("movieCount"),
        F.col("meanRating").cast("double").alias("meanRating"),
    )


def _months(spark: SparkSession, path: Path, run_id: str) -> DataFrame:
    frame = spark.read.parquet(str(path))
    return frame.select(
        F.concat_ws(":", F.lit(run_id), F.col("genre"), F.col("ratingMonth")).alias("_id"),
        F.lit(run_id).alias("runId"),
        F.col("genre"),
        F.col("ratingMonth"),
        F.col("genreRatingCount").cast("int").alias("genreRatingCount"),
        F.col("allRatingCount").cast("int").alias("allRatingCount"),
        F.col("ratingShare").cast("double").alias("ratingShare"),
        F.col("partialMonth").cast("boolean").alias("partialMonth"),
    )


def _divisive(spark: SparkSession, path: Path, run_id: str) -> DataFrame:
    frame = spark.read.parquet(str(path))
    return frame.select(
        F.concat(F.lit(run_id + ":"), F.col("movieId").cast("string")).alias("_id"),
        F.lit(run_id).alias("runId"),
        F.col("movieId").cast("int").alias("movieId"),
        F.col("title"),
        F.col("ratingCount").cast("int").alias("ratingCount"),
        F.col("p25").cast("double").alias("p25"),
        F.col("median").cast("double").alias("median"),
        F.col("p75").cast("double").alias("p75"),
        F.col("iqr").cast("double").alias("iqr"),
        F.col("rank").cast("int").alias("rank"),
    )


def _tags(spark: SparkSession, path: Path, run_id: str) -> DataFrame:
    frame = spark.read.parquet(str(path))
    return frame.select(
        F.concat_ws(":", F.lit(run_id), F.col("genre"), F.col("tag")).alias("_id"),
        F.lit(run_id).alias("runId"),
        F.col("genre"),
        F.col("rank").cast("int").alias("rank"),
        F.col("tag"),
        F.col("distinctTaggers").cast("int").alias("distinctTaggers"),
        F.col("applications").cast("int").alias("applications"),
    )


def _write_collection(frame: DataFrame, database: str, collection: str) -> None:
    (
        frame.write.format("mongodb")
        .mode("append")
        .option("connection.uri", MONGO_URI)
        .option("database", database)
        .option("collection", collection)
        .option("operationType", "replace")
        .option("idFieldList", "_id")
        .option("upsertDocument", "true")
        .save()
    )


def _verify(database, run_id: str, expected: dict[str, int]) -> dict[str, int]:
    counts = {}
    for name, spec in GOLD_COLLECTIONS.items():
        if name == "pipeline_state" or name not in expected:
            continue
        collection = database[name]
        found = collection.count_documents({"runId": run_id})
        if found != expected[name]:
            raise ValueError(f"{name} has {found} documents for {run_id}, expected {expected[name]}")
        sample = collection.find_one({"runId": run_id})
        missing = [field for field in spec["schema"]["required"] if field not in sample]
        if missing:
            raise ValueError(f"{name} sample is missing {missing}")
        indexes = collection.index_information()
        for _, index_name in spec["indexes"]:
            if index_name not in indexes:
                raise ValueError(f"{name} is missing index {index_name}")
        counts[name] = found
    return counts


def publish_additional(profile_name: str, run_id: str, frames: dict[str, DataFrame]) -> dict[str, int]:
    """Write extra gold collections for the run that is already active.

    The pointer stays on that run. A failure leaves the previous lists in place
    when this run had none, and does not hide the chart snapshot.
    """
    profile = PROFILES[profile_name]
    unknown = [name for name in frames if name not in GOLD_COLLECTIONS or name == "pipeline_state"]
    if unknown or not frames:
        raise ValueError(f"no gold collection to publish: {unknown or 'empty'}")
    with _publish_lock(profile_name):
        client = connect()
        database = client[profile["database"]]
        try:
            state = database.pipeline_state.find_one({"_id": PIPELINE_STATE_ID})
            if state is None or state.get("activeRunId") != run_id:
                active = None if state is None else state.get("activeRunId")
                raise ValueError(
                    f"recommendations use run {run_id}, but the active snapshot is {active}"
                )
            for name in frames:
                spec = GOLD_COLLECTIONS[name]
                ensure_collection(database, name, spec["schema"], spec["indexes"])
            expected = {name: frame.count() for name, frame in frames.items()}
            for name, frame in frames.items():
                if expected[name] < 1:
                    raise ValueError(f"{name} has no rows to publish")
                _write_collection(frame, profile["database"], name)
            counts = _verify(database, run_id, expected)
            state["counts"].update(counts)
            database.pipeline_state.replace_one({"_id": PIPELINE_STATE_ID}, state, upsert=True)
        finally:
            client.close()
    return counts


@contextmanager
def _publish_lock(profile_name: str):
    path = GOLD_ROOT / f".{profile_name}.publish.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("a+b")
    try:
        _lock_handle(handle)
        yield
    finally:
        _unlock_handle(handle)
        handle.close()


def _lock_handle(handle) -> None:
    if os.name == "nt":
        handle.seek(0)
        if handle.read(1) == b"":
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        while True:
            try:
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                return
            except OSError:
                time.sleep(0.2)
    else:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)


def _unlock_handle(handle) -> None:
    if os.name == "nt":
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
