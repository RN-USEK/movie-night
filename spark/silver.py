"""Build one silver run from the MongoDB catalogue and the MovieLens facts.

Movies and the user cohort come through the Spark connector. Ratings and
tags stay in CSV. Each run writes its own directory, and the LATEST pointer
moves only after the counts reconcile.
"""

from __future__ import annotations

import json
import platform
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pyspark.storagelevel import StorageLevel

from config import (
    COHORT_SALT,
    EVIDENCE_DIR,
    MANIFEST_DIR,
    MONGO_URI,
    PROFILES,
    SILVER_ROOT,
    SPARK_CONNECTOR,
    SPARK_MASTER,
)
from mongo.loader import file_md5, verify_course_checksums
from mongo.parse import normalize_tag
from spark.rules import check_rating_reconciliation, check_tag_reconciliation
from spark.session import build_session

MOVIE_SCHEMA = StructType(
    [
        StructField("_id", IntegerType(), False),
        StructField("title", StringType(), False),
        StructField("titleSort", StringType(), True),
        StructField("releaseYear", IntegerType(), True),
        StructField("releaseDecade", IntegerType(), True),
        StructField("genres", ArrayType(StringType(), False), True),
    ]
)
PROFILE_SCHEMA = StructType(
    [
        StructField("_id", IntegerType(), False),
        StructField("sampleRank", IntegerType(), False),
    ]
)
RATING_CSV_SCHEMA = StructType(
    [
        StructField("userId", StringType(), True),
        StructField("movieId", StringType(), True),
        StructField("rating", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)
TAG_CSV_SCHEMA = StructType(
    [
        StructField("userId", StringType(), True),
        StructField("movieId", StringType(), True),
        StructField("tag", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

_NORMALIZE_TAG = F.udf(normalize_tag, StringType())


def latest_silver(profile_name: str) -> tuple[str, Path]:
    """Return the run id and directory of the last successful silver build."""
    pointer = SILVER_ROOT / profile_name / "LATEST"
    if not pointer.is_file():
        raise ValueError(
            f"no silver run for {profile_name}; run python -m project silver --profile {profile_name}"
        )
    run_id = pointer.read_text(encoding="utf-8").strip()
    path = SILVER_ROOT / profile_name / run_id
    if not path.is_dir():
        raise ValueError(f"silver pointer {run_id} does not match a directory")
    return run_id, path


def run_silver(profile_name: str) -> dict:
    """Read, clean, and write silver movies, ratings, and tags for one profile."""
    profile = PROFILES[profile_name]
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = SILVER_ROOT / profile_name / run_id
    spark = build_session(f"movie-night-silver-{profile_name}")
    try:
        print("checking input files and reading the catalogue", flush=True)
        checksums = _checksums(profile)
        movies = _movies_from_connector(spark, profile["database"])
        profiles = _profiles_from_connector(spark, profile["database"])
        movie_count = movies.count()
        profile_count = profiles.count()
        if movie_count != profile["expected_movies"]:
            raise ValueError(
                f"connector returned {movie_count} movies, expected {profile['expected_movies']}"
            )
        if profile_count != profile["cohort_size"]:
            raise ValueError(
                f"connector returned {profile_count} profiles, expected {profile['cohort_size']}"
            )

        print("cleaning ratings", flush=True)
        rating_counts, ratings = _clean_ratings(
            spark, profile["data_dir"] / "ratings.csv", profiles, movies
        )
        print("cleaning tags", flush=True)
        tag_counts, tags = _clean_tags(spark, profile["data_dir"] / "tags.csv", movies)
        check_rating_reconciliation(rating_counts)
        check_tag_reconciliation(tag_counts)
        if rating_counts["finalRows"] < profile["min_clean_ratings"]:
            raise ValueError(
                f"clean ratings {rating_counts['finalRows']} are below "
                f"{profile['min_clean_ratings']}"
            )

        metadata = _metadata_gaps(movies, ratings)
        _assert_rating_quality(ratings, movies)
        print(f"writing {output}", flush=True)
        movies.write.mode("overwrite").parquet(str(output / "movies"))
        (
            ratings.write.mode("overwrite")
            .partitionBy("ratingYear")
            .parquet(str(output / "ratings"))
        )
        (
            tags.write.mode("overwrite")
            .partitionBy("tagYear")
            .parquet(str(output / "tags"))
        )
        written_ratings = spark.read.parquet(str(output / "ratings")).count()
        if written_ratings != rating_counts["finalRows"]:
            raise ValueError(
                f"wrote {written_ratings} ratings, counted {rating_counts['finalRows']}"
            )
    finally:
        spark.stop()

    manifest = _manifest(
        profile_name,
        run_id,
        output,
        checksums,
        movie_count,
        profile_count,
        rating_counts,
        tag_counts,
        metadata,
    )
    # The featured title is read back from the parquet with a short session
    # so the manifest records a value that came through the connector.
    manifest["featuredMovie"] = _featured_title(output / "movies")
    _write_json(MANIFEST_DIR / f"{profile_name}-silver.json", manifest)
    evidence = {
        "profile": profile_name,
        "runId": run_id,
        "silverPath": str(output),
        "ratings": rating_counts,
        "tags": tag_counts,
        "metadataGaps": metadata,
        "movies": movie_count,
        "profiles": profile_count,
    }
    _write_json(EVIDENCE_DIR / f"{profile_name}-silver.json", evidence)
    pointer = SILVER_ROOT / profile_name / "LATEST"
    pointer.parent.mkdir(parents=True, exist_ok=True)
    pointer.write_text(run_id + "\n", encoding="utf-8")
    return evidence


def _checksums(profile: dict) -> dict[str, str]:
    data_dir = profile["data_dir"]
    if profile["verify_checksums"]:
        return verify_course_checksums(data_dir)
    return {
        name: file_md5(data_dir / name)
        for name in ("movies.csv", "ratings.csv", "tags.csv")
    }


def _read_mongo(spark: SparkSession, database: str, collection: str, schema: StructType) -> DataFrame:
    return (
        spark.read.format("mongodb")
        .schema(schema)
        .option("connection.uri", MONGO_URI)
        .option("database", database)
        .option("collection", collection)
        .load()
    )


def _movies_from_connector(spark: SparkSession, database: str) -> DataFrame:
    raw = _read_mongo(spark, database, "movies", MOVIE_SCHEMA)
    return raw.select(
        F.col("_id").cast("int").alias("movieId"),
        F.col("title"),
        F.col("titleSort"),
        F.col("releaseYear").cast("int").alias("releaseYear"),
        F.col("releaseDecade").cast("int").alias("releaseDecade"),
        F.coalesce(F.col("genres"), F.array().cast("array<string>")).alias("genres"),
    )


def _profiles_from_connector(spark: SparkSession, database: str) -> DataFrame:
    raw = _read_mongo(spark, database, "user_profiles", PROFILE_SCHEMA)
    return raw.select(
        F.col("_id").cast("int").alias("userId"),
        F.col("sampleRank").cast("int").alias("sampleRank"),
    )


def _csv(spark: SparkSession, path: Path, schema: StructType) -> DataFrame:
    if not path.is_file():
        raise ValueError(f"missing fact file {path}")
    return (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .csv(str(path))
    )


def _integer_column(text: str, name: str):
    trimmed = F.trim(F.col(text))
    return F.when(trimmed.rlike(r"^[0-9]+$"), trimmed.cast("int")).alias(name)


def _timestamp_column(text: str):
    trimmed = F.trim(F.col(text))
    return F.when(trimmed.rlike(r"^-?[0-9]+$"), trimmed.cast("long")).alias("timestamp")


def _reason_counts(frame: DataFrame, reasons: tuple[str, ...]) -> dict[str, int]:
    rows = frame.groupBy("reason").count().collect()
    found = {row["reason"]: int(row["count"]) for row in rows}
    valid = found.pop(None, 0)
    unknown = sorted(key for key in found if key not in reasons)
    if unknown:
        raise ValueError(f"unexpected rejection reasons: {unknown}")
    counts = {reason: found.get(reason, 0) for reason in reasons}
    counts["validRows"] = valid
    counts["rejectedRows"] = sum(counts[reason] for reason in reasons)
    counts["inputRows"] = counts["validRows"] + counts["rejectedRows"]
    return counts


def classified_ratings(spark: SparkSession, path: Path) -> DataFrame:
    """Parse rating rows and label the first rejection reason, if any."""
    raw = _csv(spark, path, RATING_CSV_SCHEMA)
    rating_text = F.trim(F.col("rating"))
    typed = raw.select(
        _integer_column("userId", "userId"),
        _integer_column("movieId", "movieId"),
        F.when(rating_text.rlike(r"^[0-9]+(\.[0-9]+)?$"), rating_text.cast("double")).alias("rating"),
        _timestamp_column("timestamp"),
        F.col("_corrupt_record"),
    )
    half_star = (
        (F.col("rating") >= 0.5)
        & (F.col("rating") <= 5.0)
        & (F.abs(F.col("rating") * 2 - F.round(F.col("rating") * 2)) < F.lit(1e-6))
    )
    return typed.withColumn(
        "reason",
        F.when(F.col("_corrupt_record").isNotNull(), "parse_failure")
        .when(
            F.col("userId").isNull()
            | F.col("movieId").isNull()
            | F.col("rating").isNull()
            | F.col("timestamp").isNull(),
            "parse_failure",
        )
        .when((F.col("userId") < 1) | (F.col("movieId") < 1), "missing_id")
        .when(~half_star, "invalid_rating")
        .when(F.col("timestamp") < 0, "invalid_timestamp"),
    ).select("userId", "movieId", "rating", "timestamp", "reason")


def known_cohort_events(
    spark: SparkSession,
    path: Path,
    profiles: DataFrame,
    movies: DataFrame,
) -> DataFrame:
    """Valid cohort ratings of known movies, before the latest-per-pair step.

    ALS splits this frame by time and only then keeps one row per pair inside
    each side, so a later rating cannot erase the earlier observation.
    """
    valid = classified_ratings(spark, path).filter(F.col("reason").isNull()).drop("reason")
    return (
        valid.join(F.broadcast(profiles.select("userId")), "userId", "inner")
        .join(F.broadcast(movies.select("movieId")), "movieId", "inner")
        .select("userId", "movieId", "rating", "timestamp")
    )


def _clean_ratings(
    spark: SparkSession,
    path: Path,
    profiles: DataFrame,
    movies: DataFrame,
) -> tuple[dict, DataFrame]:
    classified = classified_ratings(spark, path)
    classified.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        counts = _reason_counts(
            classified,
            ("parse_failure", "missing_id", "invalid_rating", "invalid_timestamp"),
        )
        counts["parseFailures"] = counts.pop("parse_failure")
        counts["missingIds"] = counts.pop("missing_id")
        counts["invalidRatings"] = counts.pop("invalid_rating")
        counts["invalidTimestamps"] = counts.pop("invalid_timestamp")
        valid = classified.filter(F.col("reason").isNull()).drop("reason")
        counts["conflictingPairs"] = _conflicting_pairs(valid)
        kept = _latest_rating(valid)
        counts["dedupedRows"] = kept.count()
        counts["duplicateRowsRemoved"] = counts["validRows"] - counts["dedupedRows"]
        cohort = profiles.select("userId")
        in_cohort = kept.join(cohort, "userId", "inner")
        counts["inCohortRows"] = in_cohort.count()
        counts["cohortExcluded"] = counts["dedupedRows"] - counts["inCohortRows"]
        known = in_cohort.join(movies.select("movieId"), "movieId", "inner")
        counts["finalRows"] = known.count()
        counts["missingForeignKeyRows"] = counts["inCohortRows"] - counts["finalRows"]
        ratings = (
            known.select(
                "userId",
                "movieId",
                "rating",
                F.timestamp_seconds("timestamp").alias("ratedAt"),
            )
            .withColumn("ratingMonth", F.to_date(F.date_trunc("month", "ratedAt")))
            .withColumn("ratingYear", F.year("ratedAt"))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        if ratings.count() != counts["finalRows"]:
            raise ValueError("rating materialization did not match the cleaned count")
        return counts, ratings
    finally:
        classified.unpersist()


def _conflicting_pairs(valid: DataFrame) -> int:
    """User-movie pairs that have two ratings at the same timestamp."""
    clashes = (
        valid.groupBy("userId", "movieId", "timestamp")
        .agg(
            F.countDistinct("rating").alias("distinctRatings"),
            F.count("*").alias("rowCount"),
        )
        .filter((F.col("rowCount") > 1) & (F.col("distinctRatings") > 1))
        .select("userId", "movieId")
        .distinct()
    )
    return clashes.count()


def _latest_rating(valid: DataFrame) -> DataFrame:
    """Keep the newest rating. Equal timestamps keep the larger rating."""
    ordered = valid.withColumn(
        "_rank",
        F.row_number().over(
            Window.partitionBy("userId", "movieId").orderBy(
                F.col("timestamp").desc(), F.col("rating").desc()
            )
        ),
    )
    return ordered.filter(F.col("_rank") == 1).drop("_rank")


def _clean_tags(
    spark: SparkSession, path: Path, movies: DataFrame
) -> tuple[dict, DataFrame]:
    raw = _csv(spark, path, TAG_CSV_SCHEMA)
    typed = raw.select(
        _integer_column("userId", "userId"),
        _integer_column("movieId", "movieId"),
        _NORMALIZE_TAG(F.col("tag")).alias("tag"),
        _timestamp_column("timestamp"),
        F.col("_corrupt_record"),
    )
    classified = typed.withColumn(
        "reason",
        F.when(F.col("_corrupt_record").isNotNull(), "parse_failure")
        .when(
            F.col("userId").isNull() | F.col("movieId").isNull() | F.col("timestamp").isNull(),
            "parse_failure",
        )
        .when((F.col("userId") < 1) | (F.col("movieId") < 1), "missing_id")
        .when(F.col("timestamp") < 0, "invalid_timestamp")
        .when(F.col("tag").isNull(), "blank_tag"),
    ).select("userId", "movieId", "tag", "timestamp", "reason")
    classified.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        counts = _reason_counts(
            classified,
            ("parse_failure", "missing_id", "invalid_timestamp", "blank_tag"),
        )
        counts["parseFailures"] = counts.pop("parse_failure")
        counts["missingIds"] = counts.pop("missing_id")
        counts["invalidTimestamps"] = counts.pop("invalid_timestamp")
        counts["blankTags"] = counts.pop("blank_tag")
        valid = classified.filter(F.col("reason").isNull()).drop("reason")
        deduped = valid.dropDuplicates(["userId", "movieId", "tag", "timestamp"])
        counts["dedupedRows"] = deduped.count()
        counts["duplicateRowsRemoved"] = counts["validRows"] - counts["dedupedRows"]
        known = deduped.join(movies.select("movieId"), "movieId", "inner")
        counts["finalRows"] = known.count()
        counts["missingForeignKeyRows"] = counts["dedupedRows"] - counts["finalRows"]
        tags = (
            known.select(
                "userId",
                "movieId",
                "tag",
                F.timestamp_seconds("timestamp").alias("taggedAt"),
            )
            .withColumn("tagYear", F.year("taggedAt"))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        if tags.count() != counts["finalRows"]:
            raise ValueError("tag materialization did not match the cleaned count")
        return counts, tags
    finally:
        classified.unpersist()


def _metadata_gaps(movies: DataFrame, ratings: DataFrame) -> dict:
    missing_year = movies.filter(F.col("releaseYear").isNull())
    missing_genres = movies.filter(F.size("genres") == 0)
    return {
        "moviesMissingReleaseYear": missing_year.count(),
        "moviesMissingGenres": missing_genres.count(),
        "ratingsWithUnknownReleaseYear": ratings.join(
            missing_year.select("movieId"), "movieId", "inner"
        ).count(),
        "ratingsWithNoGenres": ratings.join(
            missing_genres.select("movieId"), "movieId", "inner"
        ).count(),
    }


def _assert_rating_quality(ratings: DataFrame, movies: DataFrame) -> None:
    duplicate_keys = (
        ratings.groupBy("userId", "movieId").count().filter(F.col("count") > 1).count()
    )
    if duplicate_keys:
        raise ValueError(f"silver ratings still have {duplicate_keys} duplicate keys")
    unknown = ratings.join(movies.select("movieId"), "movieId", "left_anti").count()
    if unknown:
        raise ValueError(f"silver ratings include {unknown} unknown movie ids")
    bad_values = ratings.filter(
        (F.col("rating") < 0.5)
        | (F.col("rating") > 5.0)
        | (F.abs(F.col("rating") * 2 - F.round(F.col("rating") * 2)) >= F.lit(1e-6))
    ).count()
    if bad_values:
        raise ValueError(f"silver ratings include {bad_values} values outside the half-star scale")


def _featured_title(movies_path: Path) -> dict:
    spark = build_session("movie-night-silver-check")
    try:
        row = (
            spark.read.parquet(str(movies_path))
            .filter(F.col("movieId") == 1)
            .select("movieId", "title", "releaseYear")
            .first()
        )
    finally:
        spark.stop()
    if row is None:
        raise ValueError("movie 1 was not present in the silver movie dimension")
    return {"movieId": int(row["movieId"]), "title": row["title"], "releaseYear": row["releaseYear"]}


def _manifest(
    profile_name: str,
    run_id: str,
    output: Path,
    checksums: dict,
    movie_count: int,
    profile_count: int,
    rating_counts: dict,
    tag_counts: dict,
    metadata: dict,
) -> dict:
    return {
        "profile": profile_name,
        "runId": run_id,
        "createdAt": datetime.now(timezone.utc).isoformat(),
        "cohortSalt": COHORT_SALT,
        "cohortSize": profile_count,
        "moviesFromConnector": movie_count,
        "checksums": checksums,
        "python": platform.python_version(),
        "spark": version("pyspark"),
        "pymongo": version("pymongo"),
        "connector": SPARK_CONNECTOR,
        "sparkMaster": SPARK_MASTER,
        "timeZone": "UTC",
        "ratings": rating_counts,
        "tags": tag_counts,
        "metadataGaps": metadata,
        "paths": {
            "movies": str(output / "movies"),
            "ratings": str(output / "ratings"),
            "tags": str(output / "tags"),
        },
    }


def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
