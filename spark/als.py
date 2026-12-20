"""Explicit-feedback ALS for the rating cohort, then a ten-title serving list.

Training stops before 2020-01-01. The test set is everything at or after that
instant. The latest-per-pair rule runs inside each side, and a test pair that
already appears in training is counted and dropped. Serving refits the same
settings on all silver ratings after that comparison.
"""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path

from pyspark.ml.recommendation import ALS
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pyspark.storagelevel import StorageLevel

from config import (
    ALS_CANDIDATES,
    ALS_CUTOFF,
    ALS_CUTOFF_EPOCH,
    ALS_LIST_SIZE,
    ALS_MAX_ITER,
    ALS_RANK,
    ALS_REG_PARAM,
    ALS_SEED,
    EVIDENCE_DIR,
    GOLD_ROOT,
    MODELS_ROOT,
    PROFILES,
    hadoop_path,
    scratch_dir,
)
from mongo.gold import document_id
from spark.publish import publish_additional
from spark.recommend import assemble_list
from spark.session import build_session
from spark.silver import (
    _latest_rating,
    _movies_from_connector,
    _profiles_from_connector,
    _write_json,
    known_cohort_events,
    latest_silver,
)

_ITEM = StructType(
    [
        StructField("rank", IntegerType(), False),
        StructField("movieId", IntegerType(), False),
        StructField("title", StringType(), False),
        StructField("score", DoubleType(), True),
        StructField("method", StringType(), False),
    ]
)
_LIST_SCHEMA = StructType(
    [
        StructField("_id", StringType(), False),
        StructField("runId", StringType(), False),
        StructField("userId", IntegerType(), False),
        StructField("sampleRank", IntegerType(), False),
        StructField("method", StringType(), False),
        StructField("items", ArrayType(_ITEM, False), False),
    ]
)


def run_als(profile_name: str) -> dict:
    """Evaluate ALS against the training mean, then publish ten titles per serving user."""
    profile = PROFILES[profile_name]
    run_id, silver = latest_silver(profile_name)
    gold_dir = GOLD_ROOT / profile_name / run_id
    if not gold_dir.is_dir():
        raise ValueError(
            f"no gold tables for run {run_id}; run python -m project analytics --profile {profile_name}"
        )
    spark = build_session(f"movie-night-als-{profile_name}", fresh=True)
    checkpoint = scratch_dir("als-checkpoints")
    checkpoint.mkdir(parents=True, exist_ok=True)
    spark.sparkContext.setCheckpointDir(hadoop_path(checkpoint))
    try:
        print("reading the catalogue and the pre-dedup rating events", flush=True)
        movies = _movies_from_connector(spark, profile["database"]).persist(StorageLevel.MEMORY_AND_DISK)
        profiles = _profiles_from_connector(spark, profile["database"]).persist(StorageLevel.MEMORY_AND_DISK)
        movies.count()
        profiles.count()
        comparison = _evaluate(spark, profile, movies, profiles)
        print("refitting ALS on all silver ratings", flush=True)
        lists = _serve(spark, profile_name, profile, movies, profiles, silver, run_id)
        frame = spark.createDataFrame(lists, schema=_LIST_SCHEMA)
        frame.write.mode("overwrite").parquet(str(gold_dir / "gold_for_you"))
        print("publishing gold_for_you", flush=True)
        counts = publish_additional(profile_name, run_id, {"gold_for_you": frame})
    finally:
        spark.stop()
    summary = {
        "profile": profile_name,
        "runId": run_id,
        "cutoff": ALS_CUTOFF,
        "settings": {
            "seed": ALS_SEED,
            "rank": ALS_RANK,
            "regParam": ALS_REG_PARAM,
            "maxIter": ALS_MAX_ITER,
            "implicitPrefs": False,
            "ratingScale": "raw half-star ratings, no rescaling",
        },
        **comparison,
        "serving": {
            "cohortSize": int(profile["serving_cohort_size"]),
            "minRatings": int(profile["min_serving_ratings"]),
            "users": [
                {"userId": row["userId"], "sampleRank": row["sampleRank"], "method": row["method"]}
                for row in lists
            ],
            "candidatesRequested": ALS_CANDIDATES,
            "listSize": ALS_LIST_SIZE,
            "published": counts["gold_for_you"],
            "refitOn": "all silver ratings after the held-out evaluation",
            "modelPath": str(MODELS_ROOT / profile_name / run_id / "als"),
        },
    }
    path = EVIDENCE_DIR / f"{profile_name}-als.json"
    _write_json(path, summary)
    summary["evidencePath"] = str(path)
    return summary


def _evaluate(spark: SparkSession, profile: dict, movies: DataFrame, profiles: DataFrame) -> dict:
    events = known_cohort_events(
        spark, profile["data_dir"] / "ratings.csv", profiles, movies
    ).persist(StorageLevel.MEMORY_AND_DISK)
    print(f"scanned {events.count():,} known cohort rating events", flush=True)
    cutoff = F.lit(ALS_CUTOFF_EPOCH)
    train = _latest_rating(events.filter(F.col("timestamp") < cutoff)).persist(StorageLevel.MEMORY_AND_DISK)
    test_window = _latest_rating(events.filter(F.col("timestamp") >= cutoff)).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    train_rows = train.count()
    test_before = test_window.count()
    _require_rows(train_rows, "training")
    _require_rows(test_before, "test")
    seen = train.select("userId", "movieId")
    excluded = test_window.join(seen, ["userId", "movieId"], "inner").count()
    test = test_window.join(seen, ["userId", "movieId"], "left_anti").persist(StorageLevel.MEMORY_AND_DISK)
    test_rows = test.count()
    _require_rows(test_rows, "held-out test")
    train_parts = _partition_stats(train)
    test_parts = _partition_stats(test)
    if train_parts["nonempty"] < 1 or test_parts["nonempty"] < 1:
        raise ValueError("the train or test split has no nonempty partition")

    train_users = train.select("userId").distinct().persist(StorageLevel.MEMORY_AND_DISK)
    train_items = train.select("movieId").distinct().persist(StorageLevel.MEMORY_AND_DISK)
    test_users = test.select("userId").distinct()
    test_items = test.select("movieId").distinct()
    train_user_count = train_users.count()
    train_item_count = train_items.count()
    test_user_count = test_users.count()
    test_item_count = test_items.count()
    user_overlap = test_users.join(train_users, "userId", "inner").count()
    item_overlap = test_items.join(train_items, "movieId", "inner").count()
    training_mean = float(train.agg(F.avg("rating")).first()[0])

    print("fitting the held-out ALS model", flush=True)
    model = _als().fit(train.select("userId", "movieId", "rating"))
    known_users = model.userFactors.select(F.col("id").cast("int").alias("userId"))
    known_items = model.itemFactors.select(F.col("id").cast("int").alias("movieId"))
    warm = test.join(known_users, "userId", "inner").join(known_items, "movieId", "inner")
    warm_rows = warm.count()
    _require_rows(warm_rows, "warm test")
    unknown_user_rows = test.join(known_users, "userId", "left_anti").count()
    unknown_item_rows = test.join(known_items, "movieId", "left_anti").count()
    predicted = (
        model.transform(warm.select("userId", "movieId", "rating"))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    warm_stats = predicted.agg(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("prediction").isNull(), 1).otherwise(0)).alias("nulls"),
        F.sqrt(F.avg((F.col("rating") - F.col("prediction")) ** 2)).alias("als"),
        F.sqrt(F.avg((F.col("rating") - F.lit(training_mean)) ** 2)).alias("baseline"),
    ).first()
    if int(warm_stats["rows"]) != warm_rows or int(warm_stats["nulls"]) != 0:
        raise ValueError("ALS did not score every warm test row")
    warm_als = float(warm_stats["als"])
    warm_baseline = float(warm_stats["baseline"])
    filled = test.join(
        predicted.select("userId", "movieId", "prediction"),
        ["userId", "movieId"],
        "left",
    ).withColumn("filled", F.coalesce(F.col("prediction"), F.lit(training_mean)))
    full_stats = filled.agg(
        F.count("*").alias("rows"),
        F.sqrt(F.avg((F.col("rating") - F.col("filled")) ** 2)).alias("als"),
        F.sqrt(F.avg((F.col("rating") - F.lit(training_mean)) ** 2)).alias("baseline"),
    ).first()
    if int(full_stats["rows"]) != test_rows:
        raise ValueError("full-test predictions do not cover the held-out rows")
    full_als = float(full_stats["als"])
    full_baseline = float(full_stats["baseline"])
    predicted.unpersist()
    events.unpersist()
    train.unpersist()
    test_window.unpersist()
    test.unpersist()
    train_users.unpersist()
    train_items.unpersist()
    return {
        "split": {
            "trainRows": train_rows,
            "testRowsBeforeExclusion": test_before,
            "excludedPairsSeenInTraining": excluded,
            "testRows": test_rows,
            "trainUsers": train_user_count,
            "trainItems": train_item_count,
            "testUsers": test_user_count,
            "testItems": test_item_count,
            "trainPartitions": train_parts,
            "testPartitions": test_parts,
        },
        "coverage": {
            "warmRows": warm_rows,
            "unknownUserRows": unknown_user_rows,
            "unknownItemRows": unknown_item_rows,
            "predictionCoverage": warm_rows / test_rows,
            "testUserOverlap": user_overlap / test_user_count,
            "testItemOverlap": item_overlap / test_item_count,
        },
        "rmse": {
            "warmAls": warm_als,
            "warmBaseline": warm_baseline,
            "warmRows": warm_rows,
            "fullAlsWithMeanFill": full_als,
            "fullBaseline": full_baseline,
            "fullRows": test_rows,
            "trainingMean": training_mean,
        },
        "answer": _answer(warm_als, warm_baseline, warm_rows, full_als, full_baseline, test_rows),
    }


def _serve(
    spark,
    profile_name: str,
    profile: dict,
    movies: DataFrame,
    profiles: DataFrame,
    silver,
    run_id: str,
) -> list[dict]:
    ratings = (
        spark.read.parquet(str(silver / "ratings"))
        .select("userId", "movieId", "rating")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    rating_count = ratings.count()
    if rating_count < 1:
        raise ValueError("silver ratings are empty")
    counts = ratings.groupBy("userId").agg(F.count("*").alias("ratingCount"))
    serving = (
        profiles.join(counts, "userId", "inner")
        .filter(F.col("ratingCount") >= int(profile["min_serving_ratings"]))
        .orderBy("sampleRank", "userId")
        .limit(int(profile["serving_cohort_size"]))
    )
    people = serving.select("userId", "sampleRank", "ratingCount").collect()
    expected = int(profile["serving_cohort_size"])
    if len(people) < expected:
        raise ValueError(
            f"only {len(people)} users have {profile['min_serving_ratings']} ratings; "
            f"the serving cohort asks for {expected}"
        )
    user_ids = [int(row["userId"]) for row in people]
    ranks = {int(row["userId"]): int(row["sampleRank"]) for row in people}
    model = _als().fit(ratings)
    destination = MODELS_ROOT / profile_name / run_id / "als"
    destination.parent.mkdir(parents=True, exist_ok=True)
    model.write().overwrite().save(str(destination))

    users = spark.createDataFrame(
        [(user_id,) for user_id in user_ids],
        StructType([StructField("userId", IntegerType(), False)]),
    )
    recommended = model.recommendForUserSubset(users, ALS_CANDIDATES)
    exploded = recommended.select(
        "userId",
        F.explode("recommendations").alias("rec"),
    ).select(
        F.col("userId").cast("int").alias("userId"),
        F.col("rec.movieId").cast("int").alias("movieId"),
        F.col("rec.rating").cast("double").alias("score"),
    )
    titled = exploded.join(movies.select("movieId", "title"), "movieId", "inner")
    candidates = defaultdict(list)
    for row in titled.collect():
        candidates[int(row["userId"])].append(
            {"movieId": int(row["movieId"]), "title": row["title"], "score": float(row["score"])}
        )
    rated = defaultdict(set)
    rated_rows = ratings.join(users, "userId", "inner").select("userId", "movieId").collect()
    for row in rated_rows:
        rated[int(row["userId"])].add(int(row["movieId"]))
    # Unrated catalogue titles stay eligible and sort after every title that has ratings.
    counts = ratings.groupBy("movieId").agg(F.count("*").alias("ratingCount"))
    popular_rows = (
        movies.select("movieId", "title")
        .join(counts, "movieId", "left")
        .fillna({"ratingCount": 0})
        .orderBy(F.col("ratingCount").desc(), F.col("movieId").asc())
        .collect()
    )
    popular = [{"movieId": int(row["movieId"]), "title": row["title"]} for row in popular_rows]
    documents = []
    for user_id in user_ids:
        label, items = assemble_list(
            candidates[user_id],
            rated[user_id],
            popular,
            ALS_LIST_SIZE,
        )
        documents.append(
            {
                "_id": document_id(run_id, user_id),
                "runId": run_id,
                "userId": user_id,
                "sampleRank": ranks[user_id],
                "method": label,
                "items": items,
            }
        )
    _check_lists(documents, rated, {int(row["movieId"]) for row in movies.select("movieId").collect()})
    ratings.unpersist()
    return documents


def _check_lists(documents: list[dict], rated: dict[int, set[int]], catalogue: set[int]) -> None:
    if not documents:
        raise ValueError("the serving cohort produced no lists")
    for document in documents:
        items = document["items"]
        if len(items) != ALS_LIST_SIZE:
            raise ValueError(f"user {document['userId']} has {len(items)} titles")
        ranks = [item["rank"] for item in items]
        movie_ids = [item["movieId"] for item in items]
        if ranks != list(range(1, ALS_LIST_SIZE + 1)):
            raise ValueError(f"user {document['userId']} ranks are {ranks}")
        if len(set(movie_ids)) != ALS_LIST_SIZE:
            raise ValueError(f"user {document['userId']} list repeats a movie")
        unknown = [movie_id for movie_id in movie_ids if movie_id not in catalogue]
        if unknown:
            raise ValueError(f"user {document['userId']} recommends unknown movies {unknown}")
        overlap = set(movie_ids) & rated[document["userId"]]
        if overlap:
            raise ValueError(f"user {document['userId']} was recommended rated movies {sorted(overlap)}")
        for item in items:
            if item["method"] not in {"als", "popular_fallback"}:
                raise ValueError(f"user {document['userId']} has method {item['method']}")


def _als() -> ALS:
    return ALS(
        userCol="userId",
        itemCol="movieId",
        ratingCol="rating",
        rank=ALS_RANK,
        maxIter=ALS_MAX_ITER,
        regParam=ALS_REG_PARAM,
        seed=ALS_SEED,
        implicitPrefs=False,
        coldStartStrategy="drop",
        nonnegative=False,
    )


def _require_rows(count: int, label: str) -> None:
    if count < 1:
        raise ValueError(f"the {label} split is empty")


def _partition_stats(frame: DataFrame) -> dict:
    sizes = frame.rdd.mapPartitions(lambda rows: [sum(1 for _ in rows)]).collect()
    return {"partitions": len(sizes), "nonempty": sum(1 for size in sizes if size)}


def _spark_rmse(frame: DataFrame, actual: str, predicted: str) -> float:
    value = frame.select(F.sqrt(F.avg((F.col(actual) - F.col(predicted)) ** 2))).first()[0]
    if value is None:
        raise ValueError("RMSE had no rows")
    return float(value)


def _answer(
    warm_als: float,
    warm_baseline: float,
    warm_rows: int,
    full_als: float,
    full_baseline: float,
    test_rows: int,
) -> str:
    if warm_als < warm_baseline:
        direction = "lower"
    elif warm_als > warm_baseline:
        direction = "higher"
    else:
        direction = "unchanged"
    warm_label = "row" if warm_rows == 1 else "rows"
    test_label = "row" if test_rows == 1 else "rows"
    return (
        f"On the same {warm_rows:,} warm test {warm_label}, ALS RMSE is {warm_als:.4f} and the "
        f"training-mean baseline is {warm_baseline:.4f}, so ALS is {direction} on that shared set. "
        f"On all {test_rows:,} held-out {test_label}, with the training mean filling cold predictions, "
        f"ALS RMSE is {full_als:.4f} and the baseline is {full_baseline:.4f}."
    )

