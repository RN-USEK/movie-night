"""Answer A1–A6 from one silver run and save the result tables.

The tables match the gold grains Phase 4 will publish. This phase keeps
them in Parquet and writes a short measured answer for each question.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

from config import EVIDENCE_DIR, GOLD_ROOT, PROFILES, SHRINKAGE_PRIOR
from spark.session import build_session
from spark.silver import _profiles_from_connector, _write_json, latest_silver


def run_analytics(profile_name: str) -> dict:
    """Build the six answers for the latest silver run of this profile."""
    profile = PROFILES[profile_name]
    run_id, silver = latest_silver(profile_name)
    spark = build_session(f"movie-night-analytics-{profile_name}")
    output = GOLD_ROOT / profile_name / run_id
    try:
        movies = spark.read.parquet(str(silver / "movies"))
        ratings = spark.read.parquet(str(silver / "ratings"))
        tags = spark.read.parquet(str(silver / "tags"))
        ratings.persist(StorageLevel.MEMORY_AND_DISK)
        print("counting clean ratings", flush=True)
        rating_events = ratings.count()
        cohort_mean = float(ratings.agg(F.avg("rating")).first()[0])
        print("scoring movies", flush=True)
        scores = _keep(_movie_scores(ratings, movies, cohort_mean))
        print("grouping genres by decade", flush=True)
        decade, missing_decades = _genre_decade(spark, ratings, movies)
        decade = _keep(decade)
        print("building monthly genre shares", flush=True)
        monthly = _keep(genre_monthly(ratings, movies, broadcast=False))
        print("ranking hidden gems and divisive titles", flush=True)
        gems = _keep(_hidden_gems(spark, scores, profile))
        divisive = _keep(_divisive(spark, ratings, scores, profile))
        ratings.unpersist()
        print("ranking collection tags", flush=True)
        labels = _keep(_collection_tags(tags, movies, profile))
        outside_cohort = _taggers_outside_cohort(spark, tags, profile["database"])

        _write_table(scores.orderBy("movieId"), output / "gold_movie_scores")
        _write_table(decade.orderBy("genre", "releaseDecade"), output / "gold_genre_decade")
        _write_table(monthly.orderBy("genre", "ratingMonth"), output / "gold_genre_monthly")
        _write_table(gems.orderBy("genre", "rank"), output / "evidence_hidden_gems")
        _write_table(divisive.orderBy("rank"), output / "evidence_divisive")
        _write_table(labels.orderBy("genre", "rank"), output / "evidence_collection_tags")

        answers = {
            "A1": _answer_a1(scores, rating_events, cohort_mean),
            "A2": _answer_a2(decade, missing_decades, rating_events),
            "A3": _answer_a3(monthly, rating_events),
            "A4": _answer_a4(gems, profile, rating_events),
            "A5": _answer_a5(divisive, profile, rating_events),
            "A6": _answer_a6(labels, profile, outside_cohort, rating_events),
        }
        for question, payload in answers.items():
            body = {"profile": profile_name, "runId": run_id, **payload}
            _write_json(EVIDENCE_DIR / f"{profile_name}-{question}.json", body)
        summary = {
            "profile": profile_name,
            "runId": run_id,
            "silverPath": str(silver),
            "goldPath": str(output),
            "ratingEvents": rating_events,
            "cohortMean": cohort_mean,
            "rows": {key: value["rows"] for key, value in answers.items()},
            "answers": {key: value["answer"] for key, value in answers.items()},
        }
        pointer = GOLD_ROOT / profile_name / "LATEST"
        pointer.parent.mkdir(parents=True, exist_ok=True)
        pointer.write_text(run_id + "\n", encoding="utf-8")
    finally:
        spark.stop()
    return summary


def genre_monthly(ratings: DataFrame, movies: DataFrame, broadcast: bool) -> DataFrame:
    """A3. Monthly genre share, with zeros for genres that were quiet that month.

    The first and last observed rating months are flagged as partial boundary
    months. Interior months are not. Shares use the unexpanded monthly total,
    so multi-genre movies can push the shares for one month above one.
    """
    movie_dim = movies.select("movieId", "genres")
    if broadcast:
        movie_dim = F.broadcast(movie_dim)
    totals = ratings.groupBy("ratingMonth").agg(F.count("*").alias("allRatingCount"))
    by_genre = (
        ratings.select("movieId", "ratingMonth")
        .join(movie_dim, "movieId", "inner")
        .withColumn("genre", F.explode("genres"))
        .groupBy("genre", "ratingMonth")
        .agg(F.count("*").alias("genreRatingCount"))
    )
    bounds = ratings.agg(
        F.min("ratingMonth").alias("firstMonth"),
        F.max("ratingMonth").alias("lastMonth"),
    ).first()
    grid = by_genre.select("genre").distinct().crossJoin(
        totals.select("ratingMonth", "allRatingCount")
    )
    filled = (
        grid.join(by_genre, ["genre", "ratingMonth"], "left")
        .fillna({"genreRatingCount": 0})
        .withColumn(
            "ratingShare",
            F.when(F.col("allRatingCount") > 0, F.col("genreRatingCount") / F.col("allRatingCount"))
            .otherwise(F.lit(0.0)),
        )
        .withColumn(
            "partialMonth",
            F.col("ratingMonth").isin(bounds["firstMonth"], bounds["lastMonth"]),
        )
        .withColumn("ratingMonth", F.date_format("ratingMonth", "yyyy-MM"))
        .select(
            "genre",
            "ratingMonth",
            "genreRatingCount",
            "allRatingCount",
            "ratingShare",
            "partialMonth",
        )
    )
    return filled


def _movie_scores(ratings: DataFrame, movies: DataFrame, cohort_mean: float) -> DataFrame:
    """A1. Volume, mean, and adjusted rating for every rated movie."""
    prior = SHRINKAGE_PRIOR
    return (
        ratings.groupBy("movieId")
        .agg(
            F.count("*").alias("ratingCount"),
            F.sum("rating").alias("ratingSum"),
            F.avg("rating").alias("meanRating"),
        )
        .withColumn(
            "adjustedRating",
            (F.col("ratingSum") + F.lit(prior * cohort_mean))
            / (F.col("ratingCount") + F.lit(prior)),
        )
        .join(movies.select("movieId", "title", "genres", "releaseDecade"), "movieId", "inner")
        .select(
            "movieId",
            "title",
            "genres",
            "releaseDecade",
            "ratingCount",
            "meanRating",
            "adjustedRating",
        )
    )


def _genre_decade(spark: SparkSession, ratings: DataFrame, movies: DataFrame) -> tuple[DataFrame, int]:
    """A2. Engagement by genre and the movie's release decade."""
    ratings.createOrReplaceTempView("ratings")
    movies.createOrReplaceTempView("movies")
    table = spark.sql(
        """
        SELECT genre, releaseDecade,
               COUNT(*) AS ratingCount,
               COUNT(DISTINCT movieId) AS movieCount,
               AVG(rating) AS meanRating
        FROM (
            SELECT r.movieId, r.rating, m.releaseDecade, genre
            FROM ratings r
            JOIN movies m ON r.movieId = m.movieId
            LATERAL VIEW explode(m.genres) genre_list AS genre
            WHERE m.releaseDecade IS NOT NULL
        )
        GROUP BY genre, releaseDecade
        """
    )
    missing = spark.sql(
        """
        SELECT COUNT(*) AS ratingCount
        FROM ratings r
        JOIN movies m ON r.movieId = m.movieId
        WHERE m.releaseDecade IS NULL
        """
    ).first()["ratingCount"]
    return table, int(missing)


def _hidden_gems(spark: SparkSession, scores: DataFrame, profile: dict) -> DataFrame:
    """A4. Top adjusted ratings inside the modest-volume window, ten per genre."""
    scores.createOrReplaceTempView("scores")
    low = int(profile["gem_min_ratings"])
    high = int(profile["gem_max_ratings"])
    keep = int(profile["per_genre"])
    return spark.sql(
        f"""
        SELECT genre, movieId, title, adjustedRating, ratingCount, rank
        FROM (
            SELECT genre, movieId, title, adjustedRating, ratingCount,
                   ROW_NUMBER() OVER (
                       PARTITION BY genre
                       ORDER BY adjustedRating DESC, movieId ASC
                   ) AS rank
            FROM (
                SELECT movieId, title, adjustedRating, ratingCount, genre
                FROM scores
                LATERAL VIEW explode(genres) genre_list AS genre
                WHERE ratingCount BETWEEN {low} AND {high}
            )
        )
        WHERE rank <= {keep}
        """
    )


def _divisive(spark: SparkSession, ratings: DataFrame, scores: DataFrame, profile: dict) -> DataFrame:
    """A5. Heavily rated titles with a wide interquartile range."""
    ratings.createOrReplaceTempView("ratings")
    scores.createOrReplaceTempView("scores")
    minimum = int(profile["divisive_min_ratings"])
    return spark.sql(
        f"""
        WITH sized AS (
            SELECT movieId, title, ratingCount
            FROM scores
            WHERE ratingCount >= {minimum}
        ),
        percentiles AS (
            SELECT s.movieId, s.title, s.ratingCount,
                   percentile_approx(r.rating, array(0.25, 0.5, 0.75), 10000) AS pct
            FROM ratings r
            JOIN sized s ON r.movieId = s.movieId
            GROUP BY s.movieId, s.title, s.ratingCount
        )
        SELECT movieId, title, ratingCount,
               element_at(pct, 1) AS p25,
               element_at(pct, 2) AS median,
               element_at(pct, 3) AS p75,
               element_at(pct, 3) - element_at(pct, 1) AS iqr,
               ROW_NUMBER() OVER (
                   ORDER BY element_at(pct, 3) - element_at(pct, 1) DESC,
                            ratingCount DESC,
                            movieId ASC
               ) AS rank
        FROM percentiles
        """
    )


def _collection_tags(tags: DataFrame, movies: DataFrame, profile: dict) -> DataFrame:
    """A6. Tags that enough distinct viewers applied inside one genre."""
    minimum = int(profile["tag_min_users"])
    keep = int(profile["per_genre"])
    ranked = (
        tags.join(movies.select("movieId", "genres"), "movieId", "inner")
        .select("userId", "tag", F.explode("genres").alias("genre"))
        .groupBy("genre", "tag")
        .agg(
            F.countDistinct("userId").alias("distinctTaggers"),
            F.count("*").alias("applications"),
        )
        .filter(F.col("distinctTaggers") >= minimum)
    )
    window = Window.partitionBy("genre").orderBy(
        F.col("distinctTaggers").desc(),
        F.col("applications").desc(),
        F.col("tag").asc(),
    )
    return (
        ranked.withColumn("rank", F.row_number().over(window))
        .filter(F.col("rank") <= keep)
        .select("genre", "rank", "tag", "distinctTaggers", "applications")
    )


def _taggers_outside_cohort(spark: SparkSession, tags: DataFrame, database: str) -> dict:
    cohort = _profiles_from_connector(spark, database).select("userId")
    taggers = tags.select("userId").distinct()
    total = taggers.count()
    outside = taggers.join(cohort, "userId", "left_anti").count()
    return {"distinctTaggers": total, "outsideRatingCohort": outside}


def _keep(frame: DataFrame) -> DataFrame:
    """Store a result before later actions read it again."""
    frame.persist(StorageLevel.MEMORY_AND_DISK)
    frame.count()
    return frame


def _write_table(frame: DataFrame, path: Path) -> None:
    frame.write.mode("overwrite").parquet(str(path))


def _n(count: int, singular: str) -> str:
    number = int(count)
    word = singular if number == 1 else f"{singular}s"
    return f"{number} {word}"


def _sample(frame: DataFrame, limit: int = 10) -> list[dict]:
    return [row.asDict(recursive=True) for row in frame.limit(limit).collect()]


def _answer_a1(scores: DataFrame, rating_events: int, cohort_mean: float) -> dict:
    volume = scores.orderBy(F.desc("ratingCount"), F.asc("movieId")).limit(20)
    best = volume.orderBy(F.desc("adjustedRating"), F.asc("movieId")).first()
    if best is None:
        answer = "No rated titles were available."
        decision = "Wait for ratings before choosing a homepage anchor."
        sample: list[dict] = []
    else:
        leader = volume.orderBy(F.desc("ratingCount"), F.asc("movieId")).first()
        if int(leader["movieId"]) == int(best["movieId"]):
            answer = (
                f"{best['title']} combines the highest rating volume with the strongest adjusted rating "
                f"in that group: {_n(best['ratingCount'], 'rating')}, mean {float(best['meanRating']):.3f}, "
                f"adjusted {float(best['adjustedRating']):.3f}."
            )
        else:
            answer = (
                f"{leader['title']} has the most ratings ({_n(leader['ratingCount'], 'rating')}). "
                f"Among the most-rated titles, {best['title']} has the strongest adjusted rating, "
                f"{float(best['adjustedRating']):.3f} from {_n(best['ratingCount'], 'rating')} "
                f"and a mean of {float(best['meanRating']):.3f}."
            )
        decision = f"Anchor the homepage on {best['title']}."
        sample = _sample(volume.orderBy(F.desc("adjustedRating"), F.asc("movieId")))
    return _payload(
        "A1",
        "DataFrame",
        "Which titles combine high rating volume and strong ratings and could anchor the homepage?",
        f"All {rating_events} clean cohort ratings. Adjusted rating uses a prior of {SHRINKAGE_PRIOR} toward the cohort mean of {cohort_mean:.3f}.",
        answer,
        decision,
        scores,
        sample,
    )


def _answer_a2(decade: DataFrame, missing_decades: int, rating_events: int) -> dict:
    best = decade.orderBy(F.desc("ratingCount"), F.asc("genre"), F.asc("releaseDecade")).first()
    if best is None:
        answer = "No rated movie has a release decade."
        decision = "Do not build a decade row until release years are available."
        sample: list[dict] = []
    else:
        answer = (
            f"Within {best['genre']}, the {int(best['releaseDecade'])}s draw the most rating activity: "
            f"{_n(best['ratingCount'], 'rating')} across {_n(best['movieCount'], 'movie')}, "
            f"mean {float(best['meanRating']):.3f}. "
            f"{missing_decades} ratings have no release decade and stay out of this ranking."
        )
        decision = (
            f"In the {best['genre']} row, feature more titles released in the {int(best['releaseDecade'])}s."
        )
        sample = _sample(decade.orderBy(F.desc("ratingCount"), F.asc("genre")))
    payload = _payload(
        "A2",
        "Spark SQL",
        "Which release decades draw the most engagement within each genre?",
        f"Ratings joined to movies with a known release decade. The denominator for the whole cohort is {rating_events} rating events. A rating counts once per genre.",
        answer,
        decision,
        decade,
        sample,
    )
    payload["ratingsMissingDecade"] = missing_decades
    return payload


def _answer_a3(monthly: DataFrame, rating_events: int) -> dict:
    interior = monthly.filter(~F.col("partialMonth"))
    pool = interior if interior.limit(1).count() else monthly
    best = pool.orderBy(F.desc("ratingShare"), F.asc("genre"), F.asc("ratingMonth")).first()
    if best is None:
        answer = "No rating months were available."
        decision = "Wait for rating activity before scheduling a genre promotion."
        sample: list[dict] = []
    else:
        answer = (
            f"In {best['ratingMonth']}, {best['genre']} accounts for "
            f"{float(best['ratingShare']):.1%} of rating events "
            f"({int(best['genreRatingCount'])} of {int(best['allRatingCount'])}). "
            f"The first and last rating months are flagged partial. Genre shares can overlap."
        )
        decision = (
            f"Time a {best['genre']} promotion around {best['ratingMonth']}, and do not treat a flagged boundary month as a full trend."
        )
        sample = _sample(pool.orderBy(F.desc("ratingShare"), F.asc("genre")))
    return _payload(
        "A3",
        "DataFrame",
        "How has each genre’s share of monthly rating activity changed over time?",
        f"Each month's share uses that month's unexpanded rating events as the denominator. The cohort has {rating_events} rating events in total.",
        answer,
        decision,
        monthly,
        sample,
    )


def _answer_a4(gems: DataFrame, profile: dict, rating_events: int) -> dict:
    best = gems.filter(F.col("rank") == 1).orderBy(F.desc("adjustedRating"), F.asc("genre")).first()
    low = int(profile["gem_min_ratings"])
    high = int(profile["gem_max_ratings"])
    if best is None:
        answer = f"No title has between {low} and {high} ratings."
        decision = "Skip the hidden-gems row until more titles fall in the volume window."
        sample: list[dict] = []
    else:
        answer = (
            f"In {best['genre']}, {best['title']} leads the hidden-gem list with an adjusted rating of "
            f"{float(best['adjustedRating']):.3f} on {_n(best['ratingCount'], 'rating')}."
        )
        decision = (
            f"Add a hidden-gems row for {best['genre']} and rank it by adjusted rating inside the {low}–{high} rating window."
        )
        sample = _sample(gems.orderBy("genre", "rank"))
    return _payload(
        "A4",
        "Spark SQL",
        "Which well-rated titles with modest activity deserve a hidden-gems row?",
        f"Titles with {low} to {high} cohort ratings. Ties break toward the smaller movie id. The score uses all {rating_events} rating events.",
        answer,
        decision,
        gems,
        sample,
    )


def _answer_a5(divisive: DataFrame, profile: dict, rating_events: int) -> dict:
    best = divisive.filter(F.col("rank") == 1).first()
    minimum = int(profile["divisive_min_ratings"])
    if best is None:
        answer = f"No title has at least {minimum} ratings."
        decision = "Skip a polarized-title row until the volume threshold is met."
        sample: list[dict] = []
    else:
        answer = (
            f"{best['title']} has the widest interquartile range among titles with at least {minimum} ratings: "
            f"{float(best['iqr']):.3f} (median {float(best['median']):.3f}, {_n(best['ratingCount'], 'rating')})."
        )
        decision = (
            f"Give {best['title']} a targeted slot for viewers who like a debate, rather than using it as a safe default."
        )
        sample = _sample(divisive.orderBy("rank"))
    return _payload(
        "A5",
        "Spark SQL",
        "Which heavily rated titles divide opinion and may benefit from targeted placement?",
        f"Titles with at least {minimum} ratings. Percentiles use percentile_approx. The cohort has {rating_events} rating events.",
        answer,
        decision,
        divisive,
        sample,
    )


def _answer_a6(labels: DataFrame, profile: dict, outside: dict, rating_events: int) -> dict:
    best = labels.orderBy(
        F.desc("distinctTaggers"), F.desc("applications"), F.asc("tag")
    ).first()
    minimum = int(profile["tag_min_users"])
    if best is None:
        answer = f"No tag reached {minimum} distinct taggers inside a genre."
        decision = "Do not label a collection with a tag until more viewers use it."
        sample: list[dict] = []
    else:
        answer = (
            f"In {best['genre']}, “{best['tag']}” comes from {_n(best['distinctTaggers'], 'distinct viewer')} "
            f"and {_n(best['applications'], 'application')}. "
            f"{outside['outsideRatingCohort']} of {outside['distinctTaggers']} taggers are outside the rating cohort."
        )
        decision = f"Label a {best['genre']} collection with “{best['tag']}”."
        sample = _sample(
            labels.orderBy(F.desc("distinctTaggers"), F.desc("applications"), F.asc("tag"))
        )
    payload = _payload(
        "A6",
        "DataFrame",
        "Which viewer-applied tags could label collections within each genre?",
        f"Cleaned tag events, including viewers outside the {rating_events}-event rating cohort. A tag needs {minimum} distinct taggers.",
        answer,
        decision,
        labels,
        sample,
    )
    payload["taggers"] = outside
    return payload


def _payload(
    question_id: str,
    method: str,
    question: str,
    denominator: str,
    answer: str,
    decision: str,
    frame: DataFrame,
    sample: list[dict],
) -> dict:
    return {
        "questionId": question_id,
        "method": method,
        "question": question,
        "denominator": denominator,
        "answer": answer,
        "decision": decision,
        "rows": frame.count(),
        "sample": sample,
    }


