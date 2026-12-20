# Movie Night

**CSC610 Big Data project — teacher presentation**

Movie Night is a local prototype for choosing movies and genres to feature on a streaming homepage. MongoDB serves the catalogue and watchlists. Spark reads that catalogue through the connector, cleans MovieLens ratings and tags, answers six analytical questions, and publishes gold tables back to MongoDB. Streamlit then reads those published collections.

This README is the presentation of the design: the queries we built, when we used MongoDB, when we used Spark, and what the indexes changed. Setup commands are in [docs/running.md](docs/running.md).

Dataset: MovieLens 32M (Harper and Konstan, 2015). The release has 32,000,204 ratings, 2,000,072 tag applications, 87,585 movies, and 200,948 anonymized users. Course measurements below come from run `20261218T155006Z` unless a section names another run.

---

## 1. The problem

A homepage curator needs answers such as:

- Which titles combine high rating volume and strong ratings?
- Which well-rated titles with modest activity deserve a hidden-gems row?
- Which release decades draw the most rating activity inside a genre?
- Which heavily rated titles divide opinion?
- Which viewer-applied tags could label a genre collection?
- Which movies might one viewer want next?

The project also supports ordinary catalogue work: open a movie, search a title, browse a decade, and save a watchlist.

Rating activity is the engagement proxy. The prototype does not measure watches, purchases, or retention.

---

## 2. Why MongoDB and why Spark

| Work | Where it runs | Why |
| --- | --- | --- |
| Open a movie card, search a title, browse a decade, save a watchlist | MongoDB | One document or a small bounded result, with a known access path |
| Scan 32 million rating rows, clean them, join, group, window, train ALS | Spark | Many rows, repeated transformations, CSV facts plus a connector read of the catalogue |
| Draw a chart after publication | MongoDB gold collections | Spark already computed the answer. A genre click filters a small published table |

The operational catalogue is not a warehouse. Ratings and tags stay in files because those histories grow independently and are used for batch analysis. The movie card only needs genres and five tag summaries.

Spark is `local[4]` on one machine. The project uses Spark for the batch constructs the course asks for: connector reads and writes, partitioned Parquet, SQL, DataFrames, joins, windows, an approximate percentile, and a measured join experiment.

---

## 3. Pipeline

```text
MovieLens CSVs
    │
    ├─ PyMongo loader ──► MongoDB: movies, user_profiles, watchlist
    │                              │
    │                              └─ Spark connector read of movies and user_profiles
    │
    └─ ratings.csv / tags.csv ──► Spark silver cleaning ──► Parquet
                                                          │
                                                          ▼
                                               Spark A1–A6 and ALS
                                                          │
                                                          ▼
                                               Spark connector write ──► MongoDB gold
                                                                              │
                                                                              ▼
                                                                    Streamlit / PyMongo
```

After publication, the dashboard does not start Spark. It reads `pipeline_state.activeRunId` once per page render and queries the gold collections for that snapshot.

---

## 4. The running dashboard

These screenshots were taken from the course dashboard at `http://127.0.0.1:8501` on 20 December 2026. The homepage reads the published gold snapshot. Catalogue reads the operational MongoDB collections.

### Homepage charts

The genre selector is Drama. The scatter plot, hidden-gem bars, release-decade bars, and monthly share line are MongoDB reads of the published gold tables.

![Movie Night homepage with Drama scatter and decade charts](docs/screenshots/dashboard-home.png)

The lower charts show divisive titles by interquartile range and Drama collection tags. Those two answers are also MongoDB reads of published gold rows.

![Divisive titles and Drama collection tags on the homepage](docs/screenshots/dashboard-charts.png)

A viewer without a published list sees the most-rated titles in the snapshot. That fallback is labeled separately from an ALS list.

![Popular-title fallback for a viewer without a published list](docs/screenshots/dashboard-for-you.png)

### Catalogue

Title search is the O3 prefix query. The course prefix `Toy Story` returns the matching titles, including Toy Story (1995) and Toy Story 2 (1999).

![Catalogue title search for Toy Story](docs/screenshots/catalogue-search.png)

The movie card is O1. Similar titles are O4, ranked by shared genres and then shared top tags. This is catalogue metadata, not ALS.

![Toy Story movie card and similar titles](docs/screenshots/catalogue-card.png)

Browse uses O2 for the decade list, O6 for the genre mix, and O7 for stored top tags.

![Catalogue decade browse and stored tag search](docs/screenshots/catalogue-browse.png)

---

## 5. MongoDB model

Course database: `movie_night`. After the course load, movies plus profiles are 103,585 documents, before watchlist or gold rows.

| Collection | Grain | Embed or reference | Why |
| --- | --- | --- | --- |
| `movies` | one movie | Embed `genres` and at most five `topTags` | The card reads those fields with the title. Both arrays are bounded |
| `user_profiles` | one cohort user | Identifier only | MovieLens supplies anonymized ids. Watchlists reference this id |
| `watchlist` | one user–movie pair | Reference `userId` and `movieId` | The list grows independently. One document per pair avoids an unbounded array and a duplicate save |

Rating and tag histories are not stored as MongoDB collections.

Each operational collection has a strict `$jsonSchema` validator. A movie must have an integer `_id`, a nonempty `title` and `titleSort`, genre strings, and `topTags` objects with `tag` and `applications`. `additionalProperties` is false.

Sample movie document, course movie 1:

```json
{
  "_id": 1,
  "title": "Toy Story (1995)",
  "titleSort": "toy story (1995)",
  "releaseYear": 1995,
  "releaseDecade": 1990,
  "genres": ["Adventure", "Animation", "Children", "Comedy", "Fantasy"],
  "topTags": [
    {"tag": "pixar", "applications": 131},
    {"tag": "animation", "applications": 78}
  ]
}
```

`titleSort` is the Unicode-normalized, casefolded title. Prefix search matches that stored form. `topTags` counts source applications after the same tag normalization. That is different from A6, which counts distinct taggers on cleaned tag events.

The cohort is reproducible. Distinct valid user ids are ordered by SHA-256 of `movie-night-v1:` plus the decimal id, with numeric id as the tie-break. The first 16,000 receive `sampleRank` 1 to 16,000. This is a sampling rule, not a claim that the cohort represents every MovieLens user.

---

## 6. Operational queries O1–O8

Every story is a named function in `mongo/queries.py`. Results are bounded. The Catalogue page calls the same functions as `python -m project query`. Screenshots of search, the movie card, similar titles, and browse are in [section 4](#4-the-running-dashboard).

### O1 — open a movie card

```python
db.movies.find_one(
    {"_id": 1},
    {"title": 1, "releaseYear": 1, "genres": 1, "topTags": 1},
)
```

This is a primary-key read. Course result: Toy Story (1995), five genres, top tag `pixar` with 131 applications.

### O2 — browse a decade from a minimum year

```python
db.movies.find(
    {"releaseDecade": 1990, "releaseYear": {"$gte": 1995}},
    {"title": 1, "releaseYear": 1, "genres": 1, "topTags": 1, "titleSort": 1},
).sort([("titleSort", 1), ("_id", 1)]).limit(25)
```

The first course card is `"Great Performances" Cats (1998)`. The query returns 25 cards, not the whole decade.

### O3 — prefix title search

The caller’s text is trimmed, normalized, escaped, and anchored:

```python
{"titleSort": {"$regex": "^toy story"}}
```

The query sorts by `titleSort`, then `_id`, and returns 20 titles. Course prefix `toy story` returns 9 titles, starting with Toy Story (1995) and Toy Story 2 (1999). A blank prefix is rejected. User input is not treated as a free regular expression.

### O4 — similar titles from catalogue metadata

```javascript
[
  { "$match": { "_id": { "$ne": 1 }, "genres": { "$in": ["Adventure", "Animation", "Children", "Comedy", "Fantasy"] } } },
  { "$addFields": {
      "sharedGenres": { "$setIntersection": ["$genres", ["Adventure", "Animation", "Children", "Comedy", "Fantasy"]] },
      "sharedTags": { "$setIntersection": [
          { "$map": { "input": "$topTags", "as": "entry", "in": "$$entry.tag" } },
          ["pixar", "animation", "disney", "funny", "tom hanks"]
      ]}
  }},
  { "$addFields": {
      "sharedGenreCount": { "$size": "$sharedGenres" },
      "sharedTagCount": { "$size": "$sharedTags" }
  }},
  { "$sort": { "sharedGenreCount": -1, "sharedTagCount": -1, "_id": 1 } },
  { "$limit": 10 }
]
```

Course first result: Toy Story 2 (1999), 5 shared genres and 4 shared tags. A movie with no genres returns an empty list and the message `This movie lists no genres, so there are no similar titles to suggest.` O4 is metadata overlap. It is not ALS.

### O5 — current watchlist, newest first

```javascript
[
  { "$match": { "userId": 67682 } },
  { "$sort": { "addedAt": -1, "_id": 1 } },
  { "$limit": 25 },
  { "$lookup": { "from": "movies", "localField": "movieId", "foreignField": "_id", "as": "movie" } },
  { "$unwind": "$movie" },
  { "$project": { "_id": 0, "title": "$movie.title", "addedAt": 1 } }
]
```

The limit happens before the lookup, so the join stays small. Course user 67682 returns Jumanji (1995), then Toy Story (1995). The serving index is `{userId: 1, addedAt: -1, _id: 1}`.

### O6 — genre mix for one decade

```javascript
[
  { "$match": { "releaseDecade": 1990 } },
  { "$facet": {
      "movieCount": [{ "$count": "count" }],
      "missingGenreCount": [
        { "$match": { "genres": { "$size": 0 } } },
        { "$count": "count" }
      ],
      "genreBreakdown": [
        { "$unwind": "$genres" },
        { "$group": { "_id": "$genres", "movieCount": { "$sum": 1 } } },
        { "$sort": { "movieCount": -1, "_id": 1 } }
      ]
  }}
]
```

Course 1990s: 8,215 movies, 731 with no genres, 14,408 genre assignments. Drama leads with 3,445. A movie is counted once for each of its genres, so the genre counts can add up to more than the movie count.

### O7 — browse movies by a stored top tag

```javascript
[
  { "$match": { "topTags.tag": "pixar" } },
  { "$unwind": "$topTags" },
  { "$match": { "topTags.tag": "pixar" } },
  { "$sort": { "topTags.applications": -1, "_id": 1 } },
  { "$limit": 20 }
]
```

The first match uses the multikey index on `topTags.tag`. After unwind, the pipeline rematches the tag and sorts by that movie’s application count. Course tag `pixar` starts with Toy Story (1995), 131 applications, then Up (2009), 121. O7 searches the stored top-five summaries. It does not search every historical tag event.

### O8 — save a movie once

```python
db.watchlist.update_one(
    {"_id": "58481:3"},
    {"$setOnInsert": {
        "userId": 58481,
        "movieId": 3,
        "addedAt": added_at,
        "source": "user",
    }},
    upsert=True,
)
```

The write first checks that the user and movie exist. The deterministic id is `userId:movieId`. A second save finds the same document and keeps the original `addedAt`. Course evidence for user 58481 and movie 3 (`Grumpier Old Men (1995)`): first write created the row, repeat write did not, timestamp unchanged, row count unchanged.

The CLI story repeats the write on purpose, to show that invariant. The Catalogue page saves once through the same `save_watchlist` function.

---

## 7. Indexing

Serving indexes on the live catalogue:

| Index | Keys | Serves |
| --- | --- | --- |
| `serving_decade_title` | `{releaseDecade, titleSort, _id, releaseYear}` | O2 |
| `serving_title_prefix` | `{titleSort, _id}` | O3 |
| `serving_tag` | `{topTags.tag}` | O7 |
| `serving_user_recent` | `{userId, addedAt: -1, _id}` | O5 |

The index study copies `movies`, starts each scenario with only `_id`, runs the same query, creates the candidate index, and runs the query again. Outputs matched before and after. The live catalogue is not stripped of its serving indexes.

| Query | Before | After | Plan after |
| --- | --- | --- | --- |
| O2, decade 1990, year ≥ 1995 | 87,585 documents examined, 73 ms, `COLLSCAN` plus blocking `SORT` | 25 documents, 44 keys, 3 ms | `LIMIT → FETCH → IXSCAN`, no blocking sort |
| O3, prefix `toy story` | 87,585 documents, 77 ms, `COLLSCAN` plus `SORT` | 9 documents, 10 keys, 1 ms | `LIMIT → FETCH → IXSCAN` |
| O7, tag `pixar` | 87,585 documents, 144 ms, `COLLSCAN` | 40 documents, 40 keys, 1 ms | source cursor `FETCH → IXSCAN`; later stages still `$unwind`, `$match`, `$sort`, `$project` |

O2 follows ESR: equality on `releaseDecade`, then the sort keys `titleSort` and `_id`, then the range field `releaseYear`. After the index, MongoDB can walk the decade in title order and stop at 25.

O3 works because the prefix is anchored on the already sorted `titleSort` field. The plan can return the sorted limit after examining the matching keys.

O7 still sorts after the index. The multikey index narrows the first match from 87,585 movies to 40 documents. The application-count sort happens after unwind, so the index does not remove every later stage. That is the measured result.

These times are single `executionStats` observations on the copied catalogue. They show the plan change. They are not a latency distribution.

Gold collections have their own serving indexes, for example `{runId, genres, ratingCount}` for the scatter chart and `{runId, genre, ratingMonth}` for the monthly line. The dashboard hints those index names.

---

## 8. When Spark starts

Spark starts when the work is a batch scan or a batch transform.

1. Silver reads `movies` and `user_profiles` with `format("mongodb")` and explicit schemas. The connector returned 87,585 movies and 16,000 profiles on the course run.
2. Silver reads `ratings.csv` and `tags.csv` from files, with string columns and safe casts.
3. Ratings are cleaned, restricted to the cohort, deduplicated by `(userId, movieId)`, and joined to known movies. Tags are cleaned independently of the rating cohort.
4. Silver writes Parquet. Ratings are partitioned by `ratingYear`. Tags are partitioned by `tagYear`.
5. Analytics reads that Parquet and writes gold tables.
6. Publish writes those tables to MongoDB through the connector.

Course silver counts for run `20261218T155006Z`:

| Measure | Value |
| --- | ---: |
| Rating rows scanned | 32,000,204 |
| Rows kept for the 16,000-user cohort | 2,594,645 |
| Rows excluded by the cohort rule | 29,405,559 |
| Clean tag events | 2,000,062 |
| Movies missing a release year | 617 |
| Movies missing genres | 7,080 |

The loader and silver both scan the full ratings file. The analytical answers use the retained cohort ratings, 2,594,645 rows, which still meets the course Spark threshold. A1–A6 used those cohort ratings, not all 32 million ratings.

Rejected rows are counted and discarded. The pipeline records parse failures, blank tags, duplicates, and missing foreign keys. It does not keep a separate quarantine dataset.

---

## 9. Spark questions A1–A6

A1, A3, and A6 use the DataFrame API. A2, A4, and A5 use Spark SQL. Every multi-genre calculation counts a rating once per genre. Overall denominators use the unexpanded rating events.

Adjusted rating is:

```text
(ratingSum + 50 × cohortMean) / (ratingCount + 50)
```

The prior of 50 pulls a small sample toward the cohort mean, 3.547 on this run. Popularity means the number of retained ratings.

### A1 — DataFrame: homepage anchors

```python
ratings.groupBy("movieId").agg(
    F.count("*").alias("ratingCount"),
    F.sum("rating").alias("ratingSum"),
    F.avg("rating").alias("meanRating"),
).withColumn(
    "adjustedRating",
    (F.col("ratingSum") + F.lit(50 * cohort_mean)) / (F.col("ratingCount") + F.lit(50)),
).join(movies.select("movieId", "title", "genres", "releaseDecade"), "movieId", "inner")
```

Answer: Shawshank Redemption, The (1994), 8,279 ratings, mean 4.406, adjusted 4.401. Published rows: 37,673.

### A2 — Spark SQL: genre engagement by release decade

```sql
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
```

Answer: within Drama, the 1990s draw the most rating activity, 393,974 ratings across 2,019 movies. 2,816 ratings have no release decade and stay out of this ranking. Published rows: 245.

Release decade is the movie’s year. It is not the month the user rated the movie.

### A3 — DataFrame: monthly genre share

Monthly totals are counted before genres are exploded. Genre counts are then joined to those totals, and quiet genres receive zero in months that have ratings.

```python
totals = ratings.groupBy("ratingMonth").agg(F.count("*").alias("allRatingCount"))
by_genre = (
    ratings.select("movieId", "ratingMonth")
    .join(movie_dim, "movieId", "inner")
    .withColumn("genre", F.explode("genres"))
    .groupBy("genre", "ratingMonth")
    .agg(F.count("*").alias("genreRatingCount"))
)
```

Answer: in 1998-05, Drama accounts for 53.5% of rating events (491 of 917). The first and last observed months are flagged partial. Shares across genres can add to more than 100% because one rating can belong to several genres. One genre’s share cannot exceed 100%. Published rows: 6,327.

### A4 — Spark SQL: hidden gems, window rank

```sql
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
        WHERE ratingCount BETWEEN 50 AND 499
    )
)
WHERE rank <= 10
```

Answer: in Documentary, Planet Earth (2006) leads with adjusted rating 4.312 on 244 ratings. The dashboard rebuilds the same filter and order from `gold_movie_scores`.

### A5 — Spark SQL: divisive titles, approximate percentiles

```sql
WITH sized AS (
    SELECT movieId, title, ratingCount
    FROM scores
    WHERE ratingCount >= 100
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
```

Answer: Room, The (2003) has the widest interquartile range among titles with at least 100 ratings: 3.0, median 2.0, 104 ratings. Published rows: 3,933. This chart is catalogue-wide. The genre filter does not apply to it.

### A6 — DataFrame: collection tags, distinct taggers, window rank

```python
tags.join(movies.select("movieId", "genres"), "movieId", "inner")
    .select("userId", "tag", F.explode("genres").alias("genre"))
    .groupBy("genre", "tag")
    .agg(
        F.countDistinct("userId").alias("distinctTaggers"),
        F.count("*").alias("applications"),
    )
    .filter(F.col("distinctTaggers") >= 20)
```

A window then keeps ten tags per genre, ordered by distinct taggers, applications, and tag text.

Answer: in Drama, `atmospheric` comes from 1,807 distinct taggers. In Sci-Fi, `sci-fi` comes from 2,721 distinct taggers. 14,577 of 15,847 taggers are outside the rating cohort, because tags are cleaned without the rating-cohort restriction. Published rows: 190.

---

## 10. Measured Spark join experiment

The broadcast study reruns A3 with automatic broadcast and adaptive joins turned off. Both variants use the same silver input. Each plan is warmed once, then timed three times. The timed action is a Parquet write of the genre-month result.

This recorded study used silver run `20261110T100713Z` on Linux:

| Variant | Median seconds | Join on the movie dimension | Shuffle bytes written |
| --- | ---: | --- | ---: |
| Forced sort-merge | 5.3515 | `SortMergeJoin` | 34,974,538 |
| Explicit broadcast of `(movieId, genres)` | 4.4054 | `BroadcastHashJoin` | 3,120,375 |

The two outputs matched. Production analytics keeps Spark defaults. With those defaults, the movie dimension already fits a broadcast hash join, so the hint is not added to the production session. The experiment measures the forced comparison.

---

## 11. Publishing gold, then reading it from MongoDB

Spark writes each gold collection with:

```python
frame.write.format("mongodb")
    .mode("append")
    .option("operationType", "replace")
    .option("idFieldList", "_id")
    .option("upsertDocument", "true")
```

A document id is the run id plus the row grain. Retrying the same run replaces that run’s rows. `pipeline_state.activeRunId` moves only after the new counts, fields, and indexes check out.

Course publication for `20261218T155006Z`:

| Collection | Rows |
| --- | ---: |
| `gold_movie_scores` | 37,673 |
| `gold_genre_decade` | 245 |
| `gold_genre_monthly` | 6,327 |
| `gold_divisive` | 3,933 |
| `gold_collection_tags` | 190 |

The dashboard then uses PyMongo. Example scatter read:

```python
db.gold_movie_scores.find(
    {"runId": run_id, "genres": genre, "ratingCount": {"$gte": 50}},
    {"movieId": 1, "title": 1, "ratingCount": 1, "meanRating": 1, "adjustedRating": 1},
).hint("gold_scores_volume").sort([("ratingCount", -1), ("movieId", 1)]).limit(1000)
```

Changing the genre issues a new MongoDB query against the same snapshot. Spark is not launched on that click.

The Streamlit app has two pages. The homepage shows the six analytical charts and the stored recommendation lists. Catalogue runs O1–O8 against the operational collections. The screenshots in [section 4](#4-the-running-dashboard) were taken from those two pages.

---

## 12. Extensions

### ALS

ALS is a Spark MLlib job. Ratings are split at `2020-01-01T00:00:00Z` before latest-per-pair cleaning, so a later re-rating does not erase the earlier training observation. Settings: seed 610, rank 16, `regParam` 0.1, `maxIter` 8. These values were fixed. They were not tuned on the test set.

On the same 53,718 warm test rows, ALS RMSE is 0.8446 and the training-mean baseline is 0.9781. Warm coverage is 14.85% of held-out rows. On all 361,812 held-out rows, with the training mean filling cold predictions, ALS RMSE is 0.9999 and the baseline is 1.0178.

After that comparison, the model is refit on all silver ratings. The first 200 eligible course users by `sampleRank` receive a stored list. The implemented list size is 108 titles: up to 50 ALS candidates, then popular unrated titles if needed. The dashboard reads `gold_for_you` by run and user. A viewer with no published list sees the most-rated titles in the snapshot. That fallback is not personalized.

O4 and ALS answer different questions. O4 uses shared genres and stored tags. ALS uses rating patterns.

### Scaling

The scaling study times slice read, silver transform, and three gold Parquet writes at 1, 2, and 4 cores, on nested 10%, 50%, and 100% rating slices. Connector setup, publication, and ALS stay outside the clock.

This recorded study used silver run `20261110T100713Z` on Linux. On the full cohort, 1 core took 22.2151 s and 4 cores took 13.6524 s, about 1.63× for four times the cores. Shuffle bytes stayed near 60.5 MB. The extra cores split one shuffle. The result is a local measurement, not linear cluster scaling.

---

## 13. Limits we can defend

- The prototype is local. MongoDB runs in Docker. Spark, the CLI, and Streamlit run on the host.
- Viewer selection is a demo control. MovieLens ids are not authenticated accounts.
- Watchlist existence checks live in the write function. MongoDB does not enforce those references.
- Rating activity is the engagement proxy. The project does not measure watches or retention.
- Index times and Spark times are recorded observations from the saved studies.
- Broadcast and scaling evidence currently come from the earlier Linux run named above. Silver, analytics, publication, and ALS evidence come from `20261218T155006Z`.
- Smoke ALS cannot publish a full list: the fixture has too few eligible titles. Course ALS can.

---

## 14. Demo path

1. Show one movie document and the embed/reference table.
2. Run O1 and O3 from the CLI, or open the same card on the Catalogue page.
3. Show the O2 or O7 explain table: collection scan before the index, index scan after.
4. Show the A2 or A5 SQL and the measured answer.
5. Change the dashboard genre and say that this click is a MongoDB gold query.

With MongoDB already running:

```text
python -m project query --profile course O1 --movie-id 1
python -m project query --profile course O3 --prefix "toy story"
python -m streamlit run dashboard/app.py
```

Full setup and stage commands: [docs/running.md](docs/running.md).

---

## 15. Questions we expect

**Why not store all 32 million ratings in MongoDB?**  
The catalogue questions need movies, users, and watchlists. The rating history is a batch fact table. Spark reads it from CSV, writes Parquet, and publishes only the small gold answers.

**Why not answer A1–A6 with MongoDB aggregations?**  
Those questions scan millions of rating events, join a movie dimension, explode genres, and apply windows or approximate percentiles. That is the Spark batch job. After the answer exists, MongoDB serves the small result.

**Why embed tags and reference watchlists?**  
The card reads a bounded tag summary with the movie. A watchlist grows one pair at a time, and a repeat save must stay one document.

**What did the index change?**  
O2 and O3 stopped scanning 87,585 documents and stopped the blocking sort. O7 used the multikey index to examine 40 documents, then still unwound and sorted the matched tag entries.

**Why does the dashboard not query silver Parquet?**  
Silver is the analytical working set. The page needs a stable published snapshot, bounded reads, and indexes. Gold is that serving layer.

**What happens if Save is clicked twice?**  
The second upsert matches `userId:movieId` and `$setOnInsert` leaves the original timestamp and row in place.

---

## 16. Evidence and source files

| Topic | File |
| --- | --- |
| Load counts and cohort rule | `reports/manifests/course-load.json` |
| O1–O8 samples | `reports/evidence/course-O1.json` … `course-O8.json` |
| Index study | `reports/evidence/course-index-study.json` |
| Silver counts | `reports/evidence/course-silver.json` |
| A1–A6 answers | `reports/evidence/course-A1.json` … `course-A6.json` |
| Publication | `reports/evidence/course-publish.json` |
| ALS | `reports/evidence/course-als.json` |
| Broadcast study | `reports/evidence/course-broadcast-study.json` |
| Scaling study | `reports/evidence/course-scaling.json` |

Query implementations: `mongo/queries.py`, `spark/analytics.py`, `dashboard/queries.py`. Schemas and indexes: `mongo/schema.py`, `mongo/gold.py`. Dataset citation: [data/README.md](data/README.md).
