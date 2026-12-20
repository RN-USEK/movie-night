# Running Movie Night

This file keeps the setup and stage commands. The [project README](../README.md) is the teacher-facing presentation of the design.

## Prerequisites

- Docker with Compose
- Java 17 or 21
- Python 3.11

On Linux, the earlier course machine used Conda and Java 21:

```bash
conda create -y -n movie-night python=3.11 pip
conda activate movie-night
python -m pip install -r requirements.txt
docker compose up -d mongo
```

On Windows, use Python 3.11, a JDK 17 or 21, and Docker Desktop. The Spark session looks for `JAVA_HOME`, then a JDK under `%USERPROFILE%\.jdks`, then the usual Program Files locations. Scratch files go to the user temp directory. Hadoop's `winutils.exe` is read from `HADOOP_HOME` or `%USERPROFILE%\.movie-night\hadoop`. Keep the virtual environment on a path without spaces: Spark splits a Python path that contains one, and this checkout lives in a folder named `Big Data`.

```powershell
python -m venv $env:USERPROFILE\.venvs\movie-night
& "$env:USERPROFILE\.venvs\movie-night\Scripts\python.exe" -m pip install -r requirements.txt
docker compose up -d mongo
& "$env:USERPROFILE\.venvs\movie-night\Scripts\python.exe" -m project preflight
```

Use this environment's Python for every project command so the Spark workers match the driver. The connector jar is resolved from Maven on the first Spark session (`org.mongodb.spark:mongo-spark-connector_2.13:11.1.0`).

The extracted MovieLens release belongs in `ml-32m/`. Checksums are listed in [data/README.md](../data/README.md). `links.csv` is verified and not loaded. `rebuild` does not download the dataset.

## Phase 1 commands

```bash
python -m project preflight
python -m project rebuild --profile smoke
python -m project verify --profile smoke
python -m project rebuild --profile course
python -m project verify --profile course
```

`rebuild` creates `movies`, `user_profiles`, and `watchlist` if the database is empty, upserts by `_id`, and leaves existing watchlist rows in place. `--clean` drops those three collections first, including saved watchlist rows. Use it only when the release or the cohort rule changes.

`verify` checks document counts, strict validators, serving indexes, a few parsed fields, and one rejected insert. The rejection writes a movie whose `genres` value is a string, checks that MongoDB returns a validation error, inserts a valid probe, and deletes that probe so the count is unchanged.

Smoke uses database `movie_night_smoke` (20 movies, 4 profiles). Course uses database `movie_night` (87,585 movies and 16,000 profiles, 103,585 documents before any watchlist rows).

```bash
python -m project seed-demo --profile smoke
```

`seed-demo` writes four `demo_seed` watchlist rows for the two lowest `sampleRank` users and the two lowest movie ids. Running it again keeps the original timestamps.

## Phase 2 commands

```bash
python -m project query --profile course O1 --movie-id 1
python -m project stories --profile course
python -m project index-study --profile course
```

`query` runs one of O1–O8. O2 needs `--decade` and `--min-year`. O3 needs `--prefix`. O5 and O8 need `--user-id`, and O8 also needs `--movie-id`. O6 needs `--decade`. O7 needs `--tag`. An empty title prefix or tag is rejected.

`stories` seeds the demo watchlist, then writes one sample response per story under `reports/evidence/`. The O8 save uses a different user–movie pair from those seed rows. Running it again does not create a second copy of that save.

`index-study` copies `movies`, measures O2, O3, and O7 with only the `_id` index, creates each candidate index, and repeats the same query. It writes the summary and the raw explains, then drops the copy. The live serving indexes, including the watchlist index used by O5, stay on the original collections.

## Phase 3 commands

```bash
python -m project silver --profile smoke
python -m project analytics --profile smoke
python -m project broadcast-study --profile smoke
```

Use `--profile course` for the MovieLens run. `silver` reads `movies` and `user_profiles` through the MongoDB Spark connector, cleans `ratings.csv` and `tags.csv`, and writes `data/silver/<profile>/<run-id>/`. Ratings are partitioned by `ratingYear`. Tags are partitioned by `tagYear` and are not limited to the rating cohort. The cleaning counts and the manifest land in `reports/evidence/` and `reports/manifests/`.

`analytics` answers A1–A6 from the latest silver run. A1, A3, and A6 use the DataFrame API. A2, A4, and A5 use Spark SQL. Result tables go to `data/gold/<profile>/<run-id>/`, and each question gets a short measured answer under `reports/evidence/`. The smoke profile uses smaller support thresholds. Both profiles use the same adjusted-rating prior of 50.

`broadcast-study` reruns the A3 aggregation with automatic broadcast and adaptive joins turned off. It warms each plan once, then alternates three timed writes with and without an explicit broadcast of `(movieId, genres)`. The two outputs are compared after the timer. Production analytics keeps Spark's default join settings.

## Phase 4 commands

```bash
python -m project publish --profile course
python -m streamlit run dashboard/app.py
```

`publish` reads the latest gold Parquet for that profile and writes `gold_movie_scores`, `gold_genre_decade`, `gold_genre_monthly`, `gold_divisive`, and `gold_collection_tags` through the Spark connector. Each document id is the run id plus the row grain, and the write replaces by that id. The active pointer in `pipeline_state` moves only after the row counts, fields, and indexes match. A failed publish leaves the previous snapshot in place. Course and smoke use different databases.

The dashboard opens on the course database. The sidebar can switch to smoke. The genre selector filters rating volume against adjusted rating, hidden gems, ratings by release decade, the genre's monthly share of rating events, and the genre's collection tags. Divisive titles stay catalogue-wide and rank by interquartile range. Smoke uses the smaller chart thresholds from the fixture. The page shows the cohort size, the clean rating count, and the analytical run time.

The Catalogue page in the same Streamlit app searches title prefixes, opens movie cards, lists similar titles by genres and top tags, browses a decade or a stored top tag, and saves or reads a demo user's watchlist. Those controls call the same operational queries as `python -m project query`. The CLI remains available for evidence and the repeat-save check.

## Phase 5 commands

```bash
python -m project als --profile smoke
python -m project als --profile course
python -m project scaling --profile course
```

`als` splits clean rating events at 2020-01-01T00:00:00Z before the latest-per-pair rule, trains explicit ALS (`seed=610`, `rank=16`, `regParam=0.1`, `maxIter=8`) on the earlier side, and compares it with the training-mean baseline on the same warm test rows. It then refits that configuration on all silver ratings and publishes 108 titles for the serving cohort: 200 course users with at least 5 ratings, or 2 smoke users with at least 1, chosen by `sampleRank`. Document ids are the run id plus the user id, so a retry replaces that run's lists. The active chart snapshot stays in place.

`scaling` prestages nested 10%, 50%, and 100% rating slices by `sampleRank`, then times the slice read, silver transform, and three gold writes at 1, 2, and 4 cores. Each core count is a new Spark process. The connector read, MongoDB publication, and ALS are outside the clock. The plot is `reports/evidence/<profile>-scaling.html`.

`rebuild --extensions als` loads MongoDB and then runs silver, analytics, publish, and ALS. Add `,scaling` for the nine-point study. A course rebuild repeats the full rating scan, so the standalone commands above are the ones to use when silver and gold are already current.

## After a reboot

Start Docker, then:

```powershell
docker compose up -d mongo
& "$env:USERPROFILE\.venvs\movie-night\Scripts\python.exe" -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501
```

The published MongoDB data stays in the Docker volume. A pymongo connection error usually means the `movie-night-mongo` container is stopped.
