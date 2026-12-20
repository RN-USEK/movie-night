"""Compare A3 with and without an explicit broadcast of the movie dimension.

Both variants turn off automatic broadcast and adaptive join changes, so the
hint is the intended difference. Production analytics keeps Spark's defaults.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import time
from pathlib import Path

from config import EVIDENCE_DIR, SPARK_MASTER, hadoop_path, scratch_dir
from spark.analytics import genre_monthly
from spark.session import build_session
from spark.silver import _write_json, latest_silver

RUNS = 3
JOIN_NAMES = (
    "BroadcastHashJoin",
    "BroadcastNestedLoopJoin",
    "ShuffledHashJoin",
    "SortMergeJoin",
    "CartesianProduct",
)


def run_broadcast_study(profile_name: str) -> dict:
    """Warm both A3 plans, then alternate three timed materializations."""
    run_id, silver = latest_silver(profile_name)
    work = scratch_dir("broadcast", profile_name)
    if work.exists():
        shutil.rmtree(work)
    log_dir = work / "events"
    log_dir.mkdir(parents=True)
    spark = build_session(
        f"movie-night-broadcast-{profile_name}",
        configs={
            "spark.sql.autoBroadcastJoinThreshold": -1,
            "spark.sql.adaptive.enabled": "false",
            "spark.sql.adaptive.coalescePartitions.enabled": "false",
            "spark.sql.shuffle.partitions": 8,
            "spark.eventLog.enabled": "true",
            "spark.eventLog.dir": hadoop_path(log_dir),
        },
        fresh=True,
    )
    try:
        ratings = (
            spark.read.parquet(str(silver / "ratings"))
            .select("movieId", "ratingMonth")
            .persist()
        )
        movies = (
            spark.read.parquet(str(silver / "movies"))
            .select("movieId", "genres")
            .persist()
        )
        ratings.count()
        movies.count()
        plans = {}
        for broadcast in (False, True):
            frame = genre_monthly(ratings, movies, broadcast)
            plans[broadcast] = _explain(frame)
            _write(frame, work / ("warm-broadcast" if broadcast else "warm-plain"))
        times = {"plain": [], "broadcast": []}
        shuffle = {"plain": [], "broadcast": []}
        last_path = {}
        for index in range(1, RUNS + 1):
            for broadcast, label in ((False, "plain"), (True, "broadcast")):
                frame = genre_monthly(ratings, movies, broadcast)
                destination = work / f"{label}-{index}"
                before = _shuffle_totals(log_dir)
                started = time.perf_counter()
                _write(frame, destination)
                elapsed = time.perf_counter() - started
                _wait_for_events(spark)
                after = _shuffle_totals(log_dir)
                times[label].append(elapsed)
                shuffle[label].append(
                    {
                        "shuffleBytesWritten": after[0] - before[0],
                        "shuffleRecordsWritten": after[1] - before[1],
                    }
                )
                last_path[label] = destination
        outputs_equal = _same_output(spark, last_path["plain"], last_path["broadcast"])
        if not outputs_equal:
            raise ValueError("broadcast and plain A3 outputs differ")
    finally:
        spark.stop()

    plain_median = _median(times["plain"])
    broadcast_median = _median(times["broadcast"])
    summary = {
        "profile": profile_name,
        "runId": run_id,
        "question": "A3",
        "settings": {
            "master": SPARK_MASTER,
            "autoBroadcastJoinThreshold": -1,
            "adaptiveEnabled": False,
            "shufflePartitions": 8,
            "measuredRuns": RUNS,
            "action": "parquet write of the genre-month result",
        },
        "timesSeconds": times,
        "medianSeconds": {"plain": plain_median, "broadcast": broadcast_median},
        "joinTypes": {
            "plain": _join_types(plans[False]),
            "broadcast": _join_types(plans[True]),
        },
        "shuffle": shuffle,
        "outputsEqual": outputs_equal,
        "appliedToProduction": False,
        "productionDecision": _decision(plain_median, broadcast_median),
        "explains": {"plain": plans[False], "broadcast": plans[True]},
    }
    path = EVIDENCE_DIR / f"{profile_name}-broadcast-study.json"
    _write_json(path, summary)
    shutil.rmtree(work, ignore_errors=True)
    summary["summaryPath"] = str(path)
    summary.pop("explains")
    return summary


def _write(frame, path: Path) -> None:
    frame.write.mode("overwrite").parquet(str(path))


def _explain(frame) -> str:
    jvm = frame.sparkSession._jvm
    return jvm.PythonSQLUtils.explainString(frame._jdf.queryExecution(), "formatted")


def _join_types(explain: str) -> list[str]:
    return [name for name in JOIN_NAMES if name in explain]


def _same_output(spark, left: Path, right: Path) -> bool:
    plain = spark.read.parquet(str(left))
    broadcast = spark.read.parquet(str(right))
    columns = [
        "genre",
        "ratingMonth",
        "genreRatingCount",
        "allRatingCount",
        "ratingShare",
        "partialMonth",
    ]
    plain_rows = plain.select(*columns).orderBy("genre", "ratingMonth")
    broadcast_rows = broadcast.select(*columns).orderBy("genre", "ratingMonth")
    difference = plain_rows.exceptAll(broadcast_rows).count() + broadcast_rows.exceptAll(plain_rows).count()
    return difference == 0


def _median(values: list[float]) -> float:
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2


def _decision(plain_median: float, broadcast_median: float) -> str:
    baseline = max(plain_median, 1e-9)
    change = (plain_median - broadcast_median) / baseline
    if abs(change) < 0.10:
        return (
            "The median times differ by less than 10 percent, so the broadcast hint "
            "stays out of the production session."
        )
    if change > 0:
        return (
            "The explicit broadcast was faster than the forced sort-merge join. "
            "With Spark's defaults left on, the movie dimension already uses a "
            "broadcast hash join, so the hint is not added to the production session."
        )
    return (
        "The explicit broadcast was slower in this study. Production analytics "
        "keeps Spark's default join selection."
    )


def _wait_for_events(spark) -> None:
    try:
        spark._jsc.sc().listenerBus().waitUntilEmpty(10000)
    except Exception:
        return None


def _shuffle_totals(log_dir: Path) -> tuple[int, int]:
    """Sum shuffle writes from task-end events. Spark 4 stores those events compressed."""
    written = 0
    records = 0
    for event in _events(log_dir):
        if event.get("Event") != "SparkListenerTaskEnd":
            continue
        metrics = (event.get("Task Metrics") or {}).get("Shuffle Write Metrics") or {}
        written += int(metrics.get("Shuffle Bytes Written") or 0)
        records += int(metrics.get("Shuffle Records Written") or 0)
    return written, records


def _events(log_dir: Path):
    for path in sorted(log_dir.rglob("*")):
        if not path.is_file() or path.suffix == ".crc":
            continue
        if path.suffix not in {".zstd", ".inprogress"} and "events_" not in path.name:
            continue
        completed = subprocess.run(
            ["zstd", "-dc", str(path)],
            check=False,
            capture_output=True,
        )
        if completed.returncode != 0 or not completed.stdout:
            continue
        text = completed.stdout.decode("utf-8", errors="ignore")
        decoder = json.JSONDecoder()
        index = 0
        length = len(text)
        while index < length:
            while index < length and text[index].isspace():
                index += 1
            if index >= length:
                break
            try:
                event, end = decoder.raw_decode(text, index)
            except json.JSONDecodeError:
                break
            index = end
            if isinstance(event, dict):
                yield event
