"""Time the gold aggregation on nested cohort slices at 1, 2, and 4 cores.

Slices are prestaged by sampleRank. Each core count starts a new Spark
process. The clock covers the slice read, the silver rating transform, and
the parquet write of the three core gold tables. Connector setup, MongoDB
publication, and ALS stay outside that clock.
"""

from __future__ import annotations

import ctypes
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

from config import (
    EVIDENCE_DIR,
    PROFILES,
    ROOT,
    SCALING_CORES,
    SCALING_FRACTIONS,
    SCALING_ROOT,
    hadoop_path,
    scratch_dir,
)
from spark.analytics import _genre_decade, _movie_scores, genre_monthly
from spark.broadcast_study import _shuffle_totals, _wait_for_events
from spark.recommend import rank_cutoff
from spark.session import build_session
from spark.silver import _latest_rating, _profiles_from_connector, _write_json, latest_silver


def run_scaling(profile_name: str) -> dict:
    """Prestage the slices, then measure each core count in its own process."""
    manifest = stage_slices(profile_name)
    measurements = []
    for cores in SCALING_CORES:
        output = scratch_dir(f"scaling-{profile_name}-{cores}.json")
        output.parent.mkdir(parents=True, exist_ok=True)
        print(f"starting a fresh Spark process with {cores} cores", flush=True)
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "project",
                "scaling-worker",
                "--profile",
                profile_name,
                "--cores",
                str(cores),
                "--output",
                str(output),
            ],
            cwd=str(ROOT),
            check=False,
        )
        if completed.returncode != 0 or not output.is_file():
            raise ValueError(f"the {cores}-core scaling run failed")
        payload = _read_json(output)
        measurements.extend(payload["slices"])
    summary = {
        "profile": profile_name,
        "silverRunId": manifest["silverRunId"],
        "hardware": _hardware(),
        "boundaries": {
            "timed": "slice read, silver rating transform, and parquet writes of the three gold tables",
            "excluded": "connector read, slice staging, MongoDB publication, and ALS",
            "freshProcessPerCoreCount": True,
            "shufflePartitions": 32,
            "movieDimension": "held fixed and loaded before the clock",
        },
        "staged": manifest["slices"],
        "measurements": measurements,
        "explanation": _explanation(measurements),
    }
    path = EVIDENCE_DIR / f"{profile_name}-scaling.json"
    _write_json(path, summary)
    _plot(profile_name, measurements)
    summary["summaryPath"] = str(path)
    summary["plotPath"] = str(EVIDENCE_DIR / f"{profile_name}-scaling.html")
    return summary


def stage_slices(profile_name: str) -> dict:
    """Write the fixed movie dimension and one nested rating slice per fraction."""
    profile = PROFILES[profile_name]
    run_id, silver = latest_silver(profile_name)
    output = SCALING_ROOT / profile_name
    if output.exists():
        shutil.rmtree(output)
    output.mkdir(parents=True)
    spark = build_session(f"movie-night-scaling-stage-{profile_name}")
    try:
        print("prestaging rating slices outside the timed runs", flush=True)
        movies = spark.read.parquet(str(silver / "movies")).select(
            "movieId", "title", "genres", "releaseDecade"
        )
        movies.write.mode("overwrite").parquet(str(output / "movies"))
        profiles = _profiles_from_connector(spark, profile["database"])
        ratings = (
            spark.read.parquet(str(silver / "ratings"))
            .join(profiles.select("userId", "sampleRank"), "userId", "inner")
            .select(
                "userId",
                "movieId",
                "rating",
                F.unix_timestamp("ratedAt").cast("long").alias("timestamp"),
                "sampleRank",
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        slices = []
        previous_users = 0
        previous_rows = 0
        for fraction in SCALING_FRACTIONS:
            cutoff = rank_cutoff(int(profile["cohort_size"]), fraction)
            frame = ratings.filter(F.col("sampleRank") <= cutoff)
            destination = output / f"ratings_p{int(fraction * 100):03d}"
            frame.write.mode("overwrite").parquet(str(destination))
            written = spark.read.parquet(str(destination))
            rows = written.count()
            users = written.select("userId").distinct().count()
            if users < previous_users or rows < previous_rows:
                raise ValueError("rating slices are not nested")
            previous_users = users
            previous_rows = rows
            slices.append(
                {
                    "fraction": fraction,
                    "rankCutoff": cutoff,
                    "rows": rows,
                    "users": users,
                    "path": str(destination),
                }
            )
            print(f"staged {fraction:.0%} of sampleRank: {users:,} users, {rows:,} ratings", flush=True)
    finally:
        spark.stop()
    manifest = {
        "profile": profile_name,
        "silverRunId": run_id,
        "movies": str(output / "movies"),
        "slices": slices,
    }
    _write_json(output / "manifest.json", manifest)
    return manifest


def run_scaling_worker(profile_name: str, cores: int) -> dict:
    """One fresh process. `SPARK_MASTER` is set by the caller before the session starts."""
    os.environ["SPARK_MASTER"] = f"local[{cores}]"
    manifest = _read_json(SCALING_ROOT / profile_name / "manifest.json")
    work = scratch_dir("scaling", profile_name, f"cores-{cores}")
    if work.exists():
        shutil.rmtree(work)
    log_dir = work / "events"
    log_dir.mkdir(parents=True)
    spark = build_session(
        f"movie-night-scaling-{profile_name}-{cores}",
        configs={
            "spark.eventLog.enabled": "true",
            "spark.eventLog.dir": hadoop_path(log_dir),
            "spark.master": f"local[{cores}]",
        },
        fresh=True,
    )
    try:
        movies = (
            spark.read.parquet(manifest["movies"])
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        movies.count()
        slices = []
        for spec in manifest["slices"]:
            label = f"p{int(spec['fraction'] * 100):03d}"
            print(f"{cores} cores, {spec['fraction']:.0%} slice", flush=True)
            before = _shuffle_totals(log_dir)
            started = time.perf_counter()
            raw = spark.read.parquet(spec["path"])
            kept = _latest_rating(raw)
            ratings = (
                kept.select(
                    "userId",
                    "movieId",
                    "rating",
                    F.timestamp_seconds("timestamp").alias("ratedAt"),
                )
                .withColumn("ratingMonth", F.to_date(F.date_trunc("month", "ratedAt")))
                .withColumn("ratingYear", F.year("ratedAt"))
                .persist(StorageLevel.MEMORY_AND_DISK)
            )
            cohort_mean = float(ratings.agg(F.avg("rating")).first()[0])
            scores = _movie_scores(ratings, movies, cohort_mean)
            decade, _missing = _genre_decade(spark, ratings, movies)
            monthly = genre_monthly(ratings, movies, broadcast=False)
            score_path = work / label / "scores"
            decade_path = work / label / "decade"
            month_path = work / label / "monthly"
            scores.write.mode("overwrite").parquet(str(score_path))
            decade.write.mode("overwrite").parquet(str(decade_path))
            monthly.write.mode("overwrite").parquet(str(month_path))
            elapsed = time.perf_counter() - started
            _wait_for_events(spark)
            after = _shuffle_totals(log_dir)
            slices.append(
                {
                    "cores": cores,
                    "fraction": spec["fraction"],
                    "rankCutoff": spec["rankCutoff"],
                    "inputRows": spec["rows"],
                    "inputUsers": spec["users"],
                    "seconds": elapsed,
                    "scoreRows": spark.read.parquet(str(score_path)).count(),
                    "decadeRows": spark.read.parquet(str(decade_path)).count(),
                    "monthlyRows": spark.read.parquet(str(month_path)).count(),
                    "shuffleBytesWritten": after[0] - before[0],
                    "shuffleRecordsWritten": after[1] - before[1],
                }
            )
            ratings.unpersist()
            print(f"{cores} cores, {spec['fraction']:.0%}: {elapsed:.1f}s", flush=True)
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)
    return {"cores": cores, "master": f"local[{cores}]", "slices": slices}


def _explanation(measurements: list[dict]) -> str:
    by_key = {(row["cores"], row["fraction"]): row for row in measurements}
    one = by_key[(1, 1.0)]
    four = by_key[(4, 1.0)]
    small_one = by_key[(1, 0.10)]
    small_four = by_key[(4, 0.10)]
    speedup = one["seconds"] / max(four["seconds"], 1e-9)
    row_ratio = one["inputRows"] / max(small_one["inputRows"], 1)
    time_ratio = one["seconds"] / max(small_one["seconds"], 1e-9)
    shuffle_one = one["shuffleBytesWritten"] / 1_000_000
    shuffle_four = four["shuffleBytesWritten"] / 1_000_000
    shuffle_small = small_one["shuffleBytesWritten"] / 1_000_000
    return (
        f"On the full cohort, 4 cores took {four['seconds']:.1f}s and 1 core took {one['seconds']:.1f}s, "
        f"a {speedup:.2f}x speedup from a 4x core increase. Shuffle bytes on that slice stay near "
        f"{shuffle_one:.1f} MB at 1 core and {shuffle_four:.1f} MB at 4 cores, so the extra cores split one shuffle. "
        f"Wall time stays nearly flat as the data grows: at 1 core the 100% slice "
        f"({one['inputRows']:,} rows, {shuffle_one:.1f} MB shuffled) took {one['seconds']:.1f}s and the 10% slice "
        f"({small_one['inputRows']:,} rows, {shuffle_small:.1f} MB shuffled) took {small_one['seconds']:.1f}s, "
        f"{time_ratio:.2f}x the time for {row_ratio:.1f}x the rows. "
        f"Shuffle partitions stay at 32, so every configuration launches the same task count, and the movie table "
        f"plus the gold writes barely change size (monthly rows {small_one['monthlyRows']:,} versus {one['monthlyRows']:,}). "
        f"That fixed work dominates the rating volume, which is why 4 cores on the 10% slice takes {small_four['seconds']:.1f}s "
        f"while 4 cores on the full slice takes {four['seconds']:.1f}s."
    )


def _plot(profile_name: str, measurements: list[dict]) -> None:
    import plotly.graph_objects as go

    figure = go.Figure()
    for cores in SCALING_CORES:
        rows = [row for row in measurements if row["cores"] == cores]
        rows.sort(key=lambda row: row["fraction"])
        figure.add_bar(
            name=f"{cores} core" if cores == 1 else f"{cores} cores",
            x=[f"{int(row['fraction'] * 100)}% of the cohort" for row in rows],
            y=[row["seconds"] for row in rows],
            hovertemplate="%{x}<br>%{y:.1f}s<extra>" + f"{cores} cores" + "</extra>",
        )
    figure.update_layout(
        barmode="group",
        title=f"{profile_name}: gold materialization time",
        xaxis_title="Nested share of the rating cohort",
        yaxis_title="Seconds",
        yaxis_rangemode="tozero",
    )
    path = EVIDENCE_DIR / f"{profile_name}-scaling.html"
    path.parent.mkdir(parents=True, exist_ok=True)
    figure.write_html(str(path), include_plotlyjs="cdn")


def _memory_bytes() -> int | None:
    if os.name == "nt":
        class MEMORYSTATUSEX(ctypes.Structure):
            _fields_ = (
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            )

        status = MEMORYSTATUSEX()
        status.dwLength = ctypes.sizeof(status)
        if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return None
        return int(status.ullTotalPhys)
    meminfo = Path("/proc/meminfo")
    if not meminfo.is_file():
        return None
    for line in meminfo.read_text(encoding="utf-8").splitlines():
        if line.startswith("MemTotal:"):
            return int(line.split()[1]) * 1024
    return None


def _hardware() -> dict:
    memory = _memory_bytes()
    return {
        "platform": platform.platform(),
        "processor": platform.processor(),
        "logicalCpus": os.cpu_count(),
        "memoryBytes": memory,
    }


def _read_json(path: Path) -> dict:
    import json

    return json.loads(Path(path).read_text(encoding="utf-8"))
