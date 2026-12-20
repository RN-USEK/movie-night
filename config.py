"""Paths, database names, and the two run profiles.

Smoke and course never share a database. Silver output for later phases
uses a different directory per profile for the same reason.
"""

import os
import shutil
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
MONGO_URI = "mongodb://127.0.0.1:27017"
# Fallback used when no JDK is installed. Linux hosts in this course keep Java here.
JAVA_HOME = "/usr/lib/jvm/java-21-openjdk-amd64"
SPARK_MASTER = "local[4]"
SPARK_CONNECTOR = "org.mongodb.spark:mongo-spark-connector_2.13:11.1.0"
COHORT_SALT = "movie-night-v1:"
MIN_RELEASE_YEAR = 1870
MAX_RELEASE_YEAR = 2030
BATCH_SIZE = 2000


def scratch_dir(*parts: str) -> Path:
    """Local scratch outside the repository.

    Spark temp, checkpoints, and study outputs used to live under `/tmp`.
    The user temp directory works on Windows and on Linux.
    """
    override = os.environ.get("MOVIE_NIGHT_TMP", "").strip()
    base = Path(override) if override else Path(tempfile.gettempdir()) / "movie-night"
    return base.joinpath(*parts)


def java_executable(home: str | Path) -> Path:
    name = "java.exe" if os.name == "nt" else "java"
    return Path(home) / "bin" / name


def _jdk_candidates() -> list[Path]:
    found: list[Path] = []
    if os.name == "nt":
        program_files = Path(os.environ.get("ProgramFiles", r"C:\Program Files"))
        local = Path(os.environ.get("LOCALAPPDATA", str(Path.home() / "AppData" / "Local")))
        roots = (
            Path.home() / ".jdks",
            program_files / "Eclipse Adoptium",
            program_files / "Java",
            program_files / "Microsoft",
            local / "Programs" / "Eclipse Adoptium",
        )
        patterns = ("jdk-21*", "jdk-17*", "temurin-21*", "temurin-17*")
    else:
        roots = (Path("/usr/lib/jvm"),)
        patterns = (
            "java-21-openjdk-*",
            "java-17-openjdk-*",
            "temurin-21*",
            "temurin-17*",
        )
    for root in roots:
        if not root.is_dir():
            continue
        for pattern in patterns:
            found.extend(path for path in root.glob(pattern) if path.is_dir())
    return found


def _jdk_rank(path: Path) -> tuple[int, str]:
    name = path.name
    if "21" in name:
        return (0, name)
    if "17" in name:
        return (1, name)
    return (2, name)


def resolve_java_home() -> str:
    """JDK 21, then 17. An existing JAVA_HOME wins when its java binary is real."""
    env = os.environ.get("JAVA_HOME", "").strip()
    if env and java_executable(env).is_file():
        return str(Path(env))
    installed = [path for path in _jdk_candidates() if java_executable(path).is_file()]
    installed.sort(key=_jdk_rank)
    if installed and _jdk_rank(installed[0])[0] < 2:
        return str(installed[0])
    found = shutil.which("java")
    if found:
        home = Path(found).resolve().parent.parent
        if java_executable(home).is_file() and _jdk_rank(home)[0] < 2:
            return str(home)
    return JAVA_HOME


def hadoop_path(path: Path) -> str:
    """Spark/Hadoop path. A Windows drive letter has to be a file URI."""
    resolved = path.resolve()
    if os.name == "nt":
        return "file:///" + resolved.as_posix()
    return resolved.as_posix()


def local_spark_dir(path: Path) -> str:
    """`spark.local.dir` is a Java file path, not a Hadoop URI.

    A Windows path written with forward slashes looks like a URI to Spark,
    so this keeps the native separators.
    """
    return str(path.resolve())

# Published GroupLens MD5 checksums for the ml-32m release.
COURSE_CHECKSUMS = {
    "links.csv": "8f033867bcb4e6be8792b21468b4fa6e",
    "movies.csv": "0df90835c19151f9d819d0822e190797",
    "ratings.csv": "cf12b74f9ad4b94a011f079e26d4270a",
    "tags.csv": "963bf4fa4de6b8901868fddd3eb54567",
}

COURSE_MOVIE_COUNT = 87_585
COURSE_COHORT_SIZE = 16_000

PROFILES = {
    "course": {
        "database": "movie_night",
        "data_dir": ROOT / "ml-32m",
        "cohort_size": COURSE_COHORT_SIZE,
        "verify_checksums": True,
        "expected_movies": COURSE_MOVIE_COUNT,
        "min_clean_ratings": 1_000_000,
        "gem_min_ratings": 50,
        "gem_max_ratings": 499,
        "divisive_min_ratings": 100,
        "tag_min_users": 20,
        "per_genre": 10,
        "scatter_min_ratings": 50,
        "scatter_cap": 1000,
        "serving_cohort_size": 200,
        "min_serving_ratings": 5,
    },
    "smoke": {
        "database": "movie_night_smoke",
        "data_dir": ROOT / "tests" / "fixtures" / "smoke",
        "cohort_size": 4,
        "verify_checksums": False,
        "expected_movies": 20,
        "min_clean_ratings": 1,
        "gem_min_ratings": 1,
        "gem_max_ratings": 3,
        "divisive_min_ratings": 2,
        "tag_min_users": 1,
        "per_genre": 10,
        "scatter_min_ratings": 1,
        "scatter_cap": 1000,
        "serving_cohort_size": 2,
        "min_serving_ratings": 1,
    },
}

EVIDENCE_DIR = ROOT / "reports" / "evidence"
MANIFEST_DIR = ROOT / "reports" / "manifests"
PREFLIGHT_DATABASE = "movie_night_preflight"
SILVER_ROOT = ROOT / "data" / "silver"
GOLD_ROOT = ROOT / "data" / "gold"

# Adjusted rating shrinks every title toward the cohort mean with this prior.
# It is part of the metric definition, so smoke and course use the same value.
# The per-profile gem, divisive, and tag thresholds are the filters that shrink
# for the smoke fixture.
SHRINKAGE_PRIOR = 50

# ALS trains on ratings strictly before this instant and tests the rest.
# Serving refits the same settings on every clean silver rating after that
# comparison, then keeps ten titles for the serving cohort.
ALS_CUTOFF = "2020-01-01T00:00:00Z"
ALS_CUTOFF_EPOCH = 1_577_836_800
ALS_SEED = 610
ALS_RANK = 16
ALS_REG_PARAM = 0.1
ALS_MAX_ITER = 8
ALS_LIST_SIZE = 108
ALS_CANDIDATES = 50

# E6 times these nested shares of the rating cohort at each core count.
# The slices are prestaged; connector setup, publication, and ALS stay outside.
SCALING_FRACTIONS = (0.10, 0.50, 1.00)
SCALING_CORES = (1, 2, 4)
MODELS_ROOT = ROOT / "data" / "models"
SCALING_ROOT = ROOT / "data" / "scaling"
