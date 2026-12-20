"""Local Spark session aimed at the MongoDB connector."""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

from config import (
    MONGO_URI,
    SPARK_CONNECTOR,
    SPARK_MASTER,
    hadoop_path,
    java_executable,
    local_spark_dir,
    resolve_java_home,
    scratch_dir,
)


def configure_process_env() -> None:
    home = resolve_java_home()
    os.environ["JAVA_HOME"] = home
    java_bin = str(java_executable(home).parent)
    path = os.environ.get("PATH", "")
    if java_bin.lower() not in path.lower().split(os.pathsep):
        os.environ["PATH"] = java_bin + os.pathsep + path
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    _configure_hadoop_home()
    _windows_java_launcher()


def _configure_hadoop_home() -> None:
    """Spark on Windows shells out to winutils.exe for local directory permissions."""
    if os.name != "nt":
        return
    current = os.environ.get("HADOOP_HOME", "").strip()
    if current and (Path(current) / "bin" / "winutils.exe").is_file():
        _prepend_path(Path(current) / "bin")
        return
    bundled = Path.home() / ".movie-night" / "hadoop"
    if (bundled / "bin" / "winutils.exe").is_file():
        os.environ["HADOOP_HOME"] = str(bundled)
        _prepend_path(bundled / "bin")


def _prepend_path(directory: Path) -> None:
    entry = str(directory)
    path = os.environ.get("PATH", "")
    if entry.lower() not in path.lower().split(os.pathsep):
        os.environ["PATH"] = entry + os.pathsep + path


def _windows_java_launcher() -> None:
    """PySpark starts `JAVA_HOME/bin/java`. Windows only runs that path when the file exists.

    The JDK ships `java.exe`. Copy it to `java` so the launcher path resolves.
    """
    if os.name != "nt":
        return
    java_exe = java_executable(os.environ.get("JAVA_HOME", ""))
    plain = java_exe.with_name("java")
    if not java_exe.is_file() or plain.exists():
        return
    shutil.copy2(java_exe, plain)


def build_session(
    app_name: str = "movie-night",
    configs: dict | None = None,
    fresh: bool = False,
):
    """Start the local session. `fresh` drops an existing one so new configs apply."""
    configure_process_env()
    from pyspark.sql import SparkSession

    if fresh:
        active = SparkSession.getActiveSession()
        if active is not None:
            active.stop()
    local_dir = scratch_dir("spark-local")
    warehouse = scratch_dir("warehouse")
    local_dir.mkdir(parents=True, exist_ok=True)
    warehouse.mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", SPARK_MASTER))
        .config("spark.jars.packages", SPARK_CONNECTOR)
        .config("spark.mongodb.read.connection.uri", MONGO_URI)
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.memory", "10g")
        .config("spark.driver.extraJavaOptions", "-XX:+UseParallelGC")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.local.dir", local_spark_dir(local_dir))
        .config("spark.sql.warehouse.dir", hadoop_path(warehouse))
    )
    # Derby writes its database into the working directory. A space in that
    # path (this checkout is under "Big Data") makes the Windows JVM fail.
    if os.name == "nt":
        builder = builder.config("spark.sql.catalogImplementation", "in-memory")
    for key, value in (configs or {}).items():
        builder = builder.config(key, str(value))
    return builder.getOrCreate()
