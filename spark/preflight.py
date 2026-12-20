"""Confirm the local toolchain and a real connector read and write."""

from __future__ import annotations

import os
import platform
import re
import shutil
import subprocess
from pathlib import Path

from pymongo import MongoClient

from config import JAVA_HOME, MONGO_URI, PREFLIGHT_DATABASE, SPARK_CONNECTOR, java_executable, resolve_java_home
from mongo.loader import connect
from spark.session import build_session, configure_process_env


def _java_version() -> str:
    java_home = resolve_java_home()
    java_bin = str(java_executable(java_home))
    completed = subprocess.run(
        [java_bin, "-version"],
        check=False,
        capture_output=True,
        text=True,
    )
    text = (completed.stderr or completed.stdout).strip()
    if completed.returncode != 0 or not text:
        raise RuntimeError(f"java -version failed: {text}")
    return text.splitlines()[0]


def _docker_mongo() -> str:
    completed = subprocess.run(
        ["docker", "ps", "--filter", "name=movie-night-mongo", "--format", "{{.Status}}"],
        check=False,
        capture_output=True,
        text=True,
    )
    status = completed.stdout.strip()
    if completed.returncode != 0 or not status:
        raise RuntimeError(
            "movie-night-mongo is not running. Start it with: docker compose up -d mongo"
        )
    return status


def preflight() -> dict:
    configure_process_env()
    usage = shutil.disk_usage(Path.cwd())
    free_gb = usage.free / (1024**3)
    if free_gb < 5:
        raise RuntimeError(f"only {free_gb:.1f} GB free; need at least 5 GB")
    java_version = _java_version()
    major_match = re.search(r'version "(\d+)', java_version)
    java_major = int(major_match.group(1)) if major_match else 0
    if java_major not in (17, 21):
        raise RuntimeError(f"expected Java 17 or 21, found: {java_version}")
    docker_status = _docker_mongo()

    client = connect()
    try:
        ping = client.admin.command("ping")
    finally:
        client.close()
    if ping.get("ok") != 1.0:
        raise RuntimeError(f"MongoDB ping failed: {ping}")

    spark = build_session("movie-night-preflight")
    spark_version = spark.version
    collection_name = "roundtrip"
    try:
        frame = spark.createDataFrame([{"probe": 1, "label": "connector"}])
        (
            frame.write.format("mongodb")
            .mode("overwrite")
            .option("connection.uri", MONGO_URI)
            .option("database", PREFLIGHT_DATABASE)
            .option("collection", collection_name)
            .save()
        )
        loaded = (
            spark.read.format("mongodb")
            .option("connection.uri", MONGO_URI)
            .option("database", PREFLIGHT_DATABASE)
            .option("collection", collection_name)
            .load()
        )
        rows = loaded.select("probe", "label").collect()
    finally:
        spark.stop()
        cleanup = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        cleanup.drop_database(PREFLIGHT_DATABASE)
        cleanup.close()

    if len(rows) != 1 or rows[0]["probe"] != 1 or rows[0]["label"] != "connector":
        raise RuntimeError(f"connector round-trip returned {rows}")

    return {
        "python": platform.python_version(),
        "executable": os.environ["PYSPARK_PYTHON"],
        "java": java_version,
        "javaHome": os.environ.get("JAVA_HOME", JAVA_HOME),
        "docker": docker_status,
        "freeGb": round(free_gb, 1),
        "mongoPing": ping.get("ok"),
        "connector": SPARK_CONNECTOR,
        "roundTripRows": len(rows),
        "spark": spark_version,
    }
