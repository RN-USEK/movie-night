"""Shared Streamlit controls for the homepage and the catalogue page."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import streamlit as st
from pymongo import MongoClient
from pymongo.database import Database
from pymongo.errors import PyMongoError

from config import MONGO_URI, PROFILES


def profile_selector() -> str:
    """Keep the course/smoke choice when the sidebar page changes."""
    options = ["course", "smoke"]
    if st.session_state.get("profile_name") not in options:
        st.session_state.profile_name = "course"
    selected = st.sidebar.selectbox(
        "Database",
        options=options,
        index=options.index(st.session_state.profile_name),
        format_func=lambda name: f"{name} · {PROFILES[name]['database']}",
    )
    st.session_state.profile_name = selected
    return selected


def open_database(database_name: str) -> tuple[MongoClient, Database]:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")
    return client, client[database_name]


def catalogue_ready(db: Database) -> bool:
    return db.movies.find_one({}, {"_id": 1}) is not None


def demo_users(db: Database, limit: int = 8) -> list[dict]:
    """A short sample-rank list for the catalogue demo control."""
    return list(
        db.user_profiles.find({}, {"_id": 1, "sampleRank": 1})
        .sort("sampleRank", 1)
        .limit(int(limit))
    )


def release_decades(db: Database) -> list[int]:
    decades = db.movies.distinct("releaseDecade")
    return sorted(int(value) for value in decades if value is not None)


def mongo_error_message(error: Exception) -> str:
    if isinstance(error, PyMongoError):
        return (
            "MongoDB is not reachable on 127.0.0.1:27017. "
            "Start the movie-night-mongo container, then reload this page."
        )
    return str(error)
