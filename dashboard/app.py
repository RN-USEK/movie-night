"""Movie Night home-page charts, read from the active MongoDB gold snapshot."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient

from config import ALS_LIST_SIZE, ALS_RANK, ALS_SEED, MONGO_URI, PROFILES, SHRINKAGE_PRIOR
from dashboard.common import profile_selector
from dashboard.queries import (
    active_state,
    collection_tags,
    decade_counts,
    divisive_titles,
    for_you_list,
    for_you_viewers,
    genre_names,
    hidden_gems,
    monthly_shares,
    popular_titles,
    scatter_points,
)

st.set_page_config(page_title="Movie Night", layout="wide")


def main() -> None:
    st.title("Movie Night")
    profile_name = profile_selector()
    profile = PROFILES[profile_name]
    state = _state(profile["database"])
    if state is None:
        st.info(
            "This database has no published gold snapshot. "
            f"Run `python -m project publish --profile {profile_name}`."
        )
        return
    run_id = state["activeRunId"]
    genres = _genres(profile["database"], run_id)
    if not genres:
        st.info("The active snapshot has no genre rows.")
        return
    default = genres.index("Drama") if "Drama" in genres else 0
    genre = st.sidebar.selectbox("Genre", genres, index=default)
    _header(state, profile_name)
    page = _page(profile["database"], run_id, genre, profile_name)
    left, right = st.columns(2)
    with left:
        _scatter(page["scatter"], genre, profile)
        _gems(page["gems"], genre, profile)
    with right:
        _decades(page["decades"], genre)
        _monthly(page["monthly"], genre)
    spread, tags = st.columns(2)
    with spread:
        _divisive(page["divisive"], profile)
    with tags:
        _tags(page["tags"], genre, profile)
    list_count = int((state.get("counts") or {}).get("gold_for_you", 0))
    _for_you(profile["database"], run_id, profile_name, list_count)


def _header(state: dict, profile_name: str) -> None:
    run_label = _run_label(state["activeRunId"])
    mean = state.get("cohortMean")
    mean_text = f" The cohort mean is {mean:.3f}." if isinstance(mean, float) else ""
    st.caption(
        f"{profile_name} cohort of {int(state['cohortSize']):,} viewers · "
        f"{int(state['ratingEvents']):,} clean ratings · analytical run {run_label}. "
        f"Adjusted rating pulls a title toward the cohort mean with a prior of {SHRINKAGE_PRIOR}."
        f"{mean_text} "
        "Counts are rating events. A release decade is when the movie came out, not when someone rated it."
    )


def _scatter(result: dict, genre: str, profile: dict) -> None:
    rows = result["rows"]
    minimum = int(profile["scatter_min_ratings"])
    cap = int(profile["scatter_cap"])
    if not rows:
        st.info(f"No {genre} titles have at least {minimum} ratings.")
        return
    leader = rows[0]
    st.subheader(f"{leader['title']} has the most {genre} ratings in this view")
    figure = go.Figure(
        go.Scatter(
            x=[row["ratingCount"] for row in rows],
            y=[row["adjustedRating"] for row in rows],
            mode="markers",
            customdata=[
                [row["title"], row["ratingCount"], row["meanRating"]] for row in rows
            ],
            hovertemplate=(
                "%{customdata[0]}<br>Ratings: %{customdata[1]:,}"
                "<br>Adjusted rating: %{y:.3f}<br>Mean rating: %{customdata[2]:.3f}"
                "<extra></extra>"
            ),
            marker={"size": 9, "color": "#2a6f97"},
        )
    )
    figure.update_layout(
        xaxis_title="Number of ratings",
        yaxis_title="Adjusted rating",
        margin={"l": 40, "r": 20, "t": 20, "b": 40},
        height=420,
    )
    st.plotly_chart(figure, width="stretch")
    if result["capped"]:
        st.caption(
            f"Capped at {cap:,} of the {result['total']:,} {genre} titles with at least {minimum} ratings, "
            "keeping the most-rated ones."
        )
    else:
        title_word = "title" if len(rows) == 1 else "titles"
        rating_word = "rating" if minimum == 1 else "ratings"
        st.caption(
            f"{len(rows):,} {genre} {title_word} with at least {minimum} {rating_word}."
        )


def _gems(rows: list[dict], genre: str, profile: dict) -> None:
    low = int(profile["gem_min_ratings"])
    high = int(profile["gem_max_ratings"])
    if not rows:
        st.info(f"No {genre} titles have between {low} and {high} ratings.")
        return
    leader = rows[0]
    st.subheader(f"{leader['title']} leads the {genre} hidden-gem list")
    ordered = list(reversed(rows))
    figure = go.Figure(
        go.Bar(
            x=[row["adjustedRating"] for row in ordered],
            y=[row["title"] for row in ordered],
            orientation="h",
            customdata=[row["ratingCount"] for row in ordered],
            hovertemplate="%{y}<br>Adjusted rating: %{x:.3f}<br>Ratings: %{customdata:,}<extra></extra>",
            marker_color="#bc6c25",
        )
    )
    figure.update_layout(
        xaxis_title="Adjusted rating",
        xaxis_range=[0, 5],
        yaxis_title="",
        margin={"l": 40, "r": 20, "t": 20, "b": 40},
        height=420,
    )
    st.plotly_chart(figure, width="stretch")
    st.caption(
        f"Top {len(rows)} by adjusted rating among {genre} titles with {low}–{high} ratings. "
        "Equal scores break toward the smaller movie id. The axis starts at zero."
    )


def _decades(rows: list[dict], genre: str) -> None:
    if not rows:
        st.info(f"No {genre} ratings fall in a known release decade.")
        return
    leader = max(rows, key=lambda row: (row["ratingCount"], -row["releaseDecade"]))
    st.subheader(f"The {int(leader['releaseDecade'])}s draw the most {genre} ratings")
    figure = go.Figure(
        go.Bar(
            x=[f"{int(row['releaseDecade'])}s" for row in rows],
            y=[row["ratingCount"] for row in rows],
            customdata=[[row["movieCount"], row["meanRating"]] for row in rows],
            hovertemplate=(
                "%{x}<br>Ratings: %{y:,}<br>Movies: %{customdata[0]:,}"
                "<br>Mean rating: %{customdata[1]:.3f}<extra></extra>"
            ),
            marker_color="#2a6f97",
        )
    )
    figure.update_layout(
        xaxis_title="Release decade",
        yaxis_title="Ratings",
        yaxis_rangemode="tozero",
        margin={"l": 40, "r": 20, "t": 20, "b": 40},
        height=420,
    )
    st.plotly_chart(figure, width="stretch")
    st.caption("Each bar counts rating events for movies released in that decade.")


def _monthly(rows: list[dict], genre: str) -> None:
    if not rows:
        st.info(f"No monthly rating activity is stored for {genre}.")
        return
    interior = [row for row in rows if not row["partialMonth"]]
    peak = max(interior or rows, key=lambda row: (row["ratingShare"], row["allRatingCount"]))
    # A zero interior share means the genre only appears in a boundary month.
    if peak["ratingShare"] <= 0:
        richer = max(rows, key=lambda row: (row["ratingShare"], row["allRatingCount"]))
        if richer["ratingShare"] > peak["ratingShare"]:
            peak = richer
    share = float(peak["ratingShare"])
    boundary = " (a partial boundary month)" if peak["partialMonth"] else ""
    st.subheader(
        f"In {peak['ratingMonth']}, {genre} accounts for {share:.1%} of rating events{boundary}"
    )
    figure = go.Figure(
        go.Scatter(
            x=[row["ratingMonth"] for row in rows],
            y=[row["ratingShare"] for row in rows],
            mode="lines+markers",
            customdata=[
                [row["genreRatingCount"], row["allRatingCount"], "yes" if row["partialMonth"] else "no"]
                for row in rows
            ],
            marker={
                "color": ["#bc6c25" if row["partialMonth"] else "#2a6f97" for row in rows],
                "size": 6,
            },
            line={"color": "#2a6f97"},
            hovertemplate=(
                "%{x}<br>Share: %{y:.1%}<br>Genre ratings: %{customdata[0]:,}"
                "<br>All ratings that month: %{customdata[1]:,}"
                "<br>Partial boundary month: %{customdata[2]}<extra></extra>"
            ),
        )
    )
    figure.update_layout(
        xaxis_title="Month the rating was given",
        yaxis_title="Share of rating events",
        yaxis_tickformat=".0%",
        yaxis_rangemode="tozero",
        margin={"l": 40, "r": 20, "t": 20, "b": 40},
        height=420,
    )
    st.plotly_chart(figure, width="stretch")
    st.caption(
        "The denominator is every cohort rating that month, before genres are expanded. "
        "A movie with several genres counts in each one, so shares can pass 100%. "
        "Orange markers are the first and last months in the extract. Months with no ratings are omitted."
    )


def _divisive(rows: list[dict], profile: dict) -> None:
    minimum = int(profile["divisive_min_ratings"])
    if not rows:
        st.info("No divisive titles are stored for this snapshot.")
        return
    leader = rows[0]
    st.subheader(f"{leader['title']} has the widest rating spread")
    ordered = list(reversed(rows))
    figure = go.Figure(
        go.Bar(
            x=[row["iqr"] for row in ordered],
            y=[row["title"] for row in ordered],
            orientation="h",
            customdata=[
                [row["ratingCount"], row["median"], row["p25"], row["p75"]]
                for row in ordered
            ],
            hovertemplate=(
                "%{y}<br>Interquartile range: %{x:.3f}"
                "<br>Ratings: %{customdata[0]:,}"
                "<br>Median: %{customdata[1]:.3f}"
                "<br>Middle half: %{customdata[2]:.3f} to %{customdata[3]:.3f}"
                "<extra></extra>"
            ),
            marker_color="#9b2226",
        )
    )
    figure.update_layout(
        xaxis_title="Interquartile range",
        xaxis_rangemode="tozero",
        yaxis_title="",
        margin={"l": 40, "r": 20, "t": 20, "b": 40},
        height=420,
    )
    st.plotly_chart(figure, width="stretch")
    st.caption(
        f"Top {len(rows)} by the spread of the middle half of ratings, among titles with at least "
        f"{minimum} ratings. The range is the 75th percentile minus the 25th. "
        "Ties break toward the higher rating count, then the smaller movie id."
    )


def _tags(rows: list[dict], genre: str, profile: dict) -> None:
    minimum = int(profile["tag_min_users"])
    if not rows:
        st.info(f"No {genre} tags are stored for this snapshot.")
        return
    leader = rows[0]
    st.subheader(f"“{leader['tag']}” is the leading {genre} collection tag")
    ordered = list(reversed(rows))
    figure = go.Figure(
        go.Bar(
            x=[row["distinctTaggers"] for row in ordered],
            y=[row["tag"] for row in ordered],
            orientation="h",
            customdata=[row["applications"] for row in ordered],
            hovertemplate=(
                "%{y}<br>Distinct taggers: %{x:,}"
                "<br>Applications: %{customdata:,}<extra></extra>"
            ),
            marker_color="#2a6f97",
        )
    )
    figure.update_layout(
        xaxis_title="Distinct taggers",
        xaxis_rangemode="tozero",
        yaxis_title="",
        margin={"l": 40, "r": 20, "t": 20, "b": 40},
        height=420,
    )
    st.plotly_chart(figure, width="stretch")
    tagger_word = "tagger" if minimum == 1 else "taggers"
    st.caption(
        f"Top {len(rows)} {genre} tags with at least {minimum} distinct {tagger_word}. "
        "Counts include viewers outside the rating cohort. "
        "A tag that only repeats the genre name is kept when it clears that floor."
    )


def _for_you(database: str, run_id: str, profile_name: str, list_count: int) -> None:
    st.header("For you")
    st.caption(
        f"Personalized lists use ALS rank {ALS_RANK} with seed {ALS_SEED}. "
        f"Each published viewer gets {ALS_LIST_SIZE} titles. "
        "A viewer without a list sees the most-rated titles in this snapshot."
    )
    viewers = _viewers(database, run_id, list_count)
    if not viewers:
        st.info(
            "No personalized lists are published for this snapshot. "
            f"Run `python -m project als --profile {profile_name}`."
        )
    labels = {None: "A viewer without a published list"}
    for row in viewers:
        labels[int(row["userId"])] = f"sample rank {int(row['sampleRank'])} · user {int(row['userId'])}"
    choice = st.sidebar.selectbox(
        "Viewer",
        options=[None, *[int(row["userId"]) for row in viewers]],
        format_func=lambda value: labels[value],
        key=f"viewer-{profile_name}-{run_id}",
    )
    if choice is None:
        rows = _popular(database, run_id)
        st.subheader("Popular titles for a viewer without a published list")
        if not rows:
            st.info("The snapshot has no movie scores to fall back on.")
            return
        st.dataframe(
            [
                {
                    "Rank": index,
                    "Title": row["title"],
                    "Source": "Popular fallback",
                    "Ratings": row["ratingCount"],
                }
                for index, row in enumerate(rows, start=1)
            ],
            hide_index=True,
            width="stretch",
        )
        return
    document = _list(database, run_id, choice)
    if document is None:
        st.info("That viewer has no stored list in the active snapshot.")
        return
    leader = document["items"][0]["title"]
    st.subheader(f"{leader} is first for user {choice}")
    st.dataframe(
        [
            {
                "Rank": item["rank"],
                "Title": item["title"],
                "Source": "ALS" if item["method"] == "als" else "Popular fallback",
                "Score": None if item.get("score") is None else round(float(item["score"]), 3),
            }
            for item in document["items"]
        ],
        hide_index=True,
        width="stretch",
    )
    st.caption(
        "ALS scores are predicted ratings. Popular fallback fills a list that would otherwise "
        "be shorter than ten, and those rows have no model score. Rated titles are left out."
    )


@st.cache_data(show_spinner=False)
def _viewers(database: str, run_id: str, list_count: int) -> list[dict]:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        return for_you_viewers(client[database], run_id)
    finally:
        client.close()


@st.cache_data(show_spinner=False)
def _list(database: str, run_id: str, user_id: int) -> dict | None:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        return for_you_list(client[database], run_id, user_id)
    finally:
        client.close()


@st.cache_data(show_spinner=False)
def _popular(database: str, run_id: str) -> list[dict]:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        return popular_titles(client[database], run_id, ALS_LIST_SIZE)
    finally:
        client.close()


def _state(database: str) -> dict | None:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        document = active_state(client[database])
    finally:
        client.close()
    if document is None:
        return None
    document["publishedAt"] = document["publishedAt"].isoformat()
    return document


@st.cache_data(show_spinner=False)
def _genres(database: str, run_id: str) -> list[str]:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        return genre_names(client[database], run_id)
    finally:
        client.close()


@st.cache_data(show_spinner=False)
def _page(database: str, run_id: str, genre: str, profile_name: str) -> dict:
    profile = PROFILES[profile_name]
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        db = client[database]
        return {
            "scatter": scatter_points(
                db,
                run_id,
                genre,
                int(profile["scatter_min_ratings"]),
                int(profile["scatter_cap"]),
            ),
            "gems": hidden_gems(
                db,
                run_id,
                genre,
                int(profile["gem_min_ratings"]),
                int(profile["gem_max_ratings"]),
                int(profile["per_genre"]),
            ),
            "decades": decade_counts(db, run_id, genre),
            "monthly": monthly_shares(db, run_id, genre),
            "divisive": divisive_titles(db, run_id, int(profile["per_genre"])),
            "tags": collection_tags(db, run_id, genre, int(profile["per_genre"])),
        }
    finally:
        client.close()


def _run_label(run_id: str) -> str:
    try:
        stamp = datetime.strptime(run_id, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return run_id
    return stamp.strftime("%d %b %Y %H:%M UTC")


main()
