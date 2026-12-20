"""Catalogue search, browse, similarity, and watchlists for Movie Night."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import streamlit as st

from dashboard.common import (
    catalogue_ready,
    demo_users,
    mongo_error_message,
    open_database,
    profile_selector,
    release_decades,
)
from mongo.loader import save_watchlist
from mongo.queries import (
    browse_decade,
    decade_genre_mix,
    movie_card,
    movies_for_tag,
    search_titles,
    similar_movies,
    watchlist_titles,
)
from config import PROFILES

st.set_page_config(page_title="Movie Night Catalogue", layout="wide")


def main() -> None:
    st.title("Catalogue")
    st.caption(
        "Search, browse, and watchlists read the operational MongoDB collections. "
        "These queries do not use the published chart snapshot. "
        "Choosing a user is a demo control, not a login."
    )
    profile_name = profile_selector()
    profile = PROFILES[profile_name]
    try:
        client, db = open_database(profile["database"])
    except Exception as error:
        st.error(mongo_error_message(error))
        return
    try:
        if not catalogue_ready(db):
            st.info(
                "This database has no movie catalogue. "
                f"Run `python -m project rebuild --profile {profile_name}`."
            )
            return
        user_id = _user_selector(db, profile_name)
        movie_id = _search(db, profile_name)
        _movie(db, movie_id, user_id, profile_name)
        _watchlist(db, user_id)
        _browse(db, profile_name)
    finally:
        client.close()


def _user_selector(db, profile_name: str) -> int:
    users = demo_users(db)
    if not users:
        st.sidebar.info("No user profiles are loaded.")
        return 0
    labels = {
        int(row["_id"]): f"sample rank {int(row['sampleRank'])} · user {int(row['_id'])}"
        for row in users
    }
    default = int(users[0]["_id"])
    key = f"catalogue-user-{profile_name}"
    if key not in st.session_state:
        st.session_state[key] = default
    selected = st.sidebar.selectbox(
        "Demo user",
        options=[int(row["_id"]) for row in users],
        format_func=lambda value: labels[value],
        key=key,
    )
    typed = st.sidebar.number_input(
        "Or type a cohort user id",
        min_value=1,
        step=1,
        value=int(selected),
        key=f"catalogue-user-typed-{profile_name}-{selected}",
    )
    return int(typed)


def _search(db, profile_name: str) -> int | None:
    st.header("Find a movie")
    st.caption(
        "Title search matches the beginning of the normalized title. "
        "It keeps at most 20 results."
    )
    typed_key = f"catalogue-movie-typed-{profile_name}"
    if typed_key not in st.session_state:
        st.session_state[typed_key] = 1
    with st.form(f"title-search-{profile_name}"):
        prefix = st.text_input("Title prefix", placeholder="Toy Story")
        searched = st.form_submit_button("Search")
    if searched:
        try:
            result = search_titles(db, prefix)
        except ValueError as error:
            st.info(str(error))
        else:
            st.session_state[f"catalogue-search-{profile_name}"] = result
            if result["items"]:
                st.session_state[typed_key] = int(result["items"][0]["_id"])
    result = st.session_state.get(f"catalogue-search-{profile_name}")
    if result:
        items = result["items"]
        if not items:
            st.info(f"No titles start with “{result['prefix']}”.")
        else:
            st.dataframe(
                [
                    {
                        "Movie id": int(row["_id"]),
                        "Title": row["title"],
                        "Year": row["releaseYear"],
                    }
                    for row in items
                ],
                hide_index=True,
                width="stretch",
            )
            labels = {
                int(row["_id"]): f"{row['title']} · {int(row['_id'])}" for row in items
            }
            chosen = st.selectbox(
                "Open a search result",
                options=[int(row["_id"]) for row in items],
                format_func=lambda value: labels[value],
                key=f"catalogue-search-choice-{profile_name}",
            )
            applied_key = f"catalogue-search-applied-{profile_name}"
            if st.session_state.get(applied_key) != int(chosen):
                st.session_state[typed_key] = int(chosen)
                st.session_state[applied_key] = int(chosen)
    return int(
        st.number_input(
            "Or open a movie id",
            min_value=1,
            step=1,
            key=typed_key,
        )
    )


def _movie(db, movie_id: int | None, user_id: int, profile_name: str) -> None:
    if movie_id is None:
        return
    card = movie_card(db, int(movie_id))
    st.header("Movie card")
    if not card["found"]:
        st.info(card["message"])
        return
    st.subheader(card["title"])
    if card["releaseYear"] is None:
        st.caption("Release year unknown")
    genres = ", ".join(card["genres"]) if card["genres"] else "no listed genres"
    st.write(f"Movie id {card['movieId']} · {genres}")
    tags = card.get("topTags") or []
    if tags:
        st.dataframe(
            [
                {"Tag": row["tag"], "Applications": row["applications"]}
                for row in tags
            ],
            hide_index=True,
            width="stretch",
        )
    else:
        st.caption("This movie has no stored top tags.")
    if user_id:
        if st.button("Save to watchlist", key=f"save-{profile_name}-{user_id}-{movie_id}"):
            try:
                created = save_watchlist(
                    db,
                    int(user_id),
                    int(movie_id),
                    "user",
                    datetime.now(timezone.utc).replace(microsecond=0),
                )
            except ValueError as error:
                st.error(str(error))
            else:
                if created:
                    st.success(f"Saved {card['title']} for user {user_id}.")
                else:
                    st.info(
                        f"{card['title']} is already on user {user_id}'s watchlist. "
                        "The original save time is unchanged."
                    )
    similar = similar_movies(db, int(movie_id))
    st.subheader("Similar titles by genres and top tags")
    st.caption(
        "This comparison uses shared genres, then shared top tags. "
        "It is separate from the ALS For you list on the homepage."
    )
    if similar.get("message"):
        st.info(similar["message"])
        return
    if not similar["items"]:
        st.info("No similar titles were found for this movie.")
        return
    st.dataframe(
        [
            {
                "Movie id": int(row["_id"]),
                "Title": row["title"],
                "Shared genres": row["sharedGenreCount"],
                "Shared tags": row["sharedTagCount"],
            }
            for row in similar["items"]
        ],
        hide_index=True,
        width="stretch",
    )


def _watchlist(db, user_id: int) -> None:
    st.header("Watchlist")
    st.caption("Newest saves first, up to 25 titles.")
    if not user_id:
        st.info("Choose a cohort user to read a watchlist.")
        return
    result = watchlist_titles(db, int(user_id))
    if not result["found"]:
        st.info(result["message"])
        return
    if not result["items"]:
        st.info(f"User {user_id} has no saved movies.")
        return
    st.dataframe(
        [
            {"Title": row["title"], "Saved at": row["addedAt"]}
            for row in result["items"]
        ],
        hide_index=True,
        width="stretch",
    )


def _browse(db, profile_name: str) -> None:
    st.header("Browse")
    decades = release_decades(db)
    if not decades:
        st.info("No release decades are stored in this catalogue.")
        return
    left, right = st.columns(2)
    with left:
        st.subheader("Decade and year")
        decade = st.selectbox(
            "Release decade",
            options=decades,
            index=decades.index(1990) if 1990 in decades else 0,
            format_func=lambda value: f"{value}s",
            key=f"browse-decade-{profile_name}",
        )
        min_year = st.number_input(
            "Minimum release year",
            min_value=int(decade),
            max_value=int(decade) + 9,
            value=int(decade),
            step=1,
            key=f"browse-year-{profile_name}-{decade}",
        )
        cards = browse_decade(db, int(decade), int(min_year))
        st.caption("Alphabetical cards, up to 25 titles.")
        if not cards:
            st.info("No movies match that decade and minimum year.")
        else:
            st.dataframe(
                [
                    {
                        "Movie id": int(row["_id"]),
                        "Title": row["title"],
                        "Year": row["releaseYear"],
                    }
                    for row in cards
                ],
                hide_index=True,
                width="stretch",
            )
        mix = decade_genre_mix(db, int(decade))
        st.caption(
            f"{mix['movieCount']:,} movies in the {decade}s. "
            f"{mix['missingGenreCount']:,} list no genres. "
            f"{mix['genreCountLabel']}"
        )
        if mix["genreBreakdown"]:
            st.dataframe(
                [
                    {"Genre": row["genre"], "Movies": row["movieCount"]}
                    for row in mix["genreBreakdown"]
                ],
                hide_index=True,
                width="stretch",
            )
    with right:
        st.subheader("Stored top tags")
        st.caption(
            "Tag browse searches the five stored summaries on each movie, "
            "not every historical tag event. It keeps at most 20 titles."
        )
        with st.form(f"tag-browse-{profile_name}"):
            tag = st.text_input("Tag", placeholder="pixar")
            browsed = st.form_submit_button("Browse tag")
        if browsed:
            try:
                tagged = movies_for_tag(db, tag)
            except ValueError as error:
                st.info(str(error))
            else:
                st.session_state[f"catalogue-tag-{profile_name}"] = tagged
        tagged = st.session_state.get(f"catalogue-tag-{profile_name}")
        if tagged:
            if not tagged["items"]:
                st.info(f"No movies store the tag “{tagged['tag']}”.")
            else:
                st.dataframe(
                    [
                        {
                            "Movie id": int(row["_id"]),
                            "Title": row["title"],
                            "Applications": row["applications"],
                        }
                        for row in tagged["items"]
                    ],
                    hide_index=True,
                    width="stretch",
                )


main()
