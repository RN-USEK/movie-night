"""Movie Night command line.

Phase 1 loads the operational collections. Phase 2 runs the eight
operational stories and the O2, O3, and O7 index study. Phase 3 builds
silver tables, answers A1–A6, and measures the A3 broadcast join. Phase 4
publishes the gold snapshot and the dashboard reads it. Phase 5 adds ALS
lists and the core-count scaling study.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from config import MONGO_URI, PROFILES
from mongo.index_study import run_index_study
from mongo.loader import connect, load_profile, seed_demo
from mongo.queries import (
    browse_decade,
    collect_stories,
    decade_genre_mix,
    movie_card,
    movies_for_tag,
    save_movie,
    search_titles,
    similar_movies,
    watchlist_titles,
)
from mongo.verify import verify_profile
from spark.als import run_als
from spark.analytics import run_analytics
from spark.broadcast_study import run_broadcast_study
from spark.preflight import preflight
from spark.publish import run_publish
from spark.scaling import run_scaling, run_scaling_worker
from spark.silver import run_silver


def _print(payload: dict) -> None:
    print(json.dumps(payload, indent=2, default=str))


def _database(profile_name: str):
    client = connect(MONGO_URI)
    return client, client[PROFILES[profile_name]["database"]]


def command_preflight(_args: argparse.Namespace) -> None:
    _print(preflight())


def command_rebuild(args: argparse.Namespace) -> None:
    client, database = _database(args.profile)
    try:
        summary = load_profile(database, args.profile, clean=args.clean)
    finally:
        client.close()
    extensions = _extensions(args.extensions)
    if extensions:
        summary["silver"] = run_silver(args.profile)
        summary["analytics"] = run_analytics(args.profile)
        summary["publish"] = run_publish(args.profile)
        if "als" in extensions:
            summary["als"] = run_als(args.profile)
        if "scaling" in extensions:
            summary["scaling"] = run_scaling(args.profile)
    _print(summary)


def command_verify(args: argparse.Namespace) -> None:
    client, database = _database(args.profile)
    try:
        summary = verify_profile(database, args.profile)
    finally:
        client.close()
    rejection = summary["rejection"]["rejection"]
    printable = {
        "database": summary["database"],
        "counts": summary["counts"],
        "validatorRejection": {
            "code": rejection.get("code"),
            "message": rejection.get("message"),
            "evidencePath": summary["rejection"].get("evidencePath"),
        },
    }
    _print(printable)


def command_seed_demo(args: argparse.Namespace) -> None:
    client, database = _database(args.profile)
    try:
        summary = seed_demo(database)
    finally:
        client.close()
    _print(summary)


def command_query(args: argparse.Namespace) -> None:
    client, database = _database(args.profile)
    try:
        if args.story == "O1":
            result = movie_card(database, _required(args.movie_id, "--movie-id"))
        elif args.story == "O2":
            result = browse_decade(
                database,
                _required(args.decade, "--decade"),
                _required(args.min_year, "--min-year"),
            )
        elif args.story == "O3":
            result = search_titles(database, _required(args.prefix, "--prefix"))
        elif args.story == "O4":
            result = similar_movies(database, _required(args.movie_id, "--movie-id"))
        elif args.story == "O5":
            result = watchlist_titles(database, _required(args.user_id, "--user-id"))
        elif args.story == "O6":
            result = decade_genre_mix(database, _required(args.decade, "--decade"))
        elif args.story == "O7":
            result = movies_for_tag(database, _required(args.tag, "--tag"))
        elif args.story == "O8":
            result = save_movie(
                database,
                _required(args.user_id, "--user-id"),
                _required(args.movie_id, "--movie-id"),
            )
        else:
            raise ValueError(f"unknown story {args.story}")
    finally:
        client.close()
    _print(result)


def command_stories(args: argparse.Namespace) -> None:
    client, database = _database(args.profile)
    try:
        summary = collect_stories(database, args.profile)
    finally:
        client.close()
    _print(summary)


def command_index_study(args: argparse.Namespace) -> None:
    client, database = _database(args.profile)
    try:
        summary = run_index_study(database, args.profile)
    finally:
        client.close()
    printable = {
        "profile": summary["profile"],
        "summaryPath": summary["summaryPath"],
        "resultsEqual": summary["resultsEqual"],
        "o5ServingIndex": summary["o5ServingIndex"] is not None,
        "table": summary["table"],
    }
    _print(printable)


def command_silver(args: argparse.Namespace) -> None:
    _print(run_silver(args.profile))


def command_analytics(args: argparse.Namespace) -> None:
    _print(run_analytics(args.profile))


def command_broadcast_study(args: argparse.Namespace) -> None:
    _print(run_broadcast_study(args.profile))


def command_publish(args: argparse.Namespace) -> None:
    _print(run_publish(args.profile))


def command_als(args: argparse.Namespace) -> None:
    _print(run_als(args.profile))


def command_scaling(args: argparse.Namespace) -> None:
    _print(run_scaling(args.profile))


def command_scaling_worker(args: argparse.Namespace) -> None:
    payload = run_scaling_worker(args.profile, args.cores)
    path = args.output
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")


def _extensions(text: str) -> list[str]:
    names = [part.strip() for part in text.split(",") if part.strip()]
    unknown = [name for name in names if name not in {"als", "scaling"}]
    if unknown:
        raise ValueError(f"unknown extensions: {', '.join(unknown)}")
    return names


def _required(value, flag: str):
    if value is None:
        raise ValueError(f"{flag} is required for this story")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="project")
    commands = parser.add_subparsers(dest="command", required=True)

    preflight_command = commands.add_parser("preflight", help="check MongoDB, Java, and the Spark connector")
    preflight_command.set_defaults(func=command_preflight)

    rebuild_command = commands.add_parser("rebuild", help="load movies, the user cohort, and tag summaries")
    rebuild_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    rebuild_command.add_argument(
        "--extensions",
        default="",
        help="comma-separated extras after the load: als, scaling",
    )
    rebuild_command.add_argument(
        "--clean",
        action="store_true",
        help="drop operational collections, including saved watchlist rows, before loading",
    )
    rebuild_command.set_defaults(func=command_rebuild)

    verify_command = commands.add_parser("verify", help="check counts, validators, and a rejected write")
    verify_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    verify_command.set_defaults(func=command_verify)

    seed_command = commands.add_parser("seed-demo", help="insert reproducible demo_seed watchlist rows")
    seed_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    seed_command.set_defaults(func=command_seed_demo)

    query_command = commands.add_parser("query", help="run one operational story, O1 through O8")
    query_command.add_argument("story", choices=[f"O{number}" for number in range(1, 9)])
    query_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    query_command.add_argument("--movie-id", type=int)
    query_command.add_argument("--user-id", type=int)
    query_command.add_argument("--decade", type=int)
    query_command.add_argument("--min-year", type=int)
    query_command.add_argument("--prefix")
    query_command.add_argument("--tag")
    query_command.set_defaults(func=command_query)

    stories_command = commands.add_parser("stories", help="save one sample response for each of O1–O8")
    stories_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    stories_command.set_defaults(func=command_stories)

    index_command = commands.add_parser("index-study", help="measure O2, O3, and O7 before and after their indexes")
    index_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    index_command.set_defaults(func=command_index_study)

    silver_command = commands.add_parser("silver", help="clean ratings and tags and write partitioned silver tables")
    silver_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    silver_command.set_defaults(func=command_silver)

    analytics_command = commands.add_parser("analytics", help="answer A1–A6 from the latest silver run")
    analytics_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    analytics_command.set_defaults(func=command_analytics)

    broadcast_command = commands.add_parser(
        "broadcast-study",
        help="compare A3 with and without broadcasting the movie dimension",
    )
    broadcast_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    broadcast_command.set_defaults(func=command_broadcast_study)

    publish_command = commands.add_parser("publish", help="write the latest gold tables into MongoDB")
    publish_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    publish_command.set_defaults(func=command_publish)

    als_command = commands.add_parser("als", help="evaluate ALS and publish ten-title lists")
    als_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    als_command.set_defaults(func=command_als)

    scaling_command = commands.add_parser("scaling", help="time gold aggregation at 1, 2, and 4 cores")
    scaling_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    scaling_command.set_defaults(func=command_scaling)

    worker_command = commands.add_parser("scaling-worker", help=argparse.SUPPRESS)
    worker_command.add_argument("--profile", required=True, choices=sorted(PROFILES))
    worker_command.add_argument("--cores", required=True, type=int)
    worker_command.add_argument("--output", required=True, type=Path)
    worker_command.set_defaults(func=command_scaling_worker)
    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        args.func(args)
    except ValueError as exc:
        raise SystemExit(f"error: {exc}") from exc


if __name__ == "__main__":
    main()
