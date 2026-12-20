"""Before/after index measurements for O2, O3, and O7.

The study copies movies, then starts each scenario from only the mandatory
_id index. The live catalogue indexes are left in place. The copy is
removed after the explains are saved.
"""

from __future__ import annotations

import json
from typing import Any

from bson import json_util
from pymongo.database import Database

from config import EVIDENCE_DIR
from mongo.queries import (
    browse_decade,
    browse_decade_spec,
    movies_for_tag,
    read_demo_inputs,
    search_titles,
    search_titles_spec,
    tag_browse_pipeline,
)

BENCHMARK = "movies_index_benchmark"


def _walk_plan(stage: Any) -> list[str]:
    names: list[str] = []
    if not isinstance(stage, dict):
        return names
    if stage.get("stage"):
        names.append(stage["stage"])
    if "inputStage" in stage:
        names.extend(_walk_plan(stage["inputStage"]))
    for child in stage.get("inputStages") or []:
        names.extend(_walk_plan(child))
    return names


def _later_stage_names(stages: list[dict]) -> list[str]:
    names = []
    for stage in stages:
        if "$cursor" in stage:
            continue
        names.extend(key for key in stage if key.startswith("$"))
    return names


def summarize_explain(explain: dict) -> dict:
    """Pull the counts and plan shape out of a find or aggregate explain."""
    if "executionStats" in explain and "queryPlanner" in explain:
        stats = explain["executionStats"]
        chain = _walk_plan(explain["queryPlanner"].get("winningPlan") or {})
        return {
            "nReturned": stats.get("nReturned"),
            "documentsExamined": stats.get("totalDocsExamined"),
            "keysExamined": stats.get("totalKeysExamined"),
            "milliseconds": stats.get("executionTimeMillis"),
            "winningPlan": " -> ".join(chain),
            "sortStages": [name for name in chain if name == "SORT"],
            "sourceCursor": " -> ".join(chain),
            "laterStages": [],
        }

    stages = explain.get("stages") or []
    cursor = None
    for stage in stages:
        if "$cursor" in stage:
            cursor = stage["$cursor"]
            break
    if cursor is None:
        raise ValueError(f"unrecognized explain shape: {sorted(explain)}")
    stats = cursor.get("executionStats") or {}
    chain = _walk_plan((cursor.get("queryPlanner") or {}).get("winningPlan") or {})
    later = _later_stage_names(stages)
    n_returned = stats.get("nReturned")
    for stage in reversed(stages):
        if isinstance(stage.get("nReturned"), int):
            n_returned = stage["nReturned"]
            break
    return {
        "nReturned": n_returned,
        "documentsExamined": stats.get("totalDocsExamined"),
        "keysExamined": stats.get("totalKeysExamined"),
        "milliseconds": stats.get("executionTimeMillis"),
        "winningPlan": " -> ".join(chain),
        "sortStages": [name for name in chain if name == "SORT"],
        "pipelineSort": "$sort" in later,
        "sourceCursor": " -> ".join(chain),
        "laterStages": later,
    }


def _sort_document(sort_pairs: list[tuple[str, int]]) -> dict:
    return {field: direction for field, direction in sort_pairs}


def _explain(db: Database, command: dict) -> dict:
    return db.command({"explain": command, "verbosity": "executionStats"})


def _only_id_index(collection) -> None:
    for name in list(collection.index_information()):
        if name != "_id_":
            collection.drop_index(name)


def _find_command(spec: dict) -> dict:
    return {
        "find": BENCHMARK,
        "filter": spec["filter"],
        "projection": spec["projection"],
        "sort": _sort_document(spec["sort"]),
        "limit": spec["limit"],
    }


_CASE_INDEXES = {
    "O2": ([("releaseDecade", 1), ("titleSort", 1), ("_id", 1), ("releaseYear", 1)], "candidate_o2"),
    "O3": ([("titleSort", 1), ("_id", 1)], "candidate_o3"),
    "O7": ([("topTags.tag", 1)], "candidate_o7"),
}


def run_index_study(db: Database, profile_name: str) -> dict:
    """Measure O2, O3, and O7 on one copied snapshot."""
    inputs = read_demo_inputs(db)
    print(f"copying movies to {BENCHMARK}", flush=True)
    db.movies.aggregate([{"$match": {}}, {"$out": BENCHMARK}])
    try:
        copied = db[BENCHMARK].count_documents({})
        source = db.movies.count_documents({})
        if copied != source:
            raise ValueError(f"benchmark copy has {copied} documents, movies has {source}")
        cases = {}
        o2 = browse_decade_spec(inputs["decade"], inputs["minYear"])
        cases["O2"] = _measure(
            db,
            "O2",
            _find_command(o2),
            lambda: browse_decade(db, inputs["decade"], inputs["minYear"], BENCHMARK),
        )
        o3 = search_titles_spec(inputs["prefix"])
        cases["O3"] = _measure(
            db,
            "O3",
            _find_command(o3),
            lambda: search_titles(db, inputs["prefix"], BENCHMARK)["items"],
        )
        tag = inputs["tag"]
        cases["O7"] = _measure(
            db,
            "O7",
            {
                "aggregate": BENCHMARK,
                "pipeline": tag_browse_pipeline(tag),
                "cursor": {},
            },
            lambda: movies_for_tag(db, tag, BENCHMARK)["items"],
        )
    finally:
        db[BENCHMARK].drop()

    table = []
    explains = {}
    for story, case in cases.items():
        for phase in ("before", "after"):
            stats = case[phase]
            table.append(
                {
                    "scenario": story,
                    "phase": phase,
                    "nReturned": stats["nReturned"],
                    "documentsExamined": stats["documentsExamined"],
                    "keysExamined": stats["keysExamined"],
                    "milliseconds": stats["milliseconds"],
                    "winningPlan": stats["winningPlan"],
                    "sortStages": stats["sortStages"],
                    "pipelineSort": stats.get("pipelineSort", False),
                    "sourceCursor": stats.get("sourceCursor"),
                    "laterStages": stats.get("laterStages") or [],
                }
            )
        explains[story] = {
            "before": case["beforeExplain"],
            "after": case["afterExplain"],
        }
    o5_index = db.watchlist.index_information().get("serving_user_recent")
    summary = {
        "profile": profile_name,
        "sourceCollection": "movies",
        "benchmarkCollection": BENCHMARK,
        "benchmarkDropped": True,
        "inputs": {
            "O2": {"releaseDecade": inputs["decade"], "minYear": inputs["minYear"]},
            "O3": {"prefix": inputs["prefix"]},
            "O7": {"tag": inputs["tag"]},
        },
        "resultsEqual": {story: case["resultsEqual"] for story, case in cases.items()},
        "indexes": {
            story: case["index"] for story, case in cases.items()
        },
        "o5ServingIndex": o5_index,
        "table": table,
    }
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    explain_dir = EVIDENCE_DIR / "explains"
    explain_dir.mkdir(parents=True, exist_ok=True)
    for story, pair in explains.items():
        for phase, document in pair.items():
            path = explain_dir / f"{profile_name}-{story}-{phase}.json"
            path.write_text(json_util.dumps(document, indent=2) + "\n", encoding="utf-8")
    summary_path = EVIDENCE_DIR / f"{profile_name}-index-study.json"
    summary_path.write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    summary["summaryPath"] = str(summary_path)
    return summary


def _measure(db: Database, story: str, explain_command: dict, run_query) -> dict:
    collection = db[BENCHMARK]
    _only_id_index(collection)
    before_explain = _explain(db, explain_command)
    before_rows = run_query()
    index_name = collection.create_index(_CASE_INDEXES[story][0], name=_CASE_INDEXES[story][1])
    after_explain = _explain(db, explain_command)
    after_rows = run_query()
    if before_rows != after_rows:
        raise ValueError(f"{story} results changed after {index_name} was created")
    return {
        "index": {"name": index_name, "keys": _CASE_INDEXES[story][0]},
        "resultsEqual": True,
        "before": summarize_explain(before_explain),
        "after": summarize_explain(after_explain),
        "beforeExplain": before_explain,
        "afterExplain": after_explain,
    }
