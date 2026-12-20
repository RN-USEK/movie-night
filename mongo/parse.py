"""Movie and tag parsing shared by the loader.

Operational tag summaries count source applications after text
normalization. They are not the distinct-tagger counts used later by Q6.
"""

import re
import unicodedata
from collections import Counter

from config import MAX_RELEASE_YEAR, MIN_RELEASE_YEAR

NO_GENRES = "(no genres listed)"
TRAILING_YEAR = re.compile(r"\((\d{4})\)\s*$")
WHITESPACE = re.compile(r"\s+")


def title_sort_key(title: str) -> str:
    """Unicode-normalize and casefold the display title, year suffix included."""
    return unicodedata.normalize("NFC", title).casefold()


def parse_release_year(title: str) -> int | None:
    """Return a trailing (YYYY) year, or None when the title has no single year.

    Titles are matched after trailing whitespace is ignored, so a catalogue
    value such as "Babe Ruth Story, The (1948) " still yields 1948. A range
    such as "(2006–2007)" is not a single year and stays unknown.
    """
    match = TRAILING_YEAR.search(title)
    if match is None:
        return None
    year = int(match.group(1))
    if year < MIN_RELEASE_YEAR or year > MAX_RELEASE_YEAR:
        return None
    return year


def release_decade(year: int | None) -> int | None:
    if year is None:
        return None
    return (year // 10) * 10


def parse_genres(raw: str) -> list[str]:
    """Split pipe-delimited genres, drop the empty-list token, and dedupe."""
    if raw is None:
        return []
    text = raw.strip()
    if text == "" or text == NO_GENRES:
        return []
    genres: list[str] = []
    for part in text.split("|"):
        genre = part.strip()
        if genre == "" or genre == NO_GENRES or genre in genres:
            continue
        genres.append(genre)
    return genres


def normalize_tag(raw: str | None) -> str | None:
    """Trim, collapse whitespace, and casefold. Blank tags are discarded."""
    if raw is None:
        return None
    text = unicodedata.normalize("NFC", raw).strip()
    text = WHITESPACE.sub(" ", text).casefold()
    if text == "":
        return None
    return text


def top_tags(counts: Counter[str], limit: int = 5) -> list[dict]:
    """Keep the most frequent tags. Equal counts break toward the tag text."""
    ranked = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    return [{"tag": tag, "applications": count} for tag, count in ranked[:limit]]
