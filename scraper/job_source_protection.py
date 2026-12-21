"""Curated job protection for the ATS scraper.

Curated entry-level rows are inserted through the website draft route with
source='curated_entry_level', is_curated=true and a '-curated-' slug marker.
The ATS scraper must never close, patch or reopen those rows. It may only
manage its own rows: source='ats_scraper', or legacy rows with no source,
no owner and the 8 hex character slug suffix this scraper appends.
"""
from __future__ import annotations

import re

MANAGED_RE = re.compile(r"-[0-9a-f]{8}$")
SOURCE_FIELDS = ("source", "external_id", "is_curated")


def is_curated_row(row: dict) -> bool:
    return (
        row.get("is_curated") is True
        or row.get("source") == "curated_entry_level"
        or "-curated-" in (row.get("slug") or "")
    )


def is_managed_row(row: dict) -> bool:
    """True only for rows this scraper may close, patch or reopen."""
    if is_curated_row(row):
        return False
    if row.get("owner_id") is not None:
        return False
    source = row.get("source")
    if source == "ats_scraper":
        return True
    if source is None:
        return bool(MANAGED_RE.search(row.get("slug") or ""))
    return False


def is_missing_source_column_error(error: object) -> bool:
    text = str(error).lower()
    return any(field in text for field in SOURCE_FIELDS) and (
        "column" in text or "schema cache" in text or "pgrst204" in text or "42703" in text
    )


def strip_source_fields(rows: list[dict]) -> list[dict]:
    return [{k: v for k, v in row.items() if k not in SOURCE_FIELDS} for row in rows]
