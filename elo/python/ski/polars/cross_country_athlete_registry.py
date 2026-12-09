"""One athlete registry: exact source IDs, aliases and dated A observations.

Pure lookup/upsert seams only. No accepted-file writes, name-based admission,
network requests, rating calculations or automatic prediction activation.
"""
from __future__ import annotations

import csv
import json
import re
from datetime import date
from pathlib import Path

from cross_country_prediction_sources import A_TIER_FIS_CATEGORIES

IDENTIFIERS = ("fis_competitor_id", "fis_code", "flgr_competitor_id", "canonical_athlete_id", "firstskisport_id")
NATIVE_IDENTIFIERS = ("fis_competitor_id", "flgr_competitor_id", "canonical_athlete_id", "firstskisport_id")
NAMES = ("display_name", "fis_name", "flgr_name")
SEED_FIELDS = ("Name", "Country", "Sex", "Birthday", "A-tier", "FirstrecordedAdate",
               "FirstSkiSportID", "notes", "FIScompetitorID", "FIScode", "FLGRID", "Aliases")
SEED_FIELDS_WITH_LOCAL_ID = (*SEED_FIELDS[:7], "LocalID", *SEED_FIELDS[7:])
SEED_COLUMNS = dict(zip(SEED_FIELDS, (
    "display_name", "country", "sex", "birthday", "has_A", "first_recorded_A_date",
    "canonical_athlete_id", "notes", "fis_competitor_id", "fis_code", "flgr_competitor_id", "other_names")))


def from_seed_row(row):
    """Exact user-facing header adapter; recorded debut is NOT verified first A."""
    explicit_local = set(row) == set(SEED_FIELDS_WITH_LOCAL_ID)
    if not explicit_local and set(row) != set(SEED_FIELDS):
        raise ValueError("unexpected athlete seed columns")
    converted = {target: row[source] for source, target in SEED_COLUMNS.items()}
    if explicit_local:
        converted["firstskisport_id"] = converted["canonical_athlete_id"]
        converted["canonical_athlete_id"] = row["LocalID"]
        converted["_seed_explicit_local_id"] = "1"
    if not converted["display_name"].strip() or not converted["country"].strip():
        raise ValueError("seed requires athlete Name and Country")
    if converted["birthday"]:
        _day(converted["birthday"])
    validate_rows([converted])
    return converted


def seed_view(rows):
    """User-facing CSV dictionaries; never fabricate provider mappings."""
    validate_rows(rows)
    result = []
    seen = set()
    explicit_local = any(row.get("_seed_explicit_local_id") == "1" for row in rows)
    for row in rows:
        if _scope(row)[0] != "CC":
            continue
        key = (row["sex"], row.get("canonical_athlete_id", ""))
        if key[1] and key in seen:
            raise RegistryConflict("ambiguous historical ID in seed export")
        seen.add(key)
        exported = {source: row.get(target, "") for source, target in SEED_COLUMNS.items()}
        if explicit_local:
            exported["FirstSkiSportID"] = row.get("firstskisport_id", row.get("canonical_athlete_id", ""))
            exported["LocalID"] = row.get("canonical_athlete_id", "")
            exported = {field: exported[field] for field in SEED_FIELDS_WITH_LOCAL_ID}
        result.append(exported)
    return result


def _merge_notes(*values):
    # Retain explained/user-reviewed notes as well as new unresolved issues.
    return "\n".join(dict.fromkeys(line for value in values for line in value.splitlines() if line))


class RegistryConflict(ValueError):
    """An exact ID conflict or ambiguous lookup needs human resolution."""


def _day(value: str) -> date:
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError("registry dates must be YYYY-MM-DD")
    return parsed


def _scope(row):
    sector = row.get("sector", "CC")
    if not re.fullmatch(r"[A-Z]{2}", sector) or row.get("sex") not in {"M", "L"}:
        raise ValueError("registry requires explicit sector/sex scope (legacy sector=CC)")
    return sector, row["sex"]


def _aliases(row):
    raw = row.get("other_names", "")
    aliases = json.loads(raw) if raw else []
    if not isinstance(aliases, list) or any(not isinstance(n, str) or not n.strip() for n in aliases):
        raise ValueError("other_names must be a JSON list of nonempty names")
    return aliases


def _keys(row):
    sector, sex = _scope(row)
    return {(sector, sex, field, row[field]) for field in IDENTIFIERS if row.get(field)}


def validate_rows(rows):
    """Validate without rewriting legacy dictionaries or allocating person IDs."""
    seen = {}
    for index, row in enumerate(rows):
        if not isinstance(row, dict) or any(not isinstance(k, str) or not isinstance(v, str) for k, v in row.items()):
            raise ValueError("registry cells must be strings; malformed CSV row")
        _scope(row)
        if not any(row.get(field) for field in NATIVE_IDENTIFIERS):
            raise ValueError("at least one namespaced native/historical ID is required")
        for field in IDENTIFIERS:
            value = row.get(field, "")
            if value and not re.fullmatch(r"-?[0-9]+" if field == "canonical_athlete_id" else r"[0-9]+", value):
                raise ValueError(f"invalid {field}")
        _aliases(row)
        if "has_A" in row and row["has_A"] not in {"", "0", "1"}:
            raise ValueError("has_A must be 0/1 (or blank legacy unknown), not absence certification")
        first = row.get("first_A_date", "")
        if first:
            _day(first)
            if row.get("has_A") != "1":
                raise ValueError("first_A_date requires has_A=1")
        if row.get("first_recorded_A_date"):
            _day(row["first_recorded_A_date"])
            if row.get("has_A") != "1":
                raise ValueError("first recorded A date requires has_A=1")
            if first and row["first_recorded_A_date"] < first:
                raise RegistryConflict("recorded A precedes claimed verified first A date")
        if row.get("last_checked"):
            _day(row["last_checked"])
        for key in _keys(row):
            # Legacy historical IDs may occur on several FIS alias rows. Keep
            # that view byte/row compatible; lookup/upsert must reject ambiguity.
            if key[2] == "canonical_athlete_id":
                continue
            source_key = (key[0], key[1] if key[2] == "firstskisport_id" else "", key[2], key[3])
            if source_key in seen:
                raise RegistryConflict(f"duplicate/conflicting source ID: {key}")
            seen[source_key] = index
    return rows


def load_registry(path: Path):
    if not path.is_file():
        return []
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle, strict=True)
        fields = reader.fieldnames or []
        if not fields or len(fields) != len(set(fields)) or any(not f or f != f.strip() for f in fields):
            raise ValueError("invalid/duplicate registry columns")
        rows = list(reader)
    if "Sex" in fields:
        rows = [from_seed_row(row) for row in rows]
        keys = [(row["sex"], row.get("canonical_athlete_id", "")) for row in rows]
        if len([key for key in keys if key[1]]) != len({key for key in keys if key[1]}):
            raise RegistryConflict("duplicate historical ID in athlete seed")
    return validate_rows(rows)


def canonical_view(rows):
    """Existing XC callers receive only complete historical/FIS bindings."""
    validate_rows(rows)
    return [dict(r) for r in rows if _scope(r)[0] == "CC" and r.get("canonical_athlete_id") and r.get("fis_code")]


def lookup(rows, *, sex, sector="CC", **identifiers):
    """Exact, namespaced ID lookup; never use display names or fuzzy aliases."""
    validate_rows(rows)
    if set(identifiers) - set(IDENTIFIERS) or not any(identifiers.values()):
        raise ValueError("lookup requires known identifier kinds")
    query = dict(identifiers, sex=sex, sector=sector)
    keys = _keys(query)
    for row in rows:
        if _scope(row)[0] == sector and row["sex"] != sex and any(
            field not in {"canonical_athlete_id", "firstskisport_id"} and value and row.get(field) == value
            for field, value in identifiers.items()
        ):
            raise RegistryConflict("source native/code sex conflict")
    matches = [r for r in rows if _keys(r) & keys]
    if len(matches) > 1:
        raise RegistryConflict("identifiers match multiple rows; no automatic merge")
    if not matches:
        return None
    row = matches[0]
    if any(value and row.get(field) and value != row[field] for field, value in identifiers.items()):
        raise RegistryConflict("provided identifier disagrees with existing row")
    return dict(row)


def upsert(rows, incoming):
    """Return a candidate list; preserve aliases and attach later IDs in-place.

    The caller still owns review and persistence. No source label self-approves
    a mapping, and a join spanning two existing rows is always rejected.
    """
    validate_rows(rows)
    incoming = from_seed_row(incoming) if "Sex" in incoming else dict(incoming)
    validate_rows([incoming])
    sector, sex = _scope(incoming)
    ids = {field: incoming[field] for field in IDENTIFIERS if incoming.get(field)}
    current = lookup(rows, sex=sex, sector=sector, **ids)
    if current is None:
        return validate_rows([*(dict(r) for r in rows), dict(incoming)])
    merged = dict(current)
    notes = _merge_notes(current.get("notes", ""), incoming.get("notes", ""))
    aliases = list(dict.fromkeys([*_aliases(current), *_aliases(incoming)]))
    for field in NAMES:
        old, new = current.get(field), incoming.get(field)
        if old and new and old != new and old not in aliases:
            aliases.append(old)
    if current.get("first_A_date") and incoming.get("first_A_date") and current["first_A_date"] != incoming["first_A_date"]:
        raise RegistryConflict("conflicting verified first A dates")
    for field, value in incoming.items():
        if not value or field in {"other_names", "notes"}:
            continue
        if field in {"country", "Country", "Nation", "birthday", "Birthday"} and current.get(field) and current[field] != value:
            pointer = incoming.get("evidence") or incoming.get("binding_evidence") or "caller source pointer not supplied"
            notes = _merge_notes(notes, f"{field}: existing={current[field]!r}; incoming={value!r}; UNRESOLVED; source={pointer}")
            continue
        if field == "first_recorded_A_date" and current.get(field):
            merged[field] = min(current[field], value)
            continue
        if field == "last_checked" and current.get(field) and value < current[field]:
            continue
        if field == "has_A" and current.get(field) == "1":
            continue  # A later partial observation cannot erase a known A start.
        if field in {"evidence", "binding_method"} and current.get(field) and current[field] != value:
            raise RegistryConflict("provenance change requires explicit review, not overwrite")
        merged[field] = value
    if notes or "notes" in current or "notes" in incoming:
        merged["notes"] = notes
    if aliases or "other_names" in current or "other_names" in incoming:
        merged["other_names"] = json.dumps(aliases, ensure_ascii=False, separators=(",", ":"))
    result = [merged if r == current else dict(r) for r in rows]
    return validate_rows(result)


def _observation(observation):
    if set(observation) != {"date", "category", "result", "evidence"} or not observation["evidence"]:
        raise ValueError("dated source observation and evidence pointer required")
    day = _day(observation["date"])
    result = observation["result"]
    raced = isinstance(result, str) and (bool(re.fullmatch(r"[1-9][0-9]*", result)) or result in {"DNF", "DSQ"})
    return day, observation["category"] in A_TIER_FIS_CATEGORIES and raced


def observe_participation(rows, query, observation):
    """Candidate has_A upsert from a dated start; never infer verified first A."""
    day, is_a_start = _observation(observation)
    row = lookup(rows, **query)
    if row is None:
        raise ValueError("unknown athlete; create/resolve the source row first")
    if not is_a_start:
        return [dict(r) for r in rows]
    if row.get("first_A_date") and day < _day(row["first_A_date"]):
        raise RegistryConflict("observed A precedes claimed verified first A")
    row["has_A"] = "1"
    row["first_recorded_A_date"] = min(row.get("first_recorded_A_date") or day.isoformat(), day.isoformat())
    return upsert(rows, row)


def a_role_asof(row, cutoff, observations=()):
    """Current has_A alone never establishes historical eligibility."""
    validate_rows([row])
    day = _day(cutoff)
    first = _day(row["first_A_date"]) if row.get("first_A_date") else None
    recorded = _day(row["first_recorded_A_date"]) if row.get("first_recorded_A_date") else None
    witnessed = bool(recorded and recorded < day)
    for observation in observations:
        observed_day, raced_a = _observation(observation)
        if first and raced_a and observed_day < first:
            raise RegistryConflict("source witness contradicts verified first A date")
        witnessed |= raced_a and observed_day < day
    prior = True if witnessed or (first and first < day) else False if first else None
    return {"observed_A_before_D": prior, "requires_refresh": prior is None,
            "pre_A_qualified": False, "identity_changes_on_A_debut": False}
