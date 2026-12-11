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
    if not converted["display_name"].strip() or (not converted["country"].strip() and not _provider_only(converted)):
        raise ValueError("seed requires Name and Country (Country may be unknown for provider-only records)")
    if not converted["country"].strip() and (converted.get("has_A") != "0"
            or converted.get("first_recorded_A_date") or converted.get("first_A_date")):
        raise ValueError("unknown-country provider record requires A0 and no A dates")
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


def _provider_only(row):
    return (not row.get("canonical_athlete_id") and not row.get("firstskisport_id")
            and bool(row.get("fis_competitor_id") or row.get("flgr_competitor_id")))


def _scope(row):
    sector = row.get("sector", "CC")
    sex = row.get("sex")
    unknown_provider = sex == "" and _provider_only(row)
    if not re.fullmatch(r"[A-Z]{2}", sector) or (sex not in {"M", "L"} and not unknown_provider):
        raise ValueError("registry requires explicit sector/sex; unknown sex only for provider-native records")
    return sector, sex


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
        if row.get("sex") == "" and (row.get("has_A") != "0"
                or row.get("first_A_date") or row.get("first_recorded_A_date")):
            raise ValueError("unknown-sex provider record requires A0 and no A dates")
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
    result = []
    for row in rows:
        if _scope(row)[0] != "CC" or not row.get("canonical_athlete_id") or not row.get("fis_code"):
            continue
        canonical = resolve_local_id(row["canonical_athlete_id"], sex=row["sex"], sector=_scope(row)[0])
        if canonical != row["canonical_athlete_id"]:
            target = lookup(rows, sex=row["sex"], sector=_scope(row)[0], canonical_athlete_id=canonical)
            if target is None:
                raise RegistryConflict("reviewed local alias target missing from registry")
            if any(row.get(f) and target.get(f) and row[f] != target[f]
                   for f in ("fis_competitor_id", "fis_code", "flgr_competitor_id")):
                raise RegistryConflict("local alias disagrees with provider identity")
            continue
        result.append(dict(row))
    return result


# Reviewed local aliases retain the original CSV/history rows. These are local
# identity decisions, never a provider-ID or name-derived inference.
LOCAL_ID_ALIASES = (
    dict(sector="CC", sex="M", legacy_local_id="18928", canonical_local_id="12652",
         evidence="audit/xc-duplicate-id-investigation-20261210/user-confirmed-duplicates.json#M18928"),
    dict(sector="CC", sex="L", legacy_local_id="-201564", canonical_local_id="3467",
         evidence="audit/xc-duplicate-id-investigation-20261210/user-confirmed-duplicates.json#L-201564"),
    dict(sector="CC", sex="M", legacy_local_id="460", canonical_local_id="314",
         evidence="audit/xc-results-first-seasons2001-2010-20261210/user-priority-five-decisions.json#case82"),
    dict(sector="CC", sex="L", legacy_local_id="1654", canonical_local_id="1876",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#D1"),
    dict(sector="CC", sex="L", legacy_local_id="1957", canonical_local_id="6748",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#D2"),
    dict(sector="CC", sex="L", legacy_local_id="3468", canonical_local_id="3675046",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#D3"),
    dict(sector="CC", sex="L", legacy_local_id="687", canonical_local_id="5015",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#D4"),
    dict(sector="CC", sex="M", legacy_local_id="720", canonical_local_id="565",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#D5"),
    dict(sector="CC", sex="M", legacy_local_id="401", canonical_local_id="286",
         evidence="audit/xc-registry-cached-triage-20261211/user-confirmed-four.json#case2"),
)



# User-reviewed provider history, not a numeric-code or nationality inference.
# Each exact source pair retains its own witness; the CSV holds one primary pair.
FIS_SOURCE_ALIASES = (
    dict(sector="CC", sex="M", fis_competitor_id="211475", fis_code="3420468",
         canonical_athlete_id="100", primary_competitor_id="211475", primary_code="3250038",
         evidence="audit/xc-results-first-ten-seasons-20261210/user-confirmed-snorri-profiles.json#race17509"),
    dict(sector="CC", sex="M", fis_competitor_id="110464", fis_code="3420468",
         canonical_athlete_id="100", primary_competitor_id="211475", primary_code="3250038",
         evidence="audit/xc-results-first-ten-seasons-20261210/user-confirmed-snorri-profiles.json#race19174"),
    dict(sector="CC", sex="M", fis_competitor_id="211475", fis_code="3250038",
         canonical_athlete_id="100", primary_competitor_id="211475", primary_code="3250038",
         evidence="audit/xc-results-first-ten-seasons-20261210/user-confirmed-snorri-profiles.json#primary_own_profile"),
    # Scalar primary is the retained classified identifier with explicit1977
    # Year; no claim about a current provider-preferred profile or change date.
    dict(sector="CC", sex="L", fis_competitor_id="151417", fis_code="3665018",
         canonical_athlete_id="1299", primary_competitor_id="151417", primary_code="3665018",
         evidence="audit/xc-results-first-seasons2001-2010-20261210/user-priority-five-decisions.json#case67; race7957 sha256:9a832c7e2b8a25cd72b4c8eb127d38c511d2fce4b5593f7a632e61e3ea7640b1"),
    dict(sector="CC", sex="L", fis_competitor_id="109430", fis_code="3665018",
         canonical_athlete_id="1299", primary_competitor_id="151417", primary_code="3665018",
         evidence="audit/xc-results-first-seasons2001-2010-20261210/user-priority-five-decisions.json#case66; teamrace8950 sha256:6d2941f31123cb016a85a84025f0dbebaeec45a011f2ef2cad2d586d974a67b6"),
    dict(sector="CC", sex="M", fis_competitor_id="66214", fis_code="1192906",
         canonical_athlete_id="3803", primary_competitor_id="64237", primary_code="1212694",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#case17"),
    dict(sector="CC", sex="M", fis_competitor_id="64237", fis_code="1212694",
         canonical_athlete_id="3803", primary_competitor_id="64237", primary_code="1212694",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#case17-primary"),
    dict(sector="CC", sex="M", fis_competitor_id="55138", fis_code="1282825",
         canonical_athlete_id="565", primary_competitor_id="55138", primary_code="3180010",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#D5-historical"),
    dict(sector="CC", sex="M", fis_competitor_id="55138", fis_code="3180010",
         canonical_athlete_id="565", primary_competitor_id="55138", primary_code="3180010",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#D5-primary"),
    dict(sector="CC", sex="M", fis_competitor_id="58047", fis_code="1250233",
         canonical_athlete_id="6290", primary_competitor_id="58046", primary_code="1194361",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#case15"),
    dict(sector="CC", sex="M", fis_competitor_id="58046", fis_code="1194361",
         canonical_athlete_id="6290", primary_competitor_id="58046", primary_code="1194361",
         evidence="audit/xc-registry-fast-index-20261211/user-confirmed-decisions/user-decisions.json#case15-primary"),
    dict(sector="CC", sex="M", fis_competitor_id="38", fis_code="1149547",
         canonical_athlete_id="6438", primary_competitor_id="38", primary_code="1149547",
         evidence="audit/xc-registry-cached-triage-20261211/user-confirmed-four.json#case1-primary-selection"),
    dict(sector="CC", sex="M", fis_competitor_id="1801", fis_code="1213664",
         canonical_athlete_id="6438", primary_competitor_id="38", primary_code="1149547",
         evidence="audit/xc-registry-cached-triage-20261211/user-confirmed-four.json#case1-source-profile"),
)


def _fis_source_binding(rows, identifiers, *, sex, sector, source_aliases=None):
    aliases = FIS_SOURCE_ALIASES if source_aliases is None else source_aliases
    index = {}
    fields = {"sector", "sex", "fis_competitor_id", "fis_code", "canonical_athlete_id",
              "primary_competitor_id", "primary_code", "evidence"}
    for alias in aliases:
        if set(alias) != fields or not alias["evidence"]:
            raise RegistryConflict("source alias requires exact fields and reviewed evidence")
        _scope(alias)
        for field in fields - {"sector", "sex", "evidence"}:
            if not isinstance(alias[field], str) or not re.fullmatch(
                    r"-?[0-9]+" if field == "canonical_athlete_id" else r"[0-9]+", alias[field]):
                raise RegistryConflict("invalid reviewed source alias identifier")
        person = (alias["sector"], alias["sex"], alias["canonical_athlete_id"])
        for field in ("fis_competitor_id", "fis_code"):
            # FIS IDs are provider-global; sex remains an explicit check below.
            key = (alias["sector"], field, alias[field])
            if key in index and index[key] != person:
                raise RegistryConflict("source alias maps one provider ID to different people")
            index[key] = person
            for row in rows:
                if _scope(row)[0] == alias["sector"] and row.get(field) == alias[field] and (
                        row["sex"], row.get("canonical_athlete_id")) != person[1:]:
                    raise RegistryConflict("reviewed source alias conflicts with registry binding")
    supplied = {f: identifiers[f] for f in ("fis_competitor_id", "fis_code") if identifiers.get(f)}
    if not supplied:
        return None
    relevant = [a for a in aliases if a["sector"] == sector and
                any(a[f] == value for f, value in supplied.items())]
    if not relevant:
        return None
    matches = [a for a in relevant if a["sex"] == sex and all(a[f] == value for f, value in supplied.items())]
    if not matches:
        raise RegistryConflict("unreviewed source native/code/sex combination")
    people = {(a["canonical_athlete_id"], a["primary_competitor_id"], a["primary_code"]) for a in matches}
    if len(people) != 1:
        raise RegistryConflict("ambiguous reviewed source identity")
    local_id, native, code = people.pop()
    targets = [r for r in rows if _scope(r) == (sector, sex) and r.get("canonical_athlete_id") == local_id]
    approved_pairs = {(a["fis_competitor_id"], a["fis_code"]) for a in aliases
                      if (a["sector"], a["sex"], a["canonical_athlete_id"]) == (sector, sex, local_id)
                      and (a["primary_competitor_id"], a["primary_code"]) == (native, code)}
    if len(targets) != 1 or (targets[0].get("fis_competitor_id"), targets[0].get("fis_code")) not in approved_pairs:
        raise RegistryConflict("reviewed source alias requires an explicitly bound registry identity")
    return targets[0]


def _local_alias_map(aliases=None):
    aliases = LOCAL_ID_ALIASES if aliases is None else aliases
    mapping = {}
    for row in aliases:
        if set(row) != {"sector", "sex", "legacy_local_id", "canonical_local_id", "evidence"}:
            raise RegistryConflict("unexpected local alias fields")
        _scope(row)
        if not row["evidence"] or any(not re.fullmatch(r"-?[0-9]+", row[f])
                                      for f in ("legacy_local_id", "canonical_local_id")):
            raise RegistryConflict("local alias requires exact IDs and reviewed evidence")
        key = (row["sector"], row["sex"], row["legacy_local_id"])
        if key in mapping:
            raise RegistryConflict("duplicate/conflicting local alias")
        mapping[key] = row["canonical_local_id"]
    for sector, sex, start in mapping:
        seen = set()
        current = start
        while (sector, sex, current) in mapping:
            if current in seen:
                raise RegistryConflict("cyclic local identity alias")
            seen.add(current)
            current = mapping[(sector, sex, current)]
    return mapping


def resolve_local_id(local_id, *, sex, sector="CC", aliases=None):
    """Resolve a reviewed local alias without changing any stored source ID."""
    _scope(dict(sector=sector, sex=sex))
    if not isinstance(local_id, str) or not re.fullmatch(r"-?[0-9]+", local_id):
        raise ValueError("local ID must retain its explicit integer namespace")
    mapping = _local_alias_map(aliases)
    while (sector, sex, local_id) in mapping:
        local_id = mapping[(sector, sex, local_id)]
    return local_id


def group_resolved_results(rows, *, event_fields, result_fields, aliases=None):
    """One identity/event group, retaining every original row as provenance.

    Callers declare the physical event and result fields. Conflicting duplicate
    results fail; dates, places and ratings are never repaired or recalculated.
    """
    if not event_fields or not result_fields or {"ID", "Sex"} & set(event_fields):
        raise ValueError("explicit physical-event and result comparison fields required")
    _local_alias_map(aliases)
    groups = {}
    for row in rows:
        if any(f not in row for f in (*event_fields, *result_fields, "ID", "Sex")):
            raise ValueError("missing declared result identity/event fields")
        sector = row.get("sector", "CC")
        local_id = resolve_local_id(row["ID"], sex=row["Sex"], sector=sector, aliases=aliases)
        key = (sector, row["Sex"], local_id, *(row[f] for f in event_fields))
        result = tuple(row[f] for f in result_fields)
        if key in groups and groups[key]["result"] != result:
            raise RegistryConflict("reviewed aliases have conflicting same-event results")
        group = groups.setdefault(key, dict(sector=sector, sex=row["Sex"],
            canonical_local_id=local_id, event={f: row[f] for f in event_fields},
            result=result, source_rows=[]))
        group["source_rows"].append(dict(row))
    return list(groups.values())



def latest_resolved_state(records, *, sex, local_id, sector="CC"):
    """Select an existing accepted row across reviewed IDs, never reset a prior.

    Only declared ISO dates order different source IDs. Equal-date differing
    state cells remain a hold; names/nations may differ across reviewed aliases.
    Returned ID is the lookup identity; input rows and rating cells are untouched.
    """
    target = resolve_local_id(str(local_id), sex=sex, sector=sector)
    matches = [r for r in records if resolve_local_id(
        str(r["ID"]).removesuffix(".0"), sex=sex, sector=sector) == target]
    if not matches:
        return None
    if len(matches) > 1:
        dated = []
        for row in matches:
            raw = str(row.get("Date", ""))
            if not raw:
                raise RegistryConflict("aliased accepted states require explicit dates")
            try:
                day = _day(raw[:10]).isoformat()
            except ValueError as error:
                raise RegistryConflict("invalid accepted-state date") from error
            dated.append((day, row))
        latest = max(day for day, _ in dated)
        matches = [r for day, r in dated if day == latest]
        state = lambda r: {k: v for k, v in r.items()
                           if k not in {"ID", "Skier", "Nation", "Date"}}
        if any(state(r) != state(matches[0]) for r in matches[1:]):
            raise RegistryConflict("reviewed aliases have conflicting latest accepted states")
    selected = next((r for r in matches if str(r["ID"]).removesuffix(".0") == target), matches[0])
    if str(selected["ID"]).removesuffix(".0") == target:
        return dict(selected)
    return dict(selected, ID=int(target) if isinstance(selected["ID"], int) else target)


def reviewed_fis_binding(rows, *, sex, fis_competitor_id="", fis_code="", sector="CC"):
    """Return the existing registry binding for an exact reviewed provider alias.

    Raw result/profile identifiers remain unchanged in source records. Callers
    use this binding for identity, never to replace the captured provider pair.
    """
    validate_rows(rows)
    binding = _fis_source_binding(rows, dict(fis_competitor_id=fis_competitor_id,
                                  fis_code=fis_code), sex=sex, sector=sector)
    return dict(binding) if binding is not None else None


def lookup(rows, *, sex, sector="CC", source_aliases=None, **identifiers):
    """Exact, namespaced ID lookup; never use display names or fuzzy aliases."""
    validate_rows(rows)
    if set(identifiers) - set(IDENTIFIERS) or not any(identifiers.values()):
        raise ValueError("lookup requires known identifier kinds")
    identifiers = dict(identifiers)
    source_binding = _fis_source_binding(rows, identifiers, sex=sex, sector=sector,
                                         source_aliases=source_aliases)
    if source_binding is not None:
        for field in ("fis_competitor_id", "fis_code"):
            if identifiers.get(field):
                identifiers[field] = source_binding[field]
        if identifiers.get("canonical_athlete_id") and resolve_local_id(
                identifiers["canonical_athlete_id"], sex=sex, sector=sector) != source_binding["canonical_athlete_id"]:
            raise RegistryConflict("reviewed provider alias disagrees with requested local identity")
        identifiers["canonical_athlete_id"] = source_binding["canonical_athlete_id"]
    for field in ("canonical_athlete_id", "firstskisport_id"):
        if identifiers.get(field):
            old = identifiers[field]
            resolved = resolve_local_id(old, sex=sex, sector=sector)
            if resolved != old:
                if identifiers.get("canonical_athlete_id") and resolve_local_id(
                        identifiers["canonical_athlete_id"], sex=sex, sector=sector) != resolved:
                    raise RegistryConflict("conflicting historical alias identifiers")
                identifiers.pop(field, None)
                identifiers["canonical_athlete_id"] = resolved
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
    for field in ("canonical_athlete_id", "firstskisport_id"):
        if incoming.get(field):
            resolved = resolve_local_id(incoming[field], sex=sex, sector=sector)
            if resolved != incoming[field]:
                incoming[field] = (current.get(field, "") if field == "firstskisport_id"
                                   else current.get(field) or resolved)
                if incoming.get("display_name") and current.get("display_name"):
                    incoming["display_name"] = current["display_name"]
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
