#!/usr/bin/env python3
"""Resolve acquired FIS ski-jumping results to canonical athlete identities.

Reuse verified official IDs first. Otherwise require a unique transliterated
name and compatible birth year, or multiple matching historical FIS results.
Mixed-team members are searched across both sexes. Conflicting or ambiguous
identities make the output ineligible for Elo replay.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import re
import tempfile
import unicodedata
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from skijump_identity_history import fetch_biography, historical_match

MAPPED_FIELDS = (
    "canonical_athlete_id",
    "canonical_name",
    "canonical_nation",
    "canonical_sex",
    "identity_match_method",
)
IDENTITY_MAP_FIELDS = (
    "fis_competitor_id",
    "fis_code",
    "fis_name",
    "canonical_athlete_id",
    "canonical_name",
    "canonical_nation",
    "canonical_sex",
    "identity_match_method",
)
UNRESOLVED_FIELDS = (
    "event_sex",
    "fis_competitor_id",
    "fis_code",
    "fis_name",
    "fis_nation",
    "reason",
    "candidate_identities",
)


class IdentityError(RuntimeError):
    """Raised when an identity artifact violates its contract."""


@dataclass(frozen=True)
class CanonicalAthlete:
    sex: str
    athlete_id: str
    name: str
    nation: str


@dataclass(frozen=True)
class Alias:
    fis_competitor_id: str
    fis_code: str
    fis_name: str
    canonical_sex: str
    canonical_id: str
    canonical_name: str


def normalized_name(value: str) -> tuple[str, ...]:
    value = value.casefold().translate(
        str.maketrans(
            {
                "ä": "ae",
                "ö": "oe",
                "ü": "ue",
                "æ": "ae",
                "ø": "oe",
                "œ": "oe",
                "ł": "l",
                "ð": "d",
                "þ": "th",
            }
        )
    )
    decomposed = unicodedata.normalize("NFKD", value)
    ascii_like = "".join(
        character for character in decomposed if not unicodedata.combining(character)
    ).lower()
    return tuple(sorted(re.findall(r"[a-z0-9]+", ascii_like)))


def name_keys(value: str) -> set[tuple[str, ...]]:
    # Keep accent-folded historical spellings while detecting collisions across
    # all variants; never pick the first transliteration candidate.
    legacy = unicodedata.normalize("NFKD", value.casefold())
    legacy = "".join(c for c in legacy if not unicodedata.combining(c))
    return {normalized_name(value), tuple(sorted(re.findall(r"[a-z0-9]+", legacy)))}


def _read_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), list(reader)


def load_histories(
    men_history: Path, ladies_history: Path
) -> tuple[
    dict[tuple[str, str], CanonicalAthlete],
    dict[tuple[str, tuple[str, ...]], set[str]],
    dict[tuple[str, str], set[str]],
]:
    athletes: dict[tuple[str, str], CanonicalAthlete] = {}
    latest_dates: dict[tuple[str, str], str] = {}
    name_index: dict[tuple[str, tuple[str, ...]], set[str]] = defaultdict(set)
    names_by_id: dict[tuple[str, str], set[str]] = defaultdict(set)
    for sex, path in (("M", men_history), ("L", ladies_history)):
        _, rows = _read_rows(path)
        for row_number, row in enumerate(rows, start=2):
            athlete_id = (row.get("ID") or "").strip()
            name = (row.get("Skier") or "").strip()
            nation = (row.get("Nation") or "").strip()
            observed_date = (row.get("Date") or "").strip()
            if not athlete_id or not name:
                raise IdentityError(f"{path}:{row_number}: missing ID or Skier")
            key = (sex, athlete_id)
            names_by_id[key].add(name)
            for name_key in name_keys(name):
                name_index[(sex, name_key)].add(athlete_id)
            if observed_date >= latest_dates.get(key, ""):
                athletes[key] = CanonicalAthlete(sex, athlete_id, name, nation)
                latest_dates[key] = observed_date
    return athletes, name_index, names_by_id


def load_aliases(
    path: Path,
    athletes: dict[tuple[str, str], CanonicalAthlete],
    names_by_id: dict[tuple[str, str], set[str]],
    *, allow_unavailable: bool = False,
) -> dict[str, Alias]:
    aliases: dict[str, Alias] = {}
    _, rows = _read_rows(path)
    for row_number, row in enumerate(rows, start=2):
        alias = Alias(
            fis_competitor_id=(row.get("fis_competitor_id") or "").strip(),
            fis_code=(row.get("fis_code") or "").strip(),
            fis_name=(row.get("fis_name") or "").strip(),
            canonical_sex=(row.get("canonical_sex") or "").strip(),
            canonical_id=(row.get("canonical_id") or "").strip(),
            canonical_name=(row.get("canonical_name") or "").strip(),
        )
        if alias.canonical_sex not in {"M", "L"} or not all(
            (
                alias.fis_competitor_id,
                alias.fis_code,
                alias.fis_name,
                alias.canonical_id,
                alias.canonical_name,
            )
        ):
            raise IdentityError(f"{path}:{row_number}: incomplete alias")
        if alias.fis_competitor_id in aliases:
            raise IdentityError(
                f"{path}:{row_number}: duplicate FIS competitor "
                f"{alias.fis_competitor_id}"
            )
        canonical_key = (alias.canonical_sex, alias.canonical_id)
        if not allow_unavailable and canonical_key not in athletes:
            raise IdentityError(
                f"{path}:{row_number}: unknown canonical athlete {canonical_key}"
            )
        if not allow_unavailable and alias.canonical_name not in names_by_id[canonical_key]:
            raise IdentityError(
                f"{path}:{row_number}: canonical name {alias.canonical_name!r} "
                f"does not belong to {canonical_key}"
            )
        aliases[alias.fis_competitor_id] = alias
    return aliases


def _positive_integer(
    row: dict[str, str], field: str, *, path: Path, row_number: int
) -> int:
    raw = (row.get(field) or "").strip()
    try:
        value = int(raw)
    except ValueError as exc:
        raise IdentityError(
            f"{path}:{row_number}: {field} is not an integer: {raw!r}"
        ) from exc
    if value <= 0:
        raise IdentityError(f"{path}:{row_number}: {field} must be positive")
    return value


def validate_result_memberships(
    path: Path, rows: list[dict[str, str]], *, mapped: bool = False, allow_missing_native: bool = False, allow_identity_conflicts: bool = False
) -> None:
    athlete_field = "canonical_athlete_id" if mapped else "fis_competitor_id"
    event_athletes: dict[tuple[str, ...], set[str]] = defaultdict(set)
    teams: dict[tuple[str, ...], list[tuple[int, dict[str, str]]]] = defaultdict(list)
    event_teams: dict[tuple[str, ...], set[str]] = defaultdict(set)
    for row_number, row in enumerate(rows, start=2):
        event_values = tuple(
            (row.get(field) or "").strip()
            for field in ("date", "sex", "season", "race", "event_kind")
        )
        if not all(event_values):
            raise IdentityError(f"{path}:{row_number}: incomplete event identity")
        athlete_id = (row.get(athlete_field) or "").strip()
        if not athlete_id and mapped:
            fis_id = (row.get("fis_competitor_id") or "").strip()
            athlete_id = f"unresolved:{fis_id}" if fis_id else ""
        if not athlete_id and allow_missing_native:
            athlete_id = f"source-record:{row_number}"
        if not athlete_id:
            raise IdentityError(f"{path}:{row_number}: missing {athlete_field}")
        if mapped and allow_missing_native and row.get("canonical_athlete_id"):
            athlete_id = f"{row['canonical_sex']}:{athlete_id}"
        if allow_identity_conflicts and (not mapped or not row.get("canonical_athlete_id")):
            athlete_id = f"source-record:{row_number}"
        if athlete_id in event_athletes[event_values]:
            raise IdentityError(
                f"{path}:{row_number}: athlete {athlete_id} appears twice in "
                f"event {event_values}"
            )
        event_athletes[event_values].add(athlete_id)

        event_kind = event_values[-1]
        if event_kind == "individual":
            if (row.get("member_order") or "").strip():
                raise IdentityError(
                    f"{path}:{row_number}: individual row has member_order"
                )
            continue
        if event_kind != "team":
            raise IdentityError(
                f"{path}:{row_number}: unsupported event_kind {event_kind!r}"
            )
        team_name = (row.get("team_name") or "").strip()
        team_nation = (row.get("team_nation") or "").strip()
        place = _positive_integer(row, "place", path=path, row_number=row_number)
        if not team_name or not team_nation:
            raise IdentityError(f"{path}:{row_number}: incomplete team identity")
        team_key = (*event_values, str(place), team_nation, team_name)
        teams[team_key].append((row_number, row))
        event_teams[event_values].add(team_key[-2])

    for team_key, members in teams.items():
        if len(members) not in {2, 4}:
            raise IdentityError(
                f"{path}: team {team_key} has {len(members)} members; expected 2 or 4"
            )
        orders = sorted(
            _positive_integer(row, "member_order", path=path, row_number=row_number)
            for row_number, row in members
        )
        if orders != list(range(1, len(members) + 1)):
            raise IdentityError(
                f"{path}: team {team_key} has invalid member order {orders}"
            )
    for event, nations in event_teams.items():
        if len(nations) < 2:
            raise IdentityError(f"{path}: team event {event} has fewer than two teams")


def _validate_output_dir(output_dir: Path, source_paths: Iterable[Path]) -> Path:
    resolved = output_dir.expanduser().resolve()
    for source in source_paths:
        source_parent = source.expanduser().resolve().parent
        if resolved == source_parent or source_parent in resolved.parents:
            raise IdentityError(
                f"identity output {resolved} cannot be inside source directory "
                f"{source_parent}"
            )
    return resolved


def _csv_text(rows: list[dict[str, object]], fields: Iterable[str]) -> str:
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=list(fields), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


def _atomic_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=path.parent, delete=False
    ) as handle:
        handle.write(text)
        temporary = Path(handle.name)
    temporary.replace(path)



def _unified_bindings(path: Path | None):
    if path is None:
        return {}
    if not path.is_file():
        raise IdentityError(f"athlete registry does not exist: {path}")
    # Shared adapter lives in the existing XC module; sector is always explicit.
    import sys
    shared = Path(__file__).resolve().parents[2] / "ski" / "polars"
    if str(shared) not in sys.path:
        sys.path.insert(0, str(shared))
    from cross_country_athlete_registry import load_provider_bindings
    return load_provider_bindings(path, sector="JP")


def map_identities(
    *,
    results: Path,
    men_history: Path,
    ladies_history: Path,
    aliases_path: Path,
    output_dir: Path,
    registry_path: Path | None = None,
    athlete_registry_path: Path | None = None,
    allow_network: bool = False,
    biography_fetcher=None,
    review_names_only: bool = False,
    defer_identity_conflicts: bool = False,
    reviewed_queue_bindings: dict | None = None,
) -> dict[str, object]:
    if athlete_registry_path is None:
        sibling = men_history.parent / "athlete_registry.csv"
        athlete_registry_path = sibling if sibling.is_file() else None
    unified = _unified_bindings(athlete_registry_path)
    binding_conflicts = {}
    for native, binding in (reviewed_queue_bindings or {}).items():
        old = unified.get(native)
        keys = ("sex", "canonical_athlete_id", "fis_code")
        if old and any(old[k] != binding[k] for k in keys):
            binding_conflicts[native] = "reviewed queue conflicts with accepted provider binding"
        elif not old:
            unified[native] = binding
    output_dir = _validate_output_dir(
        output_dir,
        (
            results,
            men_history,
            ladies_history,
            aliases_path,
            *((registry_path,) if registry_path else ()),
            *((athlete_registry_path,) if athlete_registry_path else ()),
        ),
    )
    raw_fields, raw_rows = _read_rows(results)
    required = {
        "date",
        "sex",
        "season",
        "race",
        "event_kind",
        "place",
        "fis_competitor_id",
        "fis_code",
        "name",
        "nation",
        "member_order",
        "team_name",
        "team_nation",
    }
    missing_fields = sorted(required - set(raw_fields))
    if missing_fields:
        raise IdentityError(f"results candidate is missing fields: {missing_fields}")
    if not raw_rows:
        raise IdentityError(f"results candidate is empty: {results}")
    validate_result_memberships(results, raw_rows, allow_missing_native=defer_identity_conflicts, allow_identity_conflicts=defer_identity_conflicts)

    athletes, name_index, names_by_id = load_histories(men_history, ladies_history)
    aliases = load_aliases(aliases_path, athletes, names_by_id, allow_unavailable=defer_identity_conflicts)
    registry = {}
    if registry_path is not None:
        _, saved = _read_rows(registry_path)
        load_aliases(registry_path, athletes, names_by_id, allow_unavailable=defer_identity_conflicts)
        registry = {row["fis_competitor_id"]: row for row in saved}
    registry_preimage = {key: dict(value) for key, value in registry.items()}
    for native, binding in unified.items():
        key = (binding["sex"], binding["canonical_athlete_id"])
        old = registry.get(native)
        alias = aliases.get(native)
        if ((old and (old["canonical_sex"], old["canonical_id"], old["fis_code"]) != (*key, binding["fis_code"]))
                or (alias and (alias.canonical_sex, alias.canonical_id, alias.fis_code) != (*key, binding["fis_code"]))):
            if not defer_identity_conflicts:
                raise IdentityError("unified registry conflicts with retained accepted binding")
            binding_conflicts[native] = "unified registry conflicts with retained accepted binding"
    historical_rows = [
        (sex, row)
        for sex, path in (("M", men_history), ("L", ladies_history))
        for row in _read_rows(path)[1]
    ]
    birthdays = defaultdict(set)
    birthday_dates = {}
    for sex, row in historical_rows:
        if row.get("Birthday", "")[:4].isdigit():
            key = (sex, row["ID"])
            observed_date = row.get("Date", "")
            if observed_date > birthday_dates.get(key, ""):
                birthdays[key] = set()
                birthday_dates[key] = observed_date
            if observed_date == birthday_dates.get(key):
                birthdays[key].add(row["Birthday"][:4])
    cutoff = min(row["date"] for row in raw_rows)
    history_evidence = {}
    metadata_conflicts = []
    mapped_rows: list[dict[str, object]] = []
    identity_rows: dict[str, dict[str, object]] = {}
    unresolved_rows: dict[str, dict[str, object]] = {}
    pending_known_bindings = {}
    pending_occurrences = {}
    native_occurrences = defaultdict(list)
    for index, source in enumerate(raw_rows, 1):
        if source["fis_competitor_id"]:
            native_occurrences[(tuple(source[k] for k in ("date","sex","season","race","event_kind")), source["fis_competitor_id"])].append(index)
    repeated_source_records = {index for indices in native_occurrences.values() if len(indices)>1 for index in indices}
    deferred_native_conflicts = set()
    method_counts: dict[str, int] = defaultdict(int)

    for row_number, row in enumerate(raw_rows, start=2):
        event_sex = (row.get("sex") or "").strip()
        competitor_id = (row.get("fis_competitor_id") or "").strip()
        fis_code = (row.get("fis_code") or "").strip()
        fis_name = (row.get("name") or "").strip()
        fis_nation = (row.get("nation") or "").strip()
        if event_sex not in {"M", "L", "Mixed"} or (not defer_identity_conflicts and not all(
            (competitor_id, fis_code, fis_name)
        )):
            raise IdentityError(f"{results}:{row_number}: incomplete FIS identity")

        alias = aliases.get(competitor_id)
        canonical: CanonicalAthlete | None = None
        method = ""
        candidates: list[CanonicalAthlete] = []
        reason = ""
        saved = registry.get(competitor_id)
        try:
            if defer_identity_conflicts and row_number - 1 in repeated_source_records:
                raise IdentityError("provider identifier repeats within one source event")
            if defer_identity_conflicts and (row.get("fis_competitor_id", "") != competitor_id or row.get("fis_code", "") != fis_code):
                raise IdentityError("literal provider key would require normalization")
            if competitor_id in binding_conflicts:
                raise IdentityError(binding_conflicts[competitor_id])
            if saved:
                key = (saved["canonical_sex"], saved["canonical_id"])
                if (
                    saved["fis_code"] != fis_code
                    or (event_sex != "Mixed" and event_sex != key[0])
                    or not row.get("birth_year")
                    or row["birth_year"] != saved["birth_year"]
                    or (alias and (alias.canonical_sex, alias.canonical_id) != key)
                ):
                    raise IdentityError(
                        "persisted FIS identity conflicts with observed athlete"
                    )
                canonical = athletes.get(key)
                if canonical is None:
                    reason = "known_registry_identity_missing_supplied_metadata"
                method = "persisted_source_id"
            elif alias:
                if alias.fis_code != fis_code or alias.fis_name != fis_name:
                    raise IdentityError(
                        f"{results}:{row_number}: FIS identity changed for alias "
                        f"{competitor_id}"
                    )
                if event_sex != "Mixed" and alias.canonical_sex != event_sex:
                    raise IdentityError(
                        f"{results}:{row_number}: alias sex conflicts with event sex"
                    )
                canonical_key = (alias.canonical_sex, alias.canonical_id)
                canonical = athletes.get(canonical_key)
                if canonical is None:
                    reason = "known_registry_identity_missing_supplied_metadata"
                elif alias.canonical_name not in names_by_id[canonical_key]:
                    raise IdentityError("reviewed alias canonical metadata conflicts with supplied source")
                method = "reviewed_alias"
            elif competitor_id in unified:
                binding = unified[competitor_id]
                key = (binding["sex"], binding["canonical_athlete_id"])
                if binding["fis_code"] != fis_code or (event_sex != "Mixed" and event_sex != key[0]):
                    raise IdentityError("unified provider binding conflicts with observed code/sex")
                canonical = athletes.get(key)
                method = "unified_provider_binding"
                if canonical is None:
                    reason = "known_registry_identity_missing_supplied_history"
            else:
                sexes = ("M", "L") if event_sex == "Mixed" else (event_sex,)
                for sex in sexes:
                    ids = set().union(
                        *(name_index.get((sex, key), set()) for key in name_keys(fis_name))
                    )
                    ids = {
                        athlete_id
                        for athlete_id in ids
                        if not birthdays[(sex, athlete_id)]
                        or not row.get("birth_year")
                        or birthdays[(sex, athlete_id)] == {row["birth_year"]}
                    }
                    candidates.extend(athletes[(sex, athlete_id)] for athlete_id in ids)
                if len(candidates) == 1 and not review_names_only:
                    canonical = candidates[0]
                    method = "unique_normalized_name"
                else:
                    reason = ("missing" if not candidates else "unreviewed_name_candidate" if len(candidates) == 1 else "ambiguous")

        except IdentityError as exc:
            if not defer_identity_conflicts:
                raise
            canonical = None
            reason = "identity_conflict: " + str(exc)
            if alias:
                hint = athletes.get((alias.canonical_sex, alias.canonical_id))
                if hint is not None:
                    candidates = [hint]
        if canonical is None and not reason.startswith("known_registry_") and (allow_network or biography_fetcher is not None):
            if competitor_id not in history_evidence:
                try:
                    if len(history_evidence) >= 10:
                        raise ValueError("historical biography lookup budget exceeded")
                    html = (biography_fetcher or fetch_biography)(competitor_id)
                    key, proof = historical_match(
                        html, row, historical_rows, cutoff, normalized_name
                    )
                    history_evidence[competitor_id] = (key, proof)
                    _atomic_text(
                        output_dir / "biographies" / f"{competitor_id}.html",
                        html.decode("utf-8"),
                    )
                except (OSError, ValueError) as exc:
                    history_evidence[competitor_id] = (
                        None,
                        {"reason": "biography_unavailable", "error": str(exc)},
                    )
            key, proof = history_evidence[competitor_id]
            if key is not None:
                canonical = athletes[key]
                method = "historical_results"

        if canonical is None:
            unresolved_key = competitor_id or f"source-record:{row_number}"
            if reason.startswith("known_registry_"):
                b = unified.get(competitor_id)
                a = aliases.get(competitor_id)
                r = registry.get(competitor_id)
                if b:
                    pending_known_bindings[unresolved_key] = {"sex": b["sex"], "local_id": b["canonical_athlete_id"], "source_role": "canonical_local"}
                elif a or r:
                    pending_known_bindings[unresolved_key] = {"sex": a.canonical_sex if a else r["canonical_sex"], "local_id": a.canonical_id if a else r["canonical_id"], "source_role": "canonical_local"}
            unresolved_rows[unresolved_key] = {
                "event_sex": event_sex,
                "fis_competitor_id": competitor_id,
                "fis_code": fis_code,
                "fis_name": fis_name,
                "fis_nation": fis_nation,
                "reason": reason,
                "candidate_identities": ";".join(
                    f"{item.sex}:{item.athlete_id}:{item.name}" for item in candidates
                ),
            }
            pending_occurrences[row_number - 1] = dict(unresolved_rows[unresolved_key])
            mapped_rows.append({**row, **{field: "" for field in MAPPED_FIELDS}})
            continue

        canonical_key = (canonical.sex, canonical.athlete_id)
        observed_birth = row.get("birth_year", "")
        if (
            observed_birth
            and birthdays[canonical_key]
            and birthdays[canonical_key] != {observed_birth}
        ):
            if method != "reviewed_alias":
                if not defer_identity_conflicts:
                    raise IdentityError("FIS birth year conflicts with canonical athlete")
                unresolved_rows[competitor_id] = {
                    "event_sex": event_sex, "fis_competitor_id": competitor_id,
                    "fis_code": fis_code, "fis_name": fis_name, "fis_nation": fis_nation,
                    "reason": "identity_conflict: FIS birth year conflicts with canonical metadata",
                    "candidate_identities": f"{canonical.sex}:{canonical.athlete_id}:{canonical.name}",
                }
                pending_occurrences[row_number - 1] = dict(unresolved_rows[competitor_id])
                mapped_rows.append({**row, **{field: "" for field in MAPPED_FIELDS}})
                continue
            # A reviewed ID mapping remains authoritative over a bad legacy DOB.
            # Keep the discrepancy visible and do not persist an automatic match.
            metadata_conflicts.append(
                {
                    "fis_competitor_id": competitor_id,
                    "canonical_id": canonical.athlete_id,
                    "fis_birth_year": observed_birth,
                    "historical_birth_years": sorted(birthdays[canonical_key]),
                }
            )
        if observed_birth and birthdays[canonical_key] == {observed_birth}:
            registry[competitor_id] = {
                "fis_competitor_id": competitor_id,
                "fis_code": fis_code,
                "fis_name": fis_name,
                "canonical_sex": canonical.sex,
                "canonical_id": canonical.athlete_id,
                "canonical_name": canonical.name,
                "birth_year": observed_birth,
                "match_method": (saved or {}).get("match_method") or method,
                "evidence_sha256": (saved or {}).get("evidence_sha256")
                or (
                    history_evidence.get(competitor_id, (None, {}))[1].get(
                        "source_sha256"
                    )
                    if method == "historical_results"
                    else hashlib.sha256(results.read_bytes()).hexdigest()
                ),
            }
        mapped = {
            **row,
            "canonical_athlete_id": canonical.athlete_id,
            "canonical_name": canonical.name,
            "canonical_nation": canonical.nation,
            "canonical_sex": canonical.sex,
            "identity_match_method": method,
        }
        mapped_rows.append(mapped)
        method_counts[method] += 1
        identity = {
            "fis_competitor_id": competitor_id,
            "fis_code": fis_code,
            "fis_name": fis_name,
            "canonical_athlete_id": canonical.athlete_id,
            "canonical_name": canonical.name,
            "canonical_nation": canonical.nation,
            "canonical_sex": canonical.sex,
            "identity_match_method": method,
        }
        previous = identity_rows.get(competitor_id)
        identity_keys = set(identity) - {"identity_match_method"}
        if previous and any(previous[key] != identity[key] for key in identity_keys):
            if not defer_identity_conflicts:
                raise IdentityError(f"conflicting identity rows for FIS competitor {competitor_id}")
            deferred_native_conflicts.add(competitor_id)
        # Later races can reuse an ID first established earlier in this batch.
        # The lookup method changes; the canonical identity must remain stable.
        identity_rows[competitor_id] = previous or identity

    if defer_identity_conflicts:
        for index, mapped in enumerate(mapped_rows):
            native = mapped["fis_competitor_id"]
            if native not in deferred_native_conflicts:
                continue
            unresolved_rows[native] = {"event_sex": mapped["sex"], "fis_competitor_id": native,
                "fis_code": mapped["fis_code"], "fis_name": mapped["name"], "fis_nation": mapped["nation"],
                "reason": "identity_conflict: inconsistent observations for provider key", "candidate_identities": ""}
            pending_occurrences[index + 1] = dict(unresolved_rows[native])
            identity_rows.pop(native, None)
            if native in registry_preimage: registry[native] = registry_preimage[native]
            else: registry.pop(native, None)
            for field in MAPPED_FIELDS: mapped[field] = ""
        owners = defaultdict(list)
        for index, mapped in enumerate(mapped_rows):
            if mapped.get("canonical_athlete_id"):
                event = tuple(mapped.get(k, "") for k in ("date", "sex", "season", "race", "event_kind"))
                owners[(event, mapped["canonical_sex"], mapped["canonical_athlete_id"])].append(index)
        for indices in owners.values():
            if len(indices) < 2:
                continue
            for index in indices:
                mapped = mapped_rows[index]; native = mapped["fis_competitor_id"]
                unresolved_rows[native] = {"event_sex": mapped["sex"], "fis_competitor_id": native,
                    "fis_code": mapped["fis_code"], "fis_name": mapped["name"], "fis_nation": mapped["nation"],
                    "reason": "identity_conflict: multiple source entrants share a canonical event actor",
                    "candidate_identities": f"{mapped['canonical_sex']}:{mapped['canonical_athlete_id']}:{mapped['canonical_name']}"}
                pending_occurrences[index + 1] = dict(unresolved_rows[native])
                identity_rows.pop(native, None)
                if native in registry_preimage:
                    registry[native] = registry_preimage[native]
                else:
                    registry.pop(native, None)
                for field in MAPPED_FIELDS:
                    mapped[field] = ""
        method_counts = defaultdict(int)
        for mapped in mapped_rows:
            if mapped.get("canonical_athlete_id"):
                method_counts[mapped["identity_match_method"]] += 1
    validate_result_memberships(results, mapped_rows, mapped=True, allow_missing_native=defer_identity_conflicts, allow_identity_conflicts=defer_identity_conflicts)
    mapped_path = output_dir / "mapped_results.csv"
    identity_map_path = output_dir / "identity_map.csv"
    unresolved_path = output_dir / "unresolved_identities.csv"
    _atomic_text(mapped_path, _csv_text(mapped_rows, raw_fields + list(MAPPED_FIELDS)))
    _atomic_text(
        identity_map_path,
        _csv_text(
            [identity_rows[key] for key in sorted(identity_rows)],
            IDENTITY_MAP_FIELDS,
        ),
    )
    _atomic_text(
        unresolved_path,
        _csv_text(
            [unresolved_rows[key] for key in sorted(unresolved_rows)],
            UNRESOLVED_FIELDS,
        ),
    )
    registry_fields = [
        *Alias.__dataclass_fields__,
        "birth_year",
        "match_method",
        "evidence_sha256",
    ]
    _atomic_text(
        output_dir / "source_id_registry.csv",
        _csv_text([registry[k] for k in sorted(registry)], registry_fields),
    )
    _atomic_text(
        output_dir / "historical-evidence.json",
        json.dumps(
            {key: proof for key, (_, proof) in history_evidence.items()}, indent=2
        )
        + "\n",
    )
    unresolved_count = len(unresolved_rows)
    report: dict[str, object] = {
        "schema_version": "nordicnumbers.skijump-results-identity/v1",
        "input_sha256": hashlib.sha256(results.read_bytes()).hexdigest(),
        "result_rows": len(mapped_rows),
        "unique_fis_athletes": len(identity_rows) + unresolved_count,
        "resolved_fis_athletes": len(identity_rows),
        "unresolved_fis_athletes": unresolved_count,
        "match_methods": dict(sorted(method_counts.items())),
        "status": "mapped" if unresolved_count == 0 else "blocked",
        "replay_eligible": unresolved_count == 0,
        "accepted_histories_modified": False,
        "metadata_conflicts": metadata_conflicts,
        "persisted_source_ids": len(registry),
        "outputs": {
            "mapped_results": mapped_path.name,
            "identity_map": identity_map_path.name,
            "unresolved_identities": unresolved_path.name,
        },
    }
    if defer_identity_conflicts:
        report["status"] = "identity_pending" if pending_occurrences else "mapped"
        observed_native_ids = {row["fis_competitor_id"] for row in raw_rows if row["fis_competitor_id"]}
        pending_native_ids = {row["fis_competitor_id"] for row in pending_occurrences.values() if row["fis_competitor_id"]}
        report["unique_fis_athletes"] = len(observed_native_ids)
        report["resolved_fis_athletes"] = len(observed_native_ids - pending_native_ids)
        report["unresolved_fis_athletes"] = len(pending_native_ids)
        report["source_claim_count"] = sum(not row["fis_competitor_id"] for row in raw_rows)
        report["unresolved_source_occurrences"] = len(pending_occurrences)
        report["pending_occurrences"] = pending_occurrences
        report["replay_eligible"] = not pending_occurrences
        report["pending_known_bindings"] = pending_known_bindings
        report["names_are_review_candidates_only"] = review_names_only
    if athlete_registry_path is not None:
        report["athlete_registry_sha256"] = hashlib.sha256(athlete_registry_path.read_bytes()).hexdigest()
    _atomic_text(
        output_dir / "report.json",
        json.dumps(report, indent=2, sort_keys=True) + "\n",
    )
    return report


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", required=True, type=Path)
    parser.add_argument("--men-history", required=True, type=Path)
    parser.add_argument("--ladies-history", required=True, type=Path)
    parser.add_argument("--aliases", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--fail-on-unresolved", action="store_true")
    parser.add_argument("--registry", type=Path)
    parser.add_argument("--athlete-registry", type=Path)
    parser.add_argument("--allow-network", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    report = map_identities(
        results=args.results,
        men_history=args.men_history,
        ladies_history=args.ladies_history,
        aliases_path=args.aliases,
        output_dir=args.output_dir,
        registry_path=args.registry,
        athlete_registry_path=args.athlete_registry,
        allow_network=args.allow_network,
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 2 if args.fail_on_unresolved and not report["replay_eligible"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
