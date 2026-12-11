#!/usr/bin/env python3
"""Resolve FantasyXC feed evidence into shadow roster-review candidates.

This resolver deliberately stops before the reviewed announced-roster contract.
It proposes exact canonical athlete and race decisions, while preserving every
unknown, ambiguous, or conflicting claim as a review exception.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

from cross_country_source_identity_curation import (bindings as source_bindings, match_source, SourceCurationError)
from cross_country_fantasyxc_feed import ITEMS_SCHEMA
from cross_country_results_identity import CanonicalAthlete, load_history, normalized_name
from cross_country_weekend_inputs import select_normal_weekend, validate_startlist_url

CANDIDATES_SCHEMA = "nordicnumbers.cross-country-announced-roster-candidates/v1"
REPORT_SCHEMA = "nordicnumbers.cross-country-announced-roster-resolution-report/v1"
RESOLVER_VERSION = "fantasyxc-resolver-v11"
# Exact, operator-reviewed spelling differences in FantasyXC evidence. These
# are deliberately narrow aliases, not fuzzy matching.
REVIEWED_NAME_ALIASES = {
    # FantasyXC commonly shortens full registered names. These mappings were
    # reviewed against current FIS codes and Nordic Numbers history.
    normalized_name("Zach Jayne"): ("M", "18790", "Zachary Jayne"),
    normalized_name("Jakob Moch"): ("M", "19936", "Jakob Elias Moch"),
    normalized_name("JC Schoonmaker"): (
        "M",
        "9201",
        "James Clinton Schoonmaker",
    ),
    normalized_name("John Hagenbuch"): ("M", "12699", "Johnny Hagenbuch"),
    normalized_name("Ingrid Bergane Aabrekk"): (
        "L",
        "6828",
        "Ingrid Bergene Aabrekk",
    ),
    # FIS code 3501587. The older local ID 340 is a different, inactive
    # athlete with the same name.
    normalized_name("Gustaf Berglund"): ("M", "12178", "Gustaf Berglund"),
    # Local ID 6380 is an obsolete one-row identity; current history belongs
    # to the reviewed Nordic Numbers athlete 6639.
    normalized_name("Nadja Kälin"): ("L", "6639", "Nadja Kälin"),
}
# Exact source corrections reviewed by the operator. The Norwegian thread
# repeats Mattis Stenshagen as a 20K entrant in its continuation, while the
# authoritative selection is 10K only.
REVIEWED_RACE_ANNOTATION_OVERRIDES = {
    (
        "https://x.com/FantasyXC/status/2124952589322035618",
        "M",
        normalized_name("Mattis Stenshagen"),
    ): "10K",
}
POSITIVE_CUES = (
    "will be racing",
    "will race",
    "to race",
    "team selection",
    "announced",
    "line-up",
    "lineup",
    "roster",
    "represented by",
    "representing team",
    "following athletes",
    "presenting these athletes",
    "consists of",
    "companions are",
    "racing for",
    "selected",
    "race ready",
    "comeback",
    "contenders",
    "competing this weekend",
    "selection for",
    "colours in",
)
NEGATIVE_CUES = (
    "will not",
    "won't",
    "will miss",
    "miss out",
    "not travel",
    "out of",
    "out sick",
    "turns down racing",
    "pulling out",
    "withdraws",
    "withdrawn",
    "sits this weekend out",
    "as part of the coaching staff",
)
INJURY_CUES = ("injury", "injured", "rehab", "rehabilitat", "recover")


class FantasyXCResolveError(RuntimeError):
    """Feed evidence cannot be resolved safely."""


class _LineParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.lines: list[str] = []
        self._parts: list[str] = []

    def _flush(self) -> None:
        text = " ".join("".join(self._parts).split())
        if text:
            self.lines.append(text)
        self._parts = []

    def handle_starttag(self, tag: str, _attrs: list[tuple[str, str | None]]) -> None:
        if tag in {"br", "p", "div", "li"}:
            self._flush()

    def handle_endtag(self, tag: str) -> None:
        if tag in {"p", "div", "li"}:
            self._flush()

    def handle_data(self, data: str) -> None:
        self._parts.append(data)

    def close(self) -> None:
        super().close()
        self._flush()


@dataclass(frozen=True)
class _Event:
    sex: str
    race_id: str
    distance: str


def _sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _stable_id(prefix: str, value: dict[str, Any]) -> str:
    content = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return f"{prefix}:{_sha256(content)}"


def _json_bytes(value: Any) -> bytes:
    return (json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n").encode()


def _atomic_write(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
        temporary = Path(handle.name)
    os.replace(temporary, path)


def html_lines(value: str) -> list[str]:
    parser = _LineParser()
    parser.feed(value)
    parser.close()
    return parser.lines


def _timestamp(value: object, *, label: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError as exc:
        raise FantasyXCResolveError(f"{label} has an invalid timestamp") from exc
    if parsed.tzinfo is None:
        raise FantasyXCResolveError(f"{label} timestamp has no timezone")
    return parsed


def _read_feed(path: Path, logical_date: date) -> tuple[dict[str, Any], bytes]:
    try:
        content = path.read_bytes()
        document = json.loads(content)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FantasyXCResolveError(f"cannot read normalized feed: {exc}") from exc
    if not isinstance(document, dict) or document.get("schema_version") != ITEMS_SCHEMA:
        raise FantasyXCResolveError("unsupported normalized feed schema")
    if document.get("logical_date") != logical_date.isoformat():
        raise FantasyXCResolveError("normalized feed logical date does not match")
    if document.get("status") != "candidate_review":
        raise FantasyXCResolveError("normalized feed must remain candidate_review")
    if document.get("publication") != {"status": "disabled"}:
        raise FantasyXCResolveError("normalized feed publication must be disabled")
    if not isinstance(document.get("items"), list):
        raise FantasyXCResolveError("normalized feed items must be a list")
    return document, content


def _weekend_context(
    schedule: Path, logical_date: date
) -> tuple[list[_Event], tuple[str, ...]]:
    rows, _ignored = select_normal_weekend(schedule, logical_date)
    events = [
        _Event(row["Sex"], validate_startlist_url(row["Startlist"]), row["Distance"])
        for row in rows
    ]
    venues = tuple(sorted({row["City"].strip() for row in rows if row["City"].strip()}))
    if not venues:
        raise FantasyXCResolveError("weekend schedule has no venue")
    return events, venues


def _mentions_venue(text: str, venues: tuple[str, ...]) -> bool:
    tokens = normalized_name(text)
    for venue in venues:
        wanted = normalized_name(venue)
        if wanted and any(
            tokens[index : index + len(wanted)] == wanted
            for index in range(len(tokens) - len(wanted) + 1)
        ):
            return True
    return False


def _race_ids(line: str, sex: str, events: list[_Event]) -> tuple[list[str], str | None]:
    annotations = re.findall(r"\(([^()]*)\)", line)
    if not annotations:
        return ["*"], None
    tokens: set[str] = set()
    for annotation in annotations:
        tokens.update(part.strip().lower() for part in annotation.split("+") if part.strip())
    wanted: set[str] = set()
    unknown: list[str] = []
    for token in tokens:
        if token in {"s", "sprint"}:
            wanted.add("sprint")
        elif re.fullmatch(r"\d+(?:\.\d+)?k", token):
            wanted.add(token[:-1].lstrip("0") or "0")
        else:
            unknown.append(token)
    if unknown:
        return [], f"unknown race annotation: {', '.join(sorted(unknown))}"
    def distance_key(value: str) -> str:
        try:
            number = float(value)
        except ValueError:
            return value.lower()
        return str(int(number)) if number.is_integer() else str(number)

    matches: set[str] = set()
    missing: list[str] = []
    for wanted_distance in sorted(wanted):
        distance_matches = {
            event.race_id
            for event in events
            if event.sex == sex
            and (
                (wanted_distance == "sprint" and event.distance.lower() == "sprint")
                or distance_key(event.distance) == wanted_distance
            )
        }
        if not distance_matches:
            missing.append(wanted_distance)
        matches.update(distance_matches)
    if missing:
        return [], "race annotation did not match the weekend schedule: " + ", ".join(missing)
    return sorted(matches, key=int), None


def _candidate_athletes(
    line: str,
    sex: str | None,
    athletes: dict[tuple[str, str], CanonicalAthlete],
    chronology_keys: set[tuple[str, str]],
) -> list[tuple[str, CanonicalAthlete, str]]:
    line_tokens = set(normalized_name(re.sub(r"\([^)]*\)", " ", line)))
    matches: dict[tuple[str, str], tuple[CanonicalAthlete, str]] = {}
    for (athlete_sex, athlete_id), athlete in athletes.items():
        if sex and athlete_sex != sex:
            continue
        name_tokens = set(normalized_name(athlete.name))
        if len(name_tokens) >= 2 and name_tokens <= line_tokens:
            matches[(athlete_sex, athlete_id)] = (
                athlete,
                (
                    "exact_canonical_name_tokens"
                    if (athlete_sex, athlete_id) in chronology_keys
                    else "exact_full_history_name_tokens"
                ),
            )
    for alias_tokens, (athlete_sex, athlete_id, canonical_name) in (
        REVIEWED_NAME_ALIASES.items()
    ):
        if sex and athlete_sex != sex:
            continue
        if not set(alias_tokens) <= line_tokens:
            continue
        athlete = athletes.get((athlete_sex, athlete_id))
        if athlete is None or athlete.name != canonical_name:
            raise FantasyXCResolveError(
                "reviewed FantasyXC name alias does not match canonical history: "
                f"{athlete_sex}/{athlete_id} {canonical_name!r}"
            )
        # Remove other identities with this exact canonical name. This makes a
        # reviewed local-ID binding decisive without discarding other distinct
        # athlete names that may share the same evidence line.
        canonical_tokens = normalized_name(canonical_name)
        matches = {
            key: match
            for key, match in matches.items()
            if key == (athlete_sex, athlete_id)
            or normalized_name(match[0].name) != canonical_tokens
        }
        matches[(athlete_sex, athlete_id)] = (athlete, "reviewed_source_alias")
    # A longer overlapping full name dominates a shorter canonical alias, while
    # distinct athlete names on the same roster line remain separate matches.
    if matches:
        tokens = {
            key: set(normalized_name(athlete.name))
            for key, (athlete, _method) in matches.items()
        }
        dominated = {
            key
            for key, name_tokens in tokens.items()
            if any(name_tokens < other_tokens for other_tokens in tokens.values())
        }
        matches = {
            key: match
            for key, match in matches.items()
            if key not in dominated
        }
    return [
        (key[0], athlete, method)
        for key, (athlete, method) in sorted(matches.items())
    ]


def _looks_name_like(line: str) -> bool:
    stripped = re.sub(r"\([^)]*\)", "", line).strip(" .:-")
    words = re.findall(r"[A-Za-zÀ-ÖØ-öø-ÿ'’-]+", stripped)
    lower = stripped.lower()
    return (
        2 <= len(words) <= 5
        and not lower.startswith(("source", "photo", "read more", "more info"))
        and all(word[0].isupper() for word in words)
        and not any(cue in lower for cue in POSITIVE_CUES + NEGATIVE_CUES + INJURY_CUES)
    )


def _split_pure_name_list(line: str) -> list[str]:
    """Split comma-separated roster names without splitting ordinary prose."""

    section = re.fullmatch(r"((?:men|women|ladies)\s*:)\s*(.*)", line, re.I)
    prefix = section.group(1) if section else ""
    value = section.group(2) if section else line
    parts = [part.strip() for part in value.split(",")]
    if len(parts) < 2 or not all(_looks_name_like(part) for part in parts):
        return [line]
    if prefix:
        parts[0] = f"{prefix} {parts[0]}"
    return parts


def closed_national_selections(items, events, athletes, resolve_line, relevant_status_ids, native_aliases=None):
    """Derive exclusions only from complete, verified country/sex selections.

    This does not infer individual event participation for named members. A
    later explicit claim can supersede the exclusion and official startlists
    retain their existing precedence in the input builder.
    """
    countries = {
        'Norway': ('norwegian', ('NOR', 'Norway')),
        'Sweden': ('swedish', ('SWE', 'Sweden')),
        'Finland': ('finland', ('FIN', 'Finland')),
        'Italy': ('italians', ('ITA', 'Italy')),
        'France': ('french', ('FRA', 'France')),
        'Germany': ('german', ('GER', 'Germany')),
        'Czechia': ('czech', ('CZE', 'Czechia', 'Czech Republic')),
    }
    complete_cues = ('consists of', 'is as follows', 'following athletes',
                     'these are the', 'full roster', 'complete selection',
                     'complete roster', 'final selection', 'entire team')
    partial_pattern = re.compile(
        r'\b(?:so far|partial|provisional|preliminary|incomplete|not complete|'
        r'not final|more to follow|more names to come|first names)\b',re.I)

    groups = {}
    for item in items:
        if item['status_id'] not in relevant_status_ids:
            continue
        root = item.get('verified_thread_root_id')
        if root:
            groups.setdefault(root, []).append(item)
    latest = {}
    for group in groups.values():
        group = sorted(group, key=lambda x: (_timestamp(x['published_at'],label='selection time'),x['status_id']))
        # A partial qualifier in any captured continuation defeats closure;
        # parent-only completeness cannot override a later unfinished-list cue.
        if any(partial_pattern.search(' '.join(html_lines(str(
                item.get('description_html',''))))) for item in group):
            continue
        snapshots = []
        current = None
        for item in group:
            lines = [part for line in html_lines(str(item.get('description_html','')))
                     for part in _split_pure_name_list(line)]
            heading = ' '.join(lines).casefold()
            country = [name for name,(word,_aliases) in countries.items()
                       if re.search(r'\b'+word+r'\b',heading)
                       and (any(cue in heading for cue in complete_cues)
                            or re.search(r'\bdefending the .+ colours in .+ are\b',heading)
                            or re.search(r'\bcompeting this weekend .+ are\b',heading))]
            if country and not any(re.search(r'\b'+word+r'\b',heading) for word in
                                   ('partial','provisional','preliminary','some')):
                if len(country) != 1:
                    raise FantasyXCResolveError('ambiguous complete national selection')
                current = [country[0], []]
                snapshots.append(current)
            if current is not None:
                current[1].append((item,lines))
        for country, records in snapshots:
            sex = None
            scopes = {}
            pending = False
            for item, lines in records:
                for line in lines:
                    section = re.fullmatch(r'(men|women|ladies)\s*:\s*(.*)',line,re.I)
                    if section:
                        if pending:
                            raise FantasyXCResolveError('incomplete national selection continuation')
                        sex = 'M' if section.group(1).lower()=='men' else 'L'
                        scopes.setdefault(sex,{'members':set(),'names':[],'items':[]})
                        line = section.group(2).strip()
                        if not line:
                            continue
                    if line.strip() == '(...)':
                        if sex is not None:
                            pending = True
                        continue
                    stripped = re.sub(r'\([^)]*\)','',line).strip(' .:-')
                    words = re.findall(r"[^\W\d_]+(?:[’'-][^\W\d_]+)*",stripped,re.UNICODE)
                    name_line = (2 <= len(words) <= 7 and all(
                        word[0].isupper() or word in {'de','di','van','von'} for word in words))
                    if sex is None or not name_line or stripped.casefold().startswith('source'):
                        continue
                    matches = resolve_line(line,sex,item)
                    if len(matches) != 1 or matches[0][0] != sex:
                        raise FantasyXCResolveError('unresolved member of complete national selection')
                    _sex, athlete, _method = matches[0]
                    if (not isinstance(athlete.nation,str) or
                        athlete.nation.strip().casefold() not in {
                            alias.casefold() for alias in countries[country][1]}):
                        raise FantasyXCResolveError(
                            'member country contradicts complete national selection')
                    scope = scopes[sex]
                    scope['members'].add(athlete.athlete_id)
                    alias = (native_aliases or {}).get((sex,athlete.athlete_id))
                    if alias:
                        scope['members'].add(alias)
                    scope['names'].append(line)
                    scope['items'].append(item)
                    pending = False
            if pending:
                raise FantasyXCResolveError('incomplete national selection continuation')
            for sex, scope in scopes.items():
                if not scope['members']:
                    raise FantasyXCResolveError('empty complete national selection: '+country+' '+sex)
                stamp = max(_timestamp(item['published_at'],label='selection time') for item in scope['items'])
                key = country, sex
                if key in latest and stamp == latest[key][0] and scope['members'] != latest[key][1]['members']:
                    raise FantasyXCResolveError('conflicting complete national selections')
                if key not in latest or stamp > latest[key][0]:
                    latest[key] = stamp, scope
    result = []
    for (country,sex), (_stamp,scope) in sorted(latest.items()):
        source_item = max(scope['items'],key=lambda x: (_timestamp(x['published_at'],label='selection time'),x['status_id']))
        for (athlete_sex, athlete_id), athlete in sorted(athletes.items()):
            if athlete_sex != sex or athlete.nation not in countries[country][1] or athlete_id in scope['members']:
                continue
            result.append({
                'sex':sex,'canonical_athlete_id':athlete_id,'canonical_name':athlete.name,
                'suggested_status':'excluded',
                'race_ids':[event.race_id for event in events if event.sex==sex],
                'source_url':source_item['source_url'],'observed_at':source_item['published_at'],
                'evidence_text':'Complete '+country+' '+sex+' selection: '+ '; '.join(scope['names']),
                'identity_match_method':'closed_national_selection','confidence':'high',
            })
    return result


def apply_closed_selection_exclusions(proposed, exclusions):
    """Latest exact event or wildcard claim wins over an older closed list."""
    for exclusion in exclusions:
        for race_id in exclusion['race_ids']:
            key = (exclusion['sex'],exclusion['canonical_athlete_id'],race_id)
            later = [row for old_key,row in proposed.items()
                     if old_key[:2]==key[:2] and old_key[2] in {'*',race_id}
                     and _timestamp(row['observed_at'],label='claim time') >=
                         _timestamp(exclusion['observed_at'],label='selection time')]
            if not later:
                proposed[key] = {**exclusion,'race_ids':[race_id]}


def resolve_feed(
    *,
    feed_items: Path,
    men_chrono: Path,
    ladies_chrono: Path,
    men_identity_history: Path | None = None,
    ladies_identity_history: Path | None = None,
    schedule: Path,
    logical_date: date,
    output_path: Path,
    report_path: Path,
) -> dict[str, Any]:
    """Write deterministic candidates and review exceptions; never reviewed input."""

    feed, feed_bytes = _read_feed(feed_items, logical_date)
    chronology_athletes, _name_index, _names_by_id = load_history(
        men_chrono, ladies_chrono
    )
    if (men_identity_history is None) != (ladies_identity_history is None):
        raise FantasyXCResolveError(
            "men and ladies full identity histories must be supplied together"
        )
    athletes = chronology_athletes
    if men_identity_history is not None and ladies_identity_history is not None:
        full_history_athletes, _full_name_index, _full_names_by_id = load_history(
            men_identity_history, ladies_identity_history
        )
        # The complete FIS histories expand identity coverage only. For an ID
        # already present in the A-tier chronology, its chronology record stays
        # authoritative. No rating or prediction values are read here.
        athletes = {**full_history_athletes, **chronology_athletes}
    chronology_keys = set(chronology_athletes)
    events, venues = _weekend_context(schedule, logical_date)
    items = sorted(feed["items"], key=lambda item: (item["published_at"], item["status_id"]))
    proposed: dict[tuple[str, str, str], dict[str, Any]] = {}
    conflicts: set[tuple[str, str, str]] = set()
    latest_explicit_status: dict[tuple[str, str], str] = {}
    exceptions: list[dict[str, Any]] = []
    ignored_items: list[dict[str, str]] = []
    last_positive: datetime | None = None
    profile_graph = feed.get("source", {}).get("kind") == "profile_v2"
    by_status = {item["status_id"]:item for item in items}
    anchored_roots = {item.get("verified_thread_root_id") for item in items
        if item.get("verified_thread_root_id") and _mentions_venue(
            " ".join([str(item.get("title","")),str(item.get("description_html",""))]), venues)}
    relevant_status_ids = set()
    curated = source_bindings(logical_date)
    curated_proofs = {}

    def matches_for(line, sex, item):
        try:
            bound = match_source(curated, item=item, by_status=by_status, line=line,
                                 sex=sex, logical_date=logical_date, athletes=athletes)
        except SourceCurationError as exc:
            raise FantasyXCResolveError(str(exc)) from exc
        if bound is None:
            return _candidate_athletes(line,sex,athletes,chronology_keys)
        match_sex, identity, method, proof = bound
        athlete = CanonicalAthlete(**identity)
        scopes = {date(2026,12,4): ({('L','52092'),('L','52094'),('L','52098'),('M','52093'),('M','52095'),('M','52099')}, 'Trondheim'),
                  date(2026,12,12): ({('L','52102'),('L','52100'),('M','52103'),('M','52101')}, 'Davos')}
        expected, venue = scopes[logical_date]
        if set((event.sex,event.race_id) for event in events) != expected or venue not in venues:
            raise FantasyXCResolveError('curated identity outside exact target event scope')
        curated_proofs[(item['status_id'],match_sex,athlete.athlete_id)] = proof
        return [(match_sex,athlete,method)]

    for item_index, item in enumerate(items, start=1):
        label = f"feed item {item_index}"
        if not isinstance(item, dict):
            raise FantasyXCResolveError(f"{label} must be an object")
        published = _timestamp(item.get("published_at"), label=label)
        source_url = str(item.get("source_url", "")).strip()
        if not re.fullmatch(r"https://x\.com/FantasyXC/status/\d+", source_url):
            raise FantasyXCResolveError(f"{label} has an unsupported source URL")
        lines = [
            evidence_line
            for html_line in html_lines(str(item.get("description_html", "")))
            for evidence_line in _split_pure_name_list(html_line)
        ]
        combined = " ".join([str(item.get("title", "")), *lines]).lower()
        positive_context = any(cue in combined for cue in POSITIVE_CUES)
        exact_athlete_present = any(
            matches_for(line, None, item)
            for line in lines
        )
        explicitly_anchored = _mentions_venue(combined, venues)
        verified_anchor = bool(item.get("verified_thread_root_id") in anchored_roots)
        inherited_anchor = bool(
            not profile_graph and exact_athlete_present
            and last_positive is not None
            and published - last_positive <= timedelta(minutes=15)
        )
        if not explicitly_anchored and not inherited_anchor and not verified_anchor:
            ignored_items.append(
                {
                    "source_url": source_url,
                    "published_at": item["published_at"],
                    "reason": "post is not anchored to the target weekend venue",
                }
            )
            continue
        relevant_status_ids.add(item["status_id"])
        if verified_anchor and any(re.fullmatch(r"(?:men|women|ladies)\s*:\s*.*",line,re.I)
                                   or (re.search(r"\([^()]+\)",line)
                                       and _candidate_athletes(line,None,athletes,chronology_keys))
                                   for line in lines):
            positive_context = True
        # These exact source-post/person bindings include their reviewed roster
        # parent context. A verified source-root continuation need not repeat
        # its parent's Men/Women heading or annotate every entrant.
        if verified_anchor and any(
                proof_key[0] == item['status_id'] for proof_key in curated_proofs):
            positive_context = True
        # A continuation is already guarded by an exact known athlete, a
        # recent positive roster post, and the 15-minute thread window. It may
        # begin with an abbreviation or another unresolved name, so do not
        # require its first line to independently repeat a positive cue.
        continuation_has_section = any(
            re.fullmatch(r"(?:men|women|ladies)\s*:\s*.*", line, re.I)
            for line in lines
        )
        continuation_exact_lines = sum(
            bool(matches_for(line, None, item))
            for line in lines
        )
        if (inherited_anchor or verified_anchor) and (
            continuation_has_section or continuation_exact_lines >= 2
        ):
            positive_context = True
        first_line_is_section = bool(
            lines
            and re.fullmatch(r"(?:men|women|ladies)\s*:", lines[0], re.I)
        )
        first_line_is_exact_annotated_athlete = bool(
            lines
            and len(
                matches_for(lines[0], None, item)
            ) == 1
            and re.search(r"\([^()]+\)", lines[0])
        )
        first_line_is_exact_name_only = bool(
            lines
            and len(
                matches_for(lines[0], None, item)
            ) == 1
            and _looks_name_like(lines[0])
        )
        if (
            not positive_context
            and (
                first_line_is_section
                or first_line_is_exact_annotated_athlete
                or first_line_is_exact_name_only
            )
            and not profile_graph
            and last_positive is not None
            and published - last_positive <= timedelta(minutes=15)
        ):
            positive_context = True
        if positive_context:
            last_positive = published
        active_sex: str | None = None
        for line in lines:
            section = re.fullmatch(r"(men|women|ladies)\s*:\s*(.*)", line, re.I)
            if section:
                active_sex = "M" if section.group(1).lower() == "men" else "L"
                line = section.group(2).strip()
                if not line:
                    continue
            matches = matches_for(line, active_sex, item)
            if len(matches) > 1:
                lower = line.lower()
                names = {
                    tuple(normalized_name(athlete.name))
                    for _match_sex, athlete, _method in matches
                }
                name_tokens = {
                    token
                    for _match_sex, athlete, _method in matches
                    for token in normalized_name(athlete.name)
                }
                line_tokens = set(
                    normalized_name(re.sub(r"\([^)]*\)", " ", line))
                )
                explicit_shared_negative = any(
                    cue in lower for cue in NEGATIVE_CUES
                )
                pure_name_list = line_tokens <= name_tokens | {"and", "both"}
                if len(names) != len(matches) or not (
                    explicit_shared_negative or pure_name_list
                ):
                    exceptions.append({
                        "reason": "ambiguous canonical athlete match",
                        "source_url": source_url,
                        "published_at": item["published_at"],
                        "evidence_text": line,
                        "candidate_ids": [
                            athlete.athlete_id
                            for _sex, athlete, _method in matches
                        ],
                    })
                    continue
            if not matches:
                if positive_context and _looks_name_like(line):
                    exceptions.append({
                        "reason": "unknown athlete line",
                        "source_url": source_url,
                        "published_at": item["published_at"],
                        "evidence_text": line,
                        "sex": active_sex or "unknown",
                    })
                continue
            lower = line.lower()
            for match_sex, athlete, match_method in matches:
                if any(cue in lower for cue in NEGATIVE_CUES):
                    status = "excluded"
                elif any(cue in lower for cue in INJURY_CUES) and not any(
                    cue in lower for cue in POSITIVE_CUES
                ):
                    exceptions.append({
                        "reason": "injury prose has no explicit roster decision",
                        "source_url": source_url,
                        "published_at": item["published_at"],
                        "evidence_text": line,
                        "sex": match_sex,
                        "canonical_athlete_id": athlete.athlete_id,
                    })
                    continue
                elif (positive_context or any(cue in lower for cue in POSITIVE_CUES)
                      or re.search(r"\breplacing\b.*\bin the (?:\d+(?:\.\d+)?k|sprint)\b",lower)):
                    status = "confirmed"
                else:
                    exceptions.append({
                        "reason": "athlete mention has no explicit roster decision",
                        "relevance": "informational",
                        "source_url": source_url,
                        "published_at": item["published_at"],
                        "evidence_text": line,
                        "sex": match_sex,
                        "canonical_athlete_id": athlete.athlete_id,
                    })
                    continue
                latest_explicit_status[(match_sex, athlete.athlete_id)] = status
                override_annotation = REVIEWED_RACE_ANNOTATION_OVERRIDES.get(
                    (source_url, match_sex, normalized_name(athlete.name))
                )
                replacement = re.search(r"\breplacing\b.*\bin the (\d+(?:\.\d+)?k|sprint)\b",lower)
                annotation = override_annotation or (f"({replacement.group(1)})" if replacement else line)
                race_ids, race_error = _race_ids(annotation, match_sex, events)
                if race_error:
                    exceptions.append({
                        "reason": race_error,
                        "source_url": source_url,
                        "published_at": item["published_at"],
                        "evidence_text": line,
                        "sex": match_sex,
                        "canonical_athlete_id": athlete.athlete_id,
                    })
                    continue
                # A parenthesized selection is a complete named event subset,
                # unlike explicit additive wording (e.g. replacing Slind in 10K).
                # Retire the previous subset AND record omitted events as zeros;
                # source absence for other people/countries remains unknown.
                additive = bool(replacement or re.search(r"\b(?:also|adds?|added|addition|additionally)\b", lower))
                closed_subset = (status == "confirmed" and race_ids != ["*"]
                                 and bool(re.findall(r"\(([^()]*)\)", annotation)) and not additive)
                omitted = []
                if closed_subset:
                    had_prior_claim = any(key[:2] == (match_sex, athlete.athlete_id) for key in proposed)
                    for old_key in list(proposed):
                        if old_key[:2] == (match_sex, athlete.athlete_id):
                            del proposed[old_key]
                    if had_prior_claim:
                        omitted = [event.race_id for event in events if event.sex == match_sex and event.race_id not in race_ids]
                for race_id in [*race_ids, *omitted]:
                    claim_status = "excluded" if race_id in omitted else status
                    key = (match_sex, athlete.athlete_id, race_id)
                    candidate = {
                        "sex": match_sex,
                        "canonical_athlete_id": athlete.athlete_id,
                        "canonical_name": athlete.name,
                        "suggested_status": claim_status,
                        "race_ids": [race_id],
                        "source_url": source_url,
                        "observed_at": item["published_at"],
                        "evidence_text": line,
                        "identity_match_method": match_method,
                        "confidence": "high",
                    }
                    proof = curated_proofs.get((item['status_id'],match_sex,athlete.athlete_id))
                    if proof is not None:
                        candidate['source_identity_curation'] = proof
                    # Chronological iteration retains the latest evidence for
                    # this exact claim, including a repeated same-status update.
                    proposed[key] = candidate

    # Complete national selections close only their covered country/sex scope.
    # Use the unchanged prediction chronology universe, never allocate identities.
    apply_closed_selection_exclusions(proposed, closed_national_selections(
        items, events, chronology_athletes, matches_for, relevant_status_ids,
        {(sex,aid):'fis:'+proof['identity']['fis_competitor_id']
         for (_status,sex,aid),proof in curated_proofs.items()}))

    # A later wildcard statement governs older per-event claims; a later
    # event-specific claim can override that wildcard for only its own event.
    wildcard = {(sex,aid):row for (sex,aid,race),row in proposed.items() if race=="*"}
    for key,candidate in list(proposed.items()):
        if key[2] == "*":
            continue
        general = wildcard.get(key[:2])
        if general and general["suggested_status"] != candidate["suggested_status"] and \
                general["observed_at"] >= candidate["observed_at"]:
            del proposed[key]
    decided_athletes = set(latest_explicit_status)
    exceptions = [
        exception
        for exception in exceptions
        if not (
            exception["reason"] == "injury prose has no explicit roster decision"
            and (exception.get("sex"), exception.get("canonical_athlete_id"))
            in decided_athletes
        )
    ]
    for key in conflicts:
        proposed.pop(key, None)
    specific_decisions = {
        (sex, athlete_id, status)
        for (sex, athlete_id, race_id), candidate in proposed.items()
        if race_id != "*"
        for status in (candidate["suggested_status"],)
    }
    for key, candidate in list(proposed.items()):
        sex, athlete_id, race_id = key
        if race_id == "*" and (
            sex, athlete_id, candidate["suggested_status"]
        ) in specific_decisions:
            del proposed[key]
    grouped: dict[tuple[str, ...], dict[str, Any]] = {}
    for row in proposed.values():
        group_key = (
            row["sex"],
            row["canonical_athlete_id"],
            row["suggested_status"],
            row["source_url"],
            row["observed_at"],
            row["evidence_text"],
        )
        if group_key not in grouped:
            grouped[group_key] = {**row, "race_ids": []}
        grouped[group_key]["race_ids"].extend(row["race_ids"])
    candidates = sorted(
        grouped.values(),
        key=lambda row: (row["sex"], row["canonical_name"], row["race_ids"]),
    )
    for row in candidates:
        row["race_ids"] = sorted(set(row["race_ids"]), key=lambda value: (value != "*", value))
        row["candidate_id"] = _stable_id("candidate", row)
    for exception in exceptions:
        exception["exception_id"] = _stable_id("exception", exception)
    document = {
        "schema_version": CANDIDATES_SCHEMA,
        "resolver_version": RESOLVER_VERSION,
        "status": "candidate_review",
        "logical_date": logical_date.isoformat(),
        "weekend_context": {"venues": list(venues)},
        "publication": {"status": "disabled"},
        "source": {"path": str(feed_items), "sha256": _sha256(feed_bytes)},
        "schedule_sha256": _sha256(schedule.read_bytes()),
        "candidates": candidates,
        "review_exceptions": exceptions,
        "ignored_items": ignored_items,
        "relevant_status_ids": sorted(relevant_status_ids),
    }
    output_bytes = _json_bytes(document)
    _atomic_write(output_path, output_bytes)
    report = {
        "schema_version": REPORT_SCHEMA,
        "resolver_version": RESOLVER_VERSION,
        "status": "candidate_review",
        "logical_date": logical_date.isoformat(),
        "weekend_context": {"venues": list(venues)},
        "publication": {"status": "disabled"},
        "candidate_count": len(candidates),
        "exception_count": len(exceptions),
        "conflict_count": len(conflicts),
        "ignored_item_count": len(ignored_items),
        "inputs": {"feed_items_sha256": _sha256(feed_bytes)},
        "outputs": {str(output_path): {"sha256": _sha256(output_bytes)}},
    }
    _atomic_write(report_path, _json_bytes(report))
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--feed-items", required=True, type=Path)
    parser.add_argument("--men-chrono", required=True, type=Path)
    parser.add_argument("--ladies-chrono", required=True, type=Path)
    parser.add_argument("--men-identity-history", type=Path)
    parser.add_argument("--ladies-identity-history", type=Path)
    parser.add_argument("--schedule", required=True, type=Path)
    parser.add_argument("--logical-date", required=True, type=date.fromisoformat)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--report", required=True, type=Path)
    args = parser.parse_args()
    report = resolve_feed(
        feed_items=args.feed_items,
        men_chrono=args.men_chrono,
        ladies_chrono=args.ladies_chrono,
        men_identity_history=args.men_identity_history,
        ladies_identity_history=args.ladies_identity_history,
        schedule=args.schedule,
        logical_date=args.logical_date,
        output_path=args.output,
        report_path=args.report,
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
