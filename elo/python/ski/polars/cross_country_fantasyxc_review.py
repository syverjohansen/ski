#!/usr/bin/env python3
"""Review FantasyXC roster candidates before creating an accepted overlay."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import tempfile
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from cross_country_announced_rosters import (
    AUTOMATED_SCHEMA_VERSION,
    SCHEMA_VERSION as ANNOUNCED_SCHEMA,
    load_announced_rosters,
)
from cross_country_fantasyxc_resolve import CANDIDATES_SCHEMA, RESOLVER_VERSION
from cross_country_fantasyxc_feed import (FantasyXCFeedError, verify_reply_graph, parse_profile, parse_thread, validate_profile_url, ITEMS_SCHEMA, REPORT_SCHEMA as FEED_REPORT_SCHEMA, MAX_FEED_BYTES, MAX_THREAD_BYTES, MAX_THREAD_REQUESTS, MAX_CAPTURE_BYTES, merge_reply_observations, unresolved_reply_terminals)
from cross_country_results_identity import load_history, normalized_name, CanonicalAthlete
from cross_country_source_identity_curation import (bindings as source_bindings, check_claim, match_source, METHOD as CURATED_METHOD, CONTEXT_METHOD, SourceCurationError, is_scoped_claim, replay_curations, validate_overlay, SOURCE_INSPECTION_SCHEMA, inspection_markers, validate_inspection_markers)

REVIEW_SCHEMA = "nordicnumbers.cross-country-announced-roster-review/v1"
TEMPLATE_STATUS = "draft_review"
REVIEWED_STATUS = "reviewed"
AUTOMATION_POLICY_VERSION = "fantasyxc-auto-roster-v3"
AUTOMATIC_IDENTITY_METHODS = frozenset(
    {
        "exact_canonical_name_tokens",
        "exact_full_history_name_tokens",
        "reviewed_source_alias",
        "closed_national_selection",
        CURATED_METHOD, CONTEXT_METHOD,
    }
)


def _prediction_identity_index(
    path: Path | None,
) -> dict[tuple[str, str], dict[str, str]]:
    """Index only unambiguous ledger identities by sex and normalized name."""

    if path is None:
        return {}
    try:
        with path.open(newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            fields = set(reader.fieldnames or ())
            required = {
                "sex",
                "name",
                "prediction_athlete_id",
                "fis_competitor_id",
                "fis_code",
            }
            if missing := sorted(required - fields):
                raise FantasyXCReviewError(
                    f"prediction ledger is missing fields: {missing}"
                )
            identities: dict[tuple[str, str], dict[str, str] | None] = {}
            for line, row in enumerate(reader, start=2):
                sex = str(row["sex"]).strip().upper()
                name = normalized_name(str(row["name"]))
                competitor_id = str(row["fis_competitor_id"]).strip()
                fis_code = str(row["fis_code"]).strip()
                prediction_id = str(row["prediction_athlete_id"]).strip()
                if sex not in {"M", "L"} or not name or not fis_code:
                    raise FantasyXCReviewError(
                        f"prediction ledger line {line} has incomplete identity"
                    )
                if not competitor_id or prediction_id != f"fis:{competitor_id}":
                    raise FantasyXCReviewError(
                        f"prediction ledger line {line} has unstable identity"
                    )
                identity = {
                    "prediction_athlete_id": prediction_id,
                    "fis_competitor_id": competitor_id,
                    "fis_code": fis_code,
                }
                key = (sex, name)
                existing = identities.get(key)
                if existing is None and key in identities:
                    continue
                if existing is not None and existing != identity:
                    identities[key] = None
                else:
                    identities[key] = identity
    except OSError as exc:
        raise FantasyXCReviewError(f"cannot read prediction ledger: {exc}") from exc
    return {key: value for key, value in identities.items() if value is not None}


class FantasyXCReviewError(RuntimeError):
    """Candidate review is incomplete, stale, or internally inconsistent."""


def _sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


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


def _validate_output(path: Path, sources: tuple[Path, ...]) -> Path:
    resolved = path.expanduser().resolve()
    if resolved in {source.expanduser().resolve() for source in sources}:
        raise FantasyXCReviewError("review output cannot overwrite an input")
    return resolved


def _read_object(path: Path, *, label: str) -> tuple[dict[str, Any], bytes]:
    try:
        content = path.read_bytes()
        value = json.loads(content)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FantasyXCReviewError(f"cannot read {label}: {exc}") from exc
    if not isinstance(value, dict):
        raise FantasyXCReviewError(f"{label} must be a JSON object")
    return value, content


def _candidate_document(
    path: Path, *, logical_date: date
) -> tuple[dict[str, Any], bytes]:
    document, content = _read_object(path, label="candidate artifact")
    if document.get("schema_version") != CANDIDATES_SCHEMA:
        raise FantasyXCReviewError("unsupported candidate schema")
    if document.get("resolver_version") != RESOLVER_VERSION:
        raise FantasyXCReviewError("unsupported candidate resolver version")
    if document.get("logical_date") != logical_date.isoformat():
        raise FantasyXCReviewError("candidate logical date does not match")
    if document.get("status") != "candidate_review":
        raise FantasyXCReviewError("candidate artifact must remain candidate_review")
    if document.get("publication") != {"status": "disabled"}:
        raise FantasyXCReviewError("candidate publication must remain disabled")
    for field, prefix in (("candidates", "candidate"), ("review_exceptions", "exception")):
        rows = document.get(field)
        if not isinstance(rows, list):
            raise FantasyXCReviewError(f"candidate artifact {field} must be a list")
        ids = [str(row.get(f"{prefix}_id", "")) for row in rows if isinstance(row, dict)]
        if len(ids) != len(rows) or any(not value.startswith(f"{prefix}:") for value in ids):
            raise FantasyXCReviewError(f"candidate artifact {field} has invalid IDs")
        if len(ids) != len(set(ids)):
            raise FantasyXCReviewError(f"candidate artifact {field} has duplicate IDs")
    return document, content


def create_review_template(
    *, candidates_path: Path, logical_date: date, output_path: Path
) -> dict[str, Any]:
    """Create a complete pending checklist bound to one candidate checksum."""

    output_path = _validate_output(output_path, (candidates_path,))
    candidates, content = _candidate_document(candidates_path, logical_date=logical_date)
    review = {
        "schema_version": REVIEW_SCHEMA,
        "status": TEMPLATE_STATUS,
        "logical_date": logical_date.isoformat(),
        "publication": {"status": "disabled"},
        "candidate_source": {
            "path": str(candidates_path),
            "sha256": _sha256(content),
        },
        "reviewer": "",
        "reviewed_at": "",
        "candidate_decisions": [
            {
                "candidate_id": row["candidate_id"],
                "decision": "pending",
                "note": "",
            }
            for row in candidates["candidates"]
        ],
        "exception_decisions": [
            {
                "exception_id": row["exception_id"],
                "decision": "pending",
                "note": "",
            }
            for row in candidates["review_exceptions"]
        ],
    }
    _atomic_write(output_path, _json_bytes(review))
    return review


def _timezone_timestamp(value: object, *, label: str) -> str:
    text = str(value).strip()
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise FantasyXCReviewError(f"{label} must be an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise FantasyXCReviewError(f"{label} must include a timezone")
    return text


def _decisions(
    rows: object,
    *,
    id_field: str,
    expected_ids: set[str],
    allowed: set[str],
) -> dict[str, dict[str, str]]:
    if not isinstance(rows, list):
        raise FantasyXCReviewError(f"{id_field} decisions must be a list")
    decisions: dict[str, dict[str, str]] = {}
    for index, row in enumerate(rows, start=1):
        if not isinstance(row, dict):
            raise FantasyXCReviewError(f"{id_field} decision {index} must be an object")
        item_id = str(row.get(id_field, "")).strip()
        decision = str(row.get("decision", "")).strip()
        note = str(row.get("note", "")).strip()
        if item_id not in expected_ids:
            raise FantasyXCReviewError(f"unknown {id_field}: {item_id}")
        if item_id in decisions:
            raise FantasyXCReviewError(f"duplicate {id_field}: {item_id}")
        if decision not in allowed:
            raise FantasyXCReviewError(f"invalid decision for {item_id}: {decision}")
        decisions[item_id] = {"decision": decision, "note": note}
    missing = expected_ids - set(decisions)
    if missing:
        raise FantasyXCReviewError(f"missing decisions for {sorted(missing)}")
    return decisions


def promote_review(
    *,
    candidates_path: Path,
    review_path: Path,
    men_chrono: Path,
    ladies_chrono: Path,
    logical_date: date,
    output_path: Path,
) -> dict[str, Any]:
    """Promote only explicitly accepted candidates to the reviewed contract."""

    output_path = _validate_output(
        output_path,
        (candidates_path, review_path, men_chrono, ladies_chrono),
    )
    candidates, candidate_content = _candidate_document(
        candidates_path, logical_date=logical_date
    )
    review, _review_content = _read_object(review_path, label="review artifact")
    if review.get("schema_version") != REVIEW_SCHEMA:
        raise FantasyXCReviewError("unsupported review schema")
    if review.get("status") != REVIEWED_STATUS:
        raise FantasyXCReviewError("review artifact status must be reviewed")
    if review.get("logical_date") != logical_date.isoformat():
        raise FantasyXCReviewError("review logical date does not match")
    if review.get("publication") != {"status": "disabled"}:
        raise FantasyXCReviewError("review publication must remain disabled")
    source = review.get("candidate_source")
    if not isinstance(source, dict) or source.get("sha256") != _sha256(candidate_content):
        raise FantasyXCReviewError("review is not bound to this candidate artifact")
    reviewer = str(review.get("reviewer", "")).strip()
    if not reviewer:
        raise FantasyXCReviewError("reviewer is required")
    reviewed_at = _timezone_timestamp(review.get("reviewed_at"), label="reviewed_at")

    candidates_by_id = {row["candidate_id"]: row for row in candidates["candidates"]}
    exceptions_by_id = {
        row["exception_id"]: row for row in candidates["review_exceptions"]
    }
    candidate_decisions = _decisions(
        review.get("candidate_decisions"),
        id_field="candidate_id",
        expected_ids=set(candidates_by_id),
        allowed={"accepted", "rejected"},
    )
    exception_decisions = _decisions(
        review.get("exception_decisions"),
        id_field="exception_id",
        expected_ids=set(exceptions_by_id),
        allowed={"acknowledged", "deferred"},
    )
    for exception_id, decision in exception_decisions.items():
        if not decision["note"]:
            raise FantasyXCReviewError(
                f"review exception {exception_id} requires a note"
            )
    for candidate_id, decision in candidate_decisions.items():
        if decision["decision"] == "rejected" and not decision["note"]:
            raise FantasyXCReviewError(
                f"rejected candidate {candidate_id} requires a note"
            )

    entries = []
    for candidate_id, candidate in candidates_by_id.items():
        if candidate_decisions[candidate_id]["decision"] != "accepted":
            continue
        entries.append(
            {
                "sex": candidate["sex"],
                "canonical_athlete_id": candidate["canonical_athlete_id"],
                "status": candidate["suggested_status"],
                "race_ids": candidate["race_ids"],
                "source_url": candidate["source_url"],
                "observed_at": candidate["observed_at"],
            }
        )
    if not entries:
        raise FantasyXCReviewError("review accepted no roster candidates")
    output = {
        "schema_version": ANNOUNCED_SCHEMA,
        "status": "reviewed",
        "logical_date": logical_date.isoformat(),
        "publication": {"status": "disabled"},
        "review": {
            "reviewer": reviewer,
            "reviewed_at": reviewed_at,
            "candidate_sha256": _sha256(candidate_content),
            "accepted": len(entries),
            "rejected": sum(
                decision["decision"] == "rejected"
                for decision in candidate_decisions.values()
            ),
            "exceptions_acknowledged": len(exception_decisions),
        },
        "entries": sorted(
            entries,
            key=lambda row: (
                row["sex"],
                row["canonical_athlete_id"],
                row["race_ids"],
            ),
        ),
    }
    athletes, _name_index, _names_by_id = load_history(men_chrono, ladies_chrono)
    output_bytes = _json_bytes(output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        dir=output_path.parent,
        delete=False,
    ) as handle:
        handle.write(output_bytes)
        handle.flush()
        os.fsync(handle.fileno())
        temporary = Path(handle.name)
    try:
        load_announced_rosters(
            temporary,
            logical_date=logical_date,
            athletes=athletes,
        )
        os.replace(temporary, output_path)
    finally:
        temporary.unlink(missing_ok=True)
    return output


def auto_promote_candidates(
    *,
    candidates_path: Path,
    men_chrono: Path,
    ladies_chrono: Path,
    men_identity_history: Path,
    ladies_identity_history: Path,
    prediction_ledger: Path | None = None,
    participation_only: bool = False,
    logical_date: date,
    output_path: Path,
) -> dict[str, Any]:
    """Promote deterministic candidates and retain every uncertainty.

    This is not a publication action. It creates the versioned roster overlay
    consumed before official FIS startlists exist. Unknown or unsafe candidates
    are recorded under ``unresolved`` and therefore remain governed by the
    historical/quota fallback.
    """

    if type(participation_only) is not bool:
        raise FantasyXCReviewError('participation_only must be a boolean')
    if participation_only and prediction_ledger is not None:
        raise FantasyXCReviewError('inspection does not read prediction-ledger/rating inputs')
    sources = (
        candidates_path,
        men_chrono,
        ladies_chrono,
        men_identity_history,
        ladies_identity_history,
    ) + ((prediction_ledger,) if prediction_ledger is not None else ())
    output_path = _validate_output(output_path, sources)
    candidates, candidate_content = _candidate_document(
        candidates_path, logical_date=logical_date
    )
    chronology, _name_index, _names_by_id = load_history(
        men_chrono, ladies_chrono
    )
    full_history, _full_name_index, _full_names_by_id = load_history(
        men_identity_history, ladies_identity_history
    )
    athletes = {**full_history, **chronology}
    prediction_identities = _prediction_identity_index(prediction_ledger)

    entries: list[dict[str, Any]] = []
    eligibility_holds = []
    unresolved: list[dict[str, Any]] = [
        {"kind": "review_exception", **row}
        for row in candidates["review_exceptions"]
    ]
    curated = source_bindings(logical_date)
    for candidate in candidates["candidates"]:
        binding = None
        if candidate.get('identity_match_method') in {CURATED_METHOD,CONTEXT_METHOD} or is_scoped_claim(curated,candidate):
            try: binding = check_claim(curated,candidate)
            except SourceCurationError as exc: raise FantasyXCReviewError(str(exc)) from exc
        key = (candidate.get("sex"), candidate.get("canonical_athlete_id"))
        known_athlete = athletes.get(key)
        if binding is not None:
            identity_only = CanonicalAthlete(key[1],binding['canonical_name'],binding['canonical_nation'])
            if known_athlete is not None and known_athlete != identity_only:
                raise FantasyXCReviewError('current history metadata contradicts scoped identity')
            known_athlete = known_athlete or identity_only
            # Identity registry expansion only; chronology membership is unchanged.
            athletes[key] = known_athlete
        prediction_ready_athlete = chronology.get(key)
        identity_method = candidate.get("identity_match_method")
        ledger_identity = None
        if known_athlete is not None:
            ledger_identity = prediction_identities.get(
                (str(key[0]), normalized_name(known_athlete.name))
            )
        if binding is not None and ledger_identity is not None:
            native = binding['identity']
            expected_native = {'prediction_athlete_id':'fis:'+native['fis_competitor_id'],
                               'fis_competitor_id':native['fis_competitor_id'],'fis_code':native['fis_code']}
            if ledger_identity != expected_native:
                raise FantasyXCReviewError('curated native identity conflicts with prediction ledger')
        if (
            candidate.get("confidence") != "high"
            or identity_method not in AUTOMATIC_IDENTITY_METHODS
            or known_athlete is None
            or (not participation_only and prediction_ready_athlete is None and ledger_identity is None)
        ):
            unresolved.append(
                {
                    "kind": "candidate_not_automatically_eligible",
                    "candidate_id": candidate.get("candidate_id", ""),
                    "sex": candidate.get("sex", ""),
                    "canonical_athlete_id": candidate.get(
                        "canonical_athlete_id", ""
                    ),
                    "canonical_name": candidate.get("canonical_name", ""),
                    "canonical_nation": (
                        known_athlete.nation if known_athlete is not None else ""
                    ),
                    "suggested_status": candidate.get("suggested_status", ""),
                    "race_ids": candidate.get("race_ids", []),
                    "source_url": candidate.get("source_url", ""),
                    "observed_at": candidate.get("observed_at", ""),
                    "evidence_text": candidate.get("evidence_text", ""),
                    "identity_match_method": identity_method or "",
                    "confidence": candidate.get("confidence", ""),
                    "source_identity_curation": candidate.get('source_identity_curation'),
                    "identity_resolved": binding is not None,
                    "prediction_readiness": "HOLD_missing_supplied_chronology_or_validated_ledger" if binding is not None else None,
                    "reason": (
                        "resolved source identity lacks supplied prediction chronology or validated ledger route"
                        if binding is not None and prediction_ready_athlete is None and ledger_identity is None else
                        "candidate is not present in accepted prediction history"
                        if known_athlete is not None
                        and prediction_ready_athlete is None
                        else "candidate failed automatic confidence or identity policy"
                    ),
                }
            )
            continue
        athlete = prediction_ready_athlete or known_athlete
        entry = {
                "sex": key[0],
                "canonical_athlete_id": athlete.athlete_id,
                "canonical_name": athlete.name,
                "canonical_nation": athlete.nation,
                "status": candidate["suggested_status"],
                "race_ids": candidate["race_ids"],
                "source_url": candidate["source_url"],
                "observed_at": candidate["observed_at"],
                "identity_match_method": identity_method,
            }
        if binding is not None:
            entry['source_identity_curation'] = candidate['source_identity_curation']
            native = binding['identity']
            entry.update(prediction_athlete_id='fis:'+native['fis_competitor_id'],
                         fis_competitor_id=native['fis_competitor_id'],fis_code=native['fis_code'])
        if participation_only:
            entry['prediction_readiness']={'supplied_chronology_identity_member':prediction_ready_athlete is not None,
                                          'features':None,'ledger':None,'actual_history_0_8':None}
            if prediction_ready_athlete is None:
                eligibility_holds.append({'sex':key[0],'canonical_athlete_id':key[1],
                    'reason':'no_supplied_prediction_chronology_identity_or_ledger_checked','features':None})
        elif prediction_ready_athlete is None:
            entry.update(ledger_identity or {})
            entry["rating_eligibility"] = "private_prediction_elo"
        entries.append(entry)
    output = {
        "schema_version": SOURCE_INSPECTION_SCHEMA if participation_only else AUTOMATED_SCHEMA_VERSION,
        "status": "source_inspection" if participation_only else "automated",
        "logical_date": logical_date.isoformat(),
        "publication": {"status": "disabled"},
        "automation": {
            "policy_version": AUTOMATION_POLICY_VERSION,
            "resolver_version": RESOLVER_VERSION,
            "candidate_sha256": _sha256(candidate_content),
            "accepted": len(entries),
            "unresolved": len(unresolved),
            "unresolved_behavior": "historical_quota_fallback",
            "official_fis_startlist_precedence": True,
        },
        "entries": sorted(
            entries,
            key=lambda row: (
                row["canonical_nation"],
                row["sex"],
                row["canonical_name"],
                row["race_ids"],
            ),
        ),
        "unresolved": unresolved,
    }
    if participation_only:
        output.update(inspection_markers())
        output['eligibility_holds']=eligibility_holds
    output_bytes = _json_bytes(output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=output_path.parent, delete=False) as handle:
        handle.write(output_bytes)
        handle.flush()
        os.fsync(handle.fileno())
        temporary = Path(handle.name)
    try:
        load_announced_rosters(
            temporary,
            logical_date=logical_date,
            athletes=athletes,
            participation_only=participation_only,
        )
        os.replace(temporary, output_path)
    finally:
        temporary.unlink(missing_ok=True)
    return output


def validate_participation_handoff(*, feed_report_path: Path, feed_items_path: Path,
        candidates_path: Path, announced_path: Path, schedule_path: Path,
        logical_date: date, as_of: date, not_before: str, output_path: Path,
        participation_only: bool = False, accepted_ski_repository: Path | None = None, now=lambda: datetime.now(UTC)) -> dict[str, Any]:
    """Block public fantasy when current-run evidence cannot support its masks.

    This validates a dependency, not worldwide roster completeness. Countries or
    people with no source claim remain unknown; they are never inferred absent.
    No model or publication action occurs. Every blocked receipt is retained.
    """
    sources=(feed_report_path,feed_items_path,candidates_path,announced_path,schedule_path)
    output_path=_validate_output(output_path,sources)
    reasons=[];facts={};input_hashes={}
    try:
        feed_report,report_raw=_read_object(feed_report_path,label="feed report")
        input_hashes["feed_report"]=_sha256(report_raw)
        feed,feed_raw=_read_object(feed_items_path,label="feed items")
        input_hashes["feed_items"]=_sha256(feed_raw)
        candidates,candidate_raw=_candidate_document(candidates_path,logical_date=logical_date)
        input_hashes["candidates"]=_sha256(candidate_raw)
        announced,announced_raw=_read_object(announced_path,label="announced roster")
        input_hashes["announced_roster"]=_sha256(announced_raw)
        validate_inspection_markers(announced,participation_only)
        schedule_raw=schedule_path.read_bytes()
        input_hashes["schedule"]=_sha256(schedule_raw)
        start=datetime.fromisoformat(not_before.replace("Z","+00:00"))
        captured=datetime.fromisoformat(feed_report["retrieved_at"].replace("Z","+00:00"))
        current=now()
        if start.tzinfo is None or captured.tzinfo is None or current.tzinfo is None:
            raise FantasyXCReviewError("freshness timestamps need timezones")
        if not start <= captured <= current:
            raise FantasyXCReviewError("not a fresh current-run acquisition")
        if (current-captured).total_seconds()>24*60*60:
            raise FantasyXCReviewError("acquisition exceeds the freshness ceiling")
        if feed["logical_date"]!=logical_date.isoformat() or feed_report["logical_date"]!=logical_date.isoformat():
            raise FantasyXCReviewError("acquisition logical date mismatch")
        if feed["as_of"]!=as_of.isoformat() or feed_report["as_of"]!=as_of.isoformat():
            raise FantasyXCReviewError("stale as-of evidence")
        if (feed["status"]!="candidate_review" or feed_report["status"]!="candidate_review"
                or feed["publication"]!={"status":"disabled"}):
            raise FantasyXCReviewError("invalid acquisition result")
        if feed_report["outputs"][feed_items_path.name]["sha256"]!=_sha256(feed_raw):
            raise FantasyXCReviewError("feed output byte binding mismatch")
        if feed_report["source"]!=feed["source"] or candidates["source"]["sha256"]!=_sha256(feed_raw):
            raise FantasyXCReviewError("candidate/source byte binding mismatch")
        if candidates["schedule_sha256"]!=_sha256(schedule_raw):
            raise FantasyXCReviewError("candidate schedule byte binding mismatch")
        if feed.get("schema_version")!=ITEMS_SCHEMA or feed_report.get("schema_version")!=FEED_REPORT_SCHEMA:
            raise FantasyXCReviewError("unrecognized acquisition schema")
        validate_profile_url(feed["source"]["url"])
        capture=feed["source"]["capture_validation"]
        if feed["source"]["kind"]!="profile_v2" or capture["profile_requested"] is not True:
            raise FantasyXCReviewError("complete profile acquisition required, not a legacy cached feed")
        if capture["missing_self_parent_links"] or capture["incomplete_continuation_status_ids"]:
            raise FantasyXCReviewError("observed self-reply acquisition is incomplete")
        if not feed["items"] or not candidates.get("relevant_status_ids"):
            raise FantasyXCReviewError("no target-weekend source evidence")
        # Replay only bounded public-source parsing from the exact consumed raw
        # snapshots. No history/identity/model loader or network is invoked.
        raw_path=feed_items_path.parent/"fantasyxc-profile.json"
        with raw_path.open("rb") as handle:
            profile_raw=handle.read(MAX_FEED_BYTES+1)
        if len(profile_raw)>MAX_FEED_BYTES or _sha256(profile_raw)!=feed["source"]["sha256"]:
            raise FantasyXCReviewError("raw profile byte binding mismatch")
        input_hashes["raw_profile"]=_sha256(profile_raw)
        original_items=parse_profile(profile_raw,logical_date=logical_date,as_of=as_of,lookback_days=14)
        replay={item["status_id"]:item for item in original_items}
        threads=feed["source"]["threads"]
        reply_contexts=feed["source"].get("reply_contexts",[])
        if type(reply_contexts) is not list or len(threads)+len(reply_contexts)>MAX_THREAD_REQUESTS:
            raise FantasyXCReviewError("thread count exceeds bounded capture contract")
        source_bytes=len(profile_raw)
        for thread in threads:
            status_id=thread["status_id"]
            if not isinstance(status_id,str) or not status_id.isdigit():
                raise FantasyXCReviewError("invalid captured thread role")
            raw_path=feed_items_path.parent/"threads"/f"fantasyxc-thread-{status_id}.json"
            with raw_path.open("rb") as handle:
                raw=handle.read(MAX_THREAD_BYTES+1)
            if len(raw)>MAX_THREAD_BYTES or _sha256(raw)!=thread["sha256"]:
                raise FantasyXCReviewError("raw thread byte binding mismatch")
            source_bytes+=len(raw)
            if source_bytes>MAX_CAPTURE_BYTES:
                raise FantasyXCReviewError("capture source byte cap exceeded")
            input_hashes["thread:"+status_id]=_sha256(raw)
            for item in parse_thread(raw,seed_status_id=status_id,logical_date=logical_date,as_of=as_of,lookback_days=14):
                replay[item["status_id"]]=merge_reply_observations(replay.get(item["status_id"]), item)
        unrelated_context_holds=[]
        if reply_contexts:
            if capture.get("public_reply_context_requested") is not True:
                raise FantasyXCReviewError("public reply context was not explicitly requested")
            from cross_country_fantasyxc_reply_context import parse_reply_context, ReplyContextError, status_url
            seen_contexts=set()
            for context in reply_contexts:
                if type(context) is not dict or set(context)!={"status_id","url","sha256","bytes","media_type"}:
                    raise FantasyXCReviewError("unknown public reply context role")
                ident=context["status_id"]
                if type(ident) is not str or not __import__('re').fullmatch(r'[0-9]+',ident) or ident in seen_contexts:
                    raise FantasyXCReviewError("invalid/duplicate public reply context ID")
                seen_contexts.add(ident)
                if context["url"]!=status_url(ident) or context["media_type"]!="text/html" or type(context["bytes"]) is not int:
                    raise FantasyXCReviewError("public reply context URL/media/size mismatch")
                path=feed_items_path.parent/"reply-contexts"/f"fantasyxc-public-{ident}.html"
                with path.open('rb') as handle:raw=handle.read(MAX_THREAD_BYTES+1)
                source_bytes+=len(raw)
                if len(raw)>MAX_THREAD_BYTES or source_bytes>MAX_CAPTURE_BYTES or len(raw)!=context['bytes'] or _sha256(raw)!=context['sha256']:
                    raise FantasyXCReviewError("public reply context byte binding/cap mismatch")
                input_hashes['reply_context:'+ident]=_sha256(raw)
                try:proof=parse_reply_context(raw,focal_status_id=ident,items=list(replay.values()),logical_date=logical_date,as_of=as_of)
                except ReplyContextError as exc:
                    if ident in candidates["relevant_status_ids"]:
                        raise FantasyXCReviewError("public reply context replay: "+str(exc)) from exc
                    unrelated_context_holds.append({'status_id':ident,'reason':str(exc),'roster_claim_adopted':False})
                    continue
                item=replay[ident]
                item['source_observed_other_reply_ids']=sorted(set(item.get('source_observed_other_reply_ids',[]))|set(proof['other_reply_ids']))
        if ('lookup_count' in capture and capture['lookup_count']!=len(threads)+len(reply_contexts)) or ('source_bytes' in capture and capture['source_bytes']!=source_bytes):
            raise FantasyXCReviewError("capture budget receipt mismatch")
        verify_reply_graph(list(replay.values()))
        semantic_fields=("status_id","source_url","published_at","title","description_html",
                         "self_reply_to_status_id","source_reply_count","source_observed_other_reply_ids","verified_thread_root_id")
        if len(feed["items"])!=len(replay) or any(
                item["status_id"] not in replay or any(item.get(key)!=replay[item["status_id"]].get(key)
                    for key in semantic_fields) for item in feed["items"]):
            raise FantasyXCReviewError("normalized source differs from consumed raw profile/threads")
        # Recompute graph closure from normalized source fields. A claimed
        # capture flag cannot substitute for the actual observed relationships.
        graph=[dict(item) for item in feed["items"]]
        if verify_reply_graph(graph):
            raise FantasyXCReviewError("unclosed observed source parents")
        roots={item["status_id"]:item.get("verified_thread_root_id") for item in graph}
        for item in feed["items"]:
            if item.get("verified_thread_root_id")!=roots[item["status_id"]]:
                raise FantasyXCReviewError("forged source thread context")
        children={item.get("self_reply_to_status_id") for item in graph}
        if any("(...)" in f"{item['title']} {item['description_html']}" and item["status_id"] not in children for item in graph):
            raise FantasyXCReviewError("unclosed continuation marker")
        unresolved = unresolved_reply_terminals(graph)
        if capture.get("unresolved_reply_terminal_status_ids") != unresolved:
            raise FantasyXCReviewError("reply coverage receipt differs from consumed source")
        if set(unresolved) & set(candidates["relevant_status_ids"]):
            raise FantasyXCReviewError("target-relevant reply-bearing terminal is unresolved")
        if (announced.get("schema_version")!=(SOURCE_INSPECTION_SCHEMA if participation_only else AUTOMATED_SCHEMA_VERSION)
                or announced.get("status")!=("source_inspection" if participation_only else "automated")
                or announced.get("logical_date")!=logical_date.isoformat()
                or announced.get("publication")!={"status":"disabled"}
                or announced.get("automation",{}).get("candidate_sha256")!=_sha256(candidate_raw)
                or announced.get("automation",{}).get("resolver_version")!=RESOLVER_VERSION):
            raise FantasyXCReviewError("announced handoff byte/version binding mismatch")
        if not announced.get("entries"):
            raise FantasyXCReviewError("empty announced handoff cannot qualify fantasy")
        curated = source_bindings(logical_date)
        try:
            replay_curations(curated,candidates,feed,logical_date)
            eligible_keys = None
            if len(announced["entries"]) != len(candidates["candidates"]):
                # Check exact omission claims before opening any eligibility inputs;
                # this empty set is structural preflight, never eligibility authority.
                try:
                    validate_overlay(curated,candidates,announced,eligible_keys=frozenset())
                except SourceCurationError as exc:
                    raise SourceCurationError("announced roster omits complete candidate claims: " + str(exc)) from exc
                from cross_country_prediction_eligibility import normal_prefix_eligibility
                metadata = json.loads((announced_path.parent.parent / "run_metadata.json").read_text())
                eligible_keys, eligibility_proof = normal_prefix_eligibility(
                    schedule_path, announced_path.parent.parent / "history-preparation.json", logical_date,
                    source_revision=metadata["ski_commit"], source_repository=accepted_ski_repository)
                facts["prediction_history_eligibility"] = eligibility_proof
            validate_overlay(curated,candidates,announced,eligible_keys=eligible_keys)
            from cross_country_source_identity_curation import claim_partition
            partition = claim_partition(candidates, announced)
            facts["claim_partition"] = partition
        except (KeyError,SourceCurationError) as exc:
            raise FantasyXCReviewError('curated source replay: '+str(exc)) from exc
        candidate_exceptions=[row for row in candidates["review_exceptions"] if row.get("relevance")!="informational"]
        def signature(row,status):
            return (row["sex"],row["canonical_athlete_id"],row[status],tuple(row["race_ids"]),row["source_url"],row["observed_at"])
        expected=[signature(row,"suggested_status") for row in candidates["candidates"]]
        supplied=[signature(row,"status") for row in announced["entries"]]
        certified = partition["omission_claims"] if eligible_keys is not None else []
        accounted = supplied + [signature(row,"suggested_status") for row in certified]
        if len(set(accounted))!=len(accounted) or set(expected)!=set(accounted):
            raise FantasyXCReviewError("announced claims differ from the complete candidate partition")
        certified_ids = {row["candidate_id"] for row in certified}
        blocking=candidate_exceptions+[row for row in announced["unresolved"]
            if row.get("relevance")!="informational" and row.get("candidate_id") not in certified_ids]
        if blocking:
            raise FantasyXCReviewError("unresolved target-weekend roster evidence")
        country={}
        for row in announced["entries"]:
            key=row["canonical_nation"]+"/"+row["sex"]
            bucket=country.setdefault(key,{"event_specific_entries":0,"weekend_only_entries":0,"excluded_entries":0})
            bucket["excluded_entries" if row["status"]=="excluded" else
                   "weekend_only_entries" if row["race_ids"]==["*"] else "event_specific_entries"]+=1
        facts={**facts,"captured_at":feed_report["retrieved_at"],
               "unrelated_reply_context_holds":unrelated_context_holds,"source_kind":feed["source"]["kind"],
               "countries":country,"accepted_entries":len(announced["entries"]),
               "informational_items":len(announced["unresolved"]),
               "unknown_country_or_person_means_absent":False,
               "all_countries_or_all_athletes_confirmed":False,
               "freshness_basis":"current-run producer clock and consumed source hashes, not independent timing certification"}
    except (OSError,ValueError,KeyError,TypeError,FantasyXCReviewError,FantasyXCFeedError) as exc:
        reasons.append(str(exc))
    receipt={"schema_version":"nordicnumbers.cross-country-participation-dependency/v1",
             "logical_date":logical_date.isoformat(),"as_of":as_of.isoformat(),
             "status":"blocked" if reasons else "validated_current_run_evidence",
             "public_fantasy_blocked":bool(reasons),"reasons":reasons,"facts":facts,
             "inputs":input_hashes,
             "publication":{"status":"disabled"}}
    if participation_only:
        receipt.update(inspection_markers())
        receipt['status']='blocked' if reasons else 'validated_source_identity_inspection'
        receipt['public_fantasy_blocked']=True
        receipt['eligibility_holds']=announced.get('eligibility_holds',[]) if 'announced' in locals() else []
    _atomic_write(output_path,_json_bytes(receipt))
    if reasons:
        raise FantasyXCReviewError("participation dependency blocked: "+"; ".join(reasons))
    return receipt


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    template = subparsers.add_parser("template")
    template.add_argument("--candidates", required=True, type=Path)
    template.add_argument("--logical-date", required=True, type=date.fromisoformat)
    template.add_argument("--output", required=True, type=Path)
    promote = subparsers.add_parser("promote")
    promote.add_argument("--candidates", required=True, type=Path)
    promote.add_argument("--review", required=True, type=Path)
    promote.add_argument("--men-chrono", required=True, type=Path)
    promote.add_argument("--ladies-chrono", required=True, type=Path)
    promote.add_argument("--logical-date", required=True, type=date.fromisoformat)
    promote.add_argument("--output", required=True, type=Path)
    automatic = subparsers.add_parser("auto-promote")
    automatic.add_argument("--candidates", required=True, type=Path)
    automatic.add_argument("--men-chrono", required=True, type=Path)
    automatic.add_argument("--ladies-chrono", required=True, type=Path)
    automatic.add_argument("--men-identity-history", required=True, type=Path)
    automatic.add_argument("--ladies-identity-history", required=True, type=Path)
    automatic.add_argument("--prediction-ledger", type=Path)
    automatic.add_argument("--participation-only", action="store_true")
    automatic.add_argument("--logical-date", required=True, type=date.fromisoformat)
    automatic.add_argument("--output", required=True, type=Path)
    validate = subparsers.add_parser("validate-handoff")
    for flag in ("feed-report","feed-items","candidates","announced","schedule","output"):
        validate.add_argument("--"+flag,required=True,type=Path)
    validate.add_argument("--logical-date",required=True,type=date.fromisoformat)
    validate.add_argument("--as-of",required=True,type=date.fromisoformat)
    validate.add_argument("--not-before",required=True)
    validate.add_argument("--participation-only",action="store_true")
    validate.add_argument("--accepted-ski-repository",type=Path)
    args = parser.parse_args()
    if args.command == "validate-handoff":
        result = validate_participation_handoff(feed_report_path=args.feed_report,
            feed_items_path=args.feed_items,candidates_path=args.candidates,
            announced_path=args.announced,schedule_path=args.schedule,
            logical_date=args.logical_date,as_of=args.as_of,not_before=args.not_before,
            output_path=args.output,participation_only=args.participation_only,accepted_ski_repository=args.accepted_ski_repository)
    elif args.command == "template":
        result = create_review_template(
            candidates_path=args.candidates,
            logical_date=args.logical_date,
            output_path=args.output,
        )
    elif args.command == "promote":
        result = promote_review(
            candidates_path=args.candidates,
            review_path=args.review,
            men_chrono=args.men_chrono,
            ladies_chrono=args.ladies_chrono,
            logical_date=args.logical_date,
            output_path=args.output,
        )
    else:
        result = auto_promote_candidates(
            candidates_path=args.candidates,
            men_chrono=args.men_chrono,
            ladies_chrono=args.ladies_chrono,
            men_identity_history=args.men_identity_history,
            ladies_identity_history=args.ladies_identity_history,
            prediction_ledger=args.prediction_ledger,
            participation_only=args.participation_only,
            logical_date=args.logical_date,
            output_path=args.output,
        )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
