"""Conditional Alpine suffix repair, isolated versioned bundles only.

Default CLI validates inputs without rating calculations or output. Candidate
execution needs a separately pinned release receipt. Never modifies histories,
registries, aliases or the production active selection.
"""

from __future__ import annotations
import argparse
from contextlib import contextmanager
import copy
import csv
import io
import json
import os
import hashlib
import shutil
import tempfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from alpine_repair_common import (
    jsonl_bytes,
    RepairError,
    require,
    canonical_bytes,
    digest,
    object_hash,
    parse_json,
    pinned_bytes,
    pinned_json,
    relative_file,
    calendar,
    integer,
    finite,
    stamped,
    check_stamp,
)
from alpine_repair_identity import import_reviewed_bindings
from alpine_reconciliation_evidence import Reconciliation
from alpine_existing_primary_reconciliation import (
    check_plan as check_reconciled_plan,
    expanded_hashes,
    validate_field as validate_reconciled_field,
)
from alpine_history_stream import history_snapshot, CompatibilityProjection
from alpine_stream_checkpoint import (
    validate_stream_policy,
    saved_selected_sources,
    bind_saved_stream_descriptor,
    materialize_stream_checkpoint,
    validate_checkpoint_scope,
    REPRESENTATION as STREAM_REPRESENTATION,
)
from alpine_checkpoint_selection import load_authority, select_sources, saved_selection
import alpine_checkpoint_selection as checkpoint_selection
from alpine_archive_init import (
    validate_archive_authority,
    archive_state,
    root_record_hash,
    KIND as ARCHIVE_KIND,
    PROVENANCE as ARCHIVE_PROVENANCE,
)
from alpine_repair_admission import (
    prepare_admission,
    strict_vector,
    check_collisions,
    reservation_entries,
)
import alpine_declared_cohort as declared
from alpine_results_gap import MissingRace
from alpine_two_run_results import parse_two_run_results, update_ordered_ratings
from alpine_results_elo_replay import (
    STREAMS,
    PREVIOUS_COLUMNS,
    calculate_k_factors,
    stream_includes,
)

PLAN_SCHEMA = "nordicnumbers.alpine-persisted-repair-plan/v1"
BUNDLE_SCHEMA = "nordicnumbers.alpine-repair-bundle/v1"
SEASON = 2027
PROVENANCE = "accepted_checkpoint_conditional_uncertified"
EVENT_FIELDS = (
    "event_id",
    "source_namespace",
    "source_event_id",
    "stage",
    "sex",
    "date",
    "season",
    "race",
    "discipline",
)


def source_code_sha256():
    names = (
        "alpine_declared_cohort.py",
        "alpine_repair_common.py",
        "alpine_reconciliation_constants.py",
        "alpine_reconciliation_evidence.py",
        "alpine_existing_primary_reconciliation.py",
        "alpine_history_stream.py",
        "alpine_archive_init.py",
        "alpine_stream_checkpoint.py",
        "alpine_checkpoint_selection.py",
        "alpine_repair_identity.py",
        "alpine_repair_admission.py",
        "alpine_persisted_repair.py",
        "alpine_two_run_results.py",
        "alpine_results_elo_replay.py",
        "alpine_results_backfill.py",
        "alpine_results_gap.py",
    )
    return object_hash(
        {name: digest(Path(__file__).with_name(name).read_bytes()) for name in names}
    )


def read_plan(path, expected_sha256):
    data = path.read_bytes()
    require(
        digest(data) == expected_sha256,
        "repair plan hash differs from external approval",
    )
    p = parse_json(data)
    require(
        (p["schema_version"] == PLAN_SCHEMA and p["season"] == SEASON)
        or (p["schema_version"] == declared.PLAN_SCHEMA and type(p["season"]) is int and p["season"] > 0),
        "unsupported repair plan/season",
    )
    require(
        p["source_code_sha256"] == source_code_sha256(),
        "source code does not match pinned plan",
    )
    require(
        p["rating_policy"] == "existing_formula_corrected_full_suffix",
        "unreviewed K policy",
    )
    require(
        p["generation_provenance"] == PROVENANCE,
        "unsupported generation provenance claim",
    )
    if p["schema_version"] == declared.PLAN_SCHEMA:
        declared.load(p, path.parent)
    return p


def plan_season(plan):
    if plan["schema_version"] == declared.PLAN_SCHEMA:
        return declared.season(plan)
    require(plan["schema_version"] == PLAN_SCHEMA and plan["season"] == SEASON, "unsupported legacy plan season")
    return SEASON


def history_input(
    ref, root, sex, *, selected_ids=None, spool_directory=None, retain_prefix=True, season=SEASON, retain_checkpoint_records=False
):
    required = {
        "Date",
        "Season",
        "Race",
        "ID",
        "Sex",
        "Event",
        "Distance",
        "Place",
        "Exp",
        *STREAMS,
        *PREVIOUS_COLUMNS.values(),
    }
    return history_snapshot(
        ref,
        root,
        sex,
        required,
        season,
        calendar,
        integer,
        selected_ids=selected_ids,
        spool_directory=spool_directory,
        retain_prefix=retain_prefix,
        retain_checkpoint_records=retain_checkpoint_records,
    )


def event_metadata(gap, *, season=SEASON):
    u = urlparse(gap.results_url)
    q = parse_qs(u.query)
    require(
        u.scheme == "https"
        and u.netloc == "www.fis-ski.com"
        and u.path == "/DB/general/results.html"
        and q.get("sectorcode") == ["AL"]
        and len(q.get("raceid", [])) == 1,
        "official event namespace required",
    )
    rid = str(integer(q["raceid"][0], "FIS event ID", 1))
    calendar(gap.date)
    require(
        gap.sex in ("M", "L")
        and gap.season == season
        and gap.distance in ("Slalom", "Giant Slalom"),
        "unsupported event scope",
    )
    return {
        "event_id": f"FIS:AL:race:{rid}:final:{gap.sex}",
        "source_namespace": "FIS:AL",
        "source_event_id": rid,
        "stage": "final",
        "sex": gap.sex,
        "date": gap.date,
        "season": gap.season,
        "race": gap.race,
        "discipline": gap.distance,
        "city": gap.city,
        "country": gap.country,
    }


def checked_ratings(values):
    return strict_vector(values, STREAMS)


def checkpoint(
    histories,
    admissions,
    admission_sha,
    *,
    selected_keys=None,
    stream_descriptors=None,
    source_selection=None,
    season=SEASON,
):
    stream_by_key = {
        (d["sex"], d["canonical_athlete_id"]): d for d in (stream_descriptors or [])
    }
    if source_selection is not None:
        require(
            set(source_selection["selected"]) == set(stream_by_key),
            "selected source/stream descriptor key set differs",
        )
    if source_selection is not None:
        # Validate the COMPLETE reference set before the first numeric transform,
        # including keys in a later sex/identity iteration.
        proofs = {
            (d["sex"], d["canonical_athlete_id"]): d
            for d in source_selection["proof"]["records"]
        }
        require(
            len(proofs) == len(source_selection["proof"]["records"])
            and set(proofs) == set(stream_by_key),
            "selection proof key set differs",
        )
        for key, r in source_selection["selected"].items():
            d = stream_by_key[key]
            proof = proofs[key]
            require(
                proof["selected_source"] == d["selected_row"]
                and proof["selected_raw_record_sha256"] == r["sha256"]
                and proof["selected_source"]["csv_line"] == r["line"]
                and proof["selected_source"]["full_row_sha256"] == object_hash(r["row"])
                and proof["stream_references"]
                == {
                    stream: cell["last_accepted_prefix_stream_update"]
                    for stream, cell in d["cells"].items()
                },
                "selected references differ from independently validated stream descriptor",
            )
    result = {}
    for sex, h in histories.items():
        latest = {}
        updates = {}
        selected_records = (
            [r for k, r in source_selection["selected"].items() if k[0] == sex]
            if source_selection is not None
            else h["prefix"]
        )
        proof_by_key = (
            {
                (d["sex"], d["canonical_athlete_id"]): d
                for d in source_selection["proof"]["records"]
            }
            if source_selection
            else {}
        )
        for r in selected_records:
            row = r["row"]
            key = (sex, row["ID"])
            if selected_keys is not None and key not in selected_keys:
                continue
            order = (row["Date"], int(row["Season"]), int(row["Race"]))
            previous = latest.get(key)
            if previous and order == previous[0]:
                require(
                    r["row"] == previous[1]["row"],
                    "conflicting checkpoint rows at identical order",
                )
            if previous is None or order > previous[0]:
                latest[key] = (order, r)
            if source_selection is not None:
                proof = proof_by_key[key]
                require(
                    proof["selected_source"]["full_row_sha256"] == object_hash(row)
                    and proof["selected_source"]["csv_line"] == r["line"]
                    and proof["selected_raw_record_sha256"] == r["sha256"],
                    "selected checkpoint proof changed before materialization",
                )
                for stream, ref in proof["stream_references"].items():
                    if ref is not None:
                        updates[(*key, stream)] = (None, ref["csv_line"])
            elif row["Event"] != "Offseason":
                for s in STREAMS:
                    if stream_includes(s, row["Distance"]):
                        update_key = (*key, s)
                        if update_key not in updates or order > updates[update_key][0]:
                            updates[update_key] = (order, r["line"])
        for key, (_, r) in sorted(latest.items()):
            row = r["row"]
            rollover = row["Event"] == "Offseason" and int(row["Season"]) == season - 1
            stream_descriptor = stream_by_key.get(key)
            provenance = None
            if stream_descriptor is not None:
                require(
                    stream_descriptor["selected_row"]["full_row_sha256"]
                    == object_hash(row)
                    and stream_descriptor["selected_row"]["csv_line"] == r["line"],
                    "materialized stream checkpoint source differs",
                )
                if source_selection is not None:
                    require(
                        proof_by_key[key]["selected_source"]
                        == stream_descriptor["selected_row"]
                        and proof_by_key[key]["stream_references"]
                        == {
                            stream: cell["last_accepted_prefix_stream_update"]
                            for stream, cell in stream_descriptor["cells"].items()
                        },
                        "selected references differ from independently validated stream descriptor",
                    )
                ratings, provenance = materialize_stream_checkpoint(stream_descriptor)
            else:
                ratings = {
                    s: finite(row[PREVIOUS_COLUMNS[s]], PREVIOUS_COLUMNS[s]) * 0.85
                    + 1300.0 * 0.15
                    if rollover
                    else finite(row[s], s)
                    for s in STREAMS
                }
            e = {
                "event_id": f"accepted-history:{h['sha256']}:line:{r['line']}",
                "source_namespace": "accepted-history",
                "source_event_id": f"{h['sha256']}:line:{r['line']}",
                "stage": "checkpoint",
                "sex": sex,
                "date": row["Date"],
                "season": int(row["Season"]),
                "race": int(row["Race"]),
                "discipline": row["Distance"],
            }
            result[key] = stamped(
                {
                    "sex": sex,
                    "canonical_athlete_id": key[1],
                    "ratings": checked_ratings(ratings),
                    "experience": integer(row["Exp"], "experience"),
                    "last_event": e,
                    "last_stream_update_keys": {
                        s: updates.get((*key, s), (None, None))[1] for s in STREAMS
                    },
                    "checkpoint_id": object_hash(
                        {
                            "sex": sex,
                            "source_history_sha256": h["sha256"],
                            "cutoff": f"Season<{season}",
                        }
                    ),
                    "source_row_identity": {
                        "history_sha256": h["sha256"],
                        "line": r["line"],
                    },
                    "source_row_sha256": r["sha256"],
                    "rollover_operation_receipt": {
                        "operation": "stored_Pelo*.85+1300*.15_once"
                        if rollover
                        else "stored_Elo_no_additional_discount",
                        "source_season": int(row["Season"]),
                        "source_event": row["Event"],
                        **(
                            {
                                "operation": "reviewed_mixed_source_transform",
                                "source_rule_sha256": stream_descriptor[
                                    "source_rule_sha256"
                                ],
                                "transform": stream_descriptor["transform"],
                                "applied_once": True,
                                "all_stream_inputs_observed": all(
                                    c["origin_tag"] == "observed_accepted_finite_cell"
                                    for c in provenance.values()
                                ),
                            }
                            if stream_descriptor
                            else {}
                        ),
                    },
                    "admission_receipt_sha256": None,
                    **(
                        {
                            "checkpoint_representation": STREAM_REPRESENTATION,
                            "stream_checkpoint_policy_sha256": stream_descriptor[
                                "policy_sha256"
                            ],
                            "stream_checkpoint_record_sha256": stream_descriptor[
                                "policy_record_sha256"
                            ],
                            "stream_checkpoint_metadata": stream_descriptor,
                            "stream_cell_provenance": provenance,
                        }
                        if stream_descriptor
                        else {}
                    ),
                },
                "state_sha256",
            )
    seen = set()
    for a in admissions:
        key = (a["sex"], a["canonical_athlete_id"])
        require(
            key not in result and key not in seen and key[0] in histories,
            "admission collides with checkpoint identity",
        )
        seen.add(key)
        require(
            a["kind"] == "reviewed_archive_state"
            and a["reviewed_policy_sha256"]
            and a["reviewed_decision_sha256"]
            and a["evidence_sha256"],
            "explicit reviewed state admission required",
        )
        require(
            a["initialization_policy"] == "reviewed_existing_rating_state",
            "reference initialization requires separate explicit policy/adapter",
        )
        e = a["last_event"]
        require(
            isinstance(e, dict) and all(k in e for k in EVENT_FIELDS),
            "actual prior rating event required",
        )
        calendar(e["date"])
        require(
            e["sex"] == key[0]
            and e["season"] < season
            and a["source_row_identity"]
            and a["source_row_sha256"],
            "prior rating-state evidence required",
        )
        result[key] = stamped(
            {
                "sex": key[0],
                "canonical_athlete_id": key[1],
                "ratings": checked_ratings(a["ratings"]),
                "experience": integer(a["experience"], "admission experience"),
                "last_event": e,
                "last_stream_update_keys": {s: None for s in STREAMS},
                "checkpoint_id": object_hash(a),
                "source_row_identity": a["source_row_identity"],
                "source_row_sha256": a["source_row_sha256"],
                "rollover_operation_receipt": {
                    "operation": "explicit_reviewed_admission_no_discount"
                },
                "admission_receipt_sha256": admission_sha,
            },
            "state_sha256",
        )
    return result


def prepare_inputs(
    plan,
    root,
    *,
    initialize_archive_states=False,
    initialize_stream_states=False,
    history_spool_root=None,
):
    """Read/validate only. Never calls rating update or K calculations."""
    season = plan_season(plan)
    cohort, cohort_bytes = declared.load(plan, root) if plan["schema_version"] == declared.PLAN_SCHEMA else (None, None)
    reconciliation = None
    if plan.get("identity_reconciliation") is not None:
        require(
            plan.get("newcomer_admission") is None,
            "reconciliation forbids N1/newcomer fallback",
        )
        reconciliation = Reconciliation(plan["identity_reconciliation"])
        check_reconciled_plan(plan, reconciliation)
    selected = None
    if plan.get("stream_checkpoint") is not None:
        require(
            plan["stream_checkpoint"]["policy"]["sha256"]
            != checkpoint_selection.STREAM_POLICY_SHA256
            or plan.get("checkpoint_selection") is not None,
            "reviewed stream scope requires checkpoint selection authority",
        )
        if reconciliation is not None:
            policy = reconciliation.S
        else:
            policy, _ = pinned_json(plan["stream_checkpoint"]["policy"], root)
            require(
                policy["schema_id"]
                != "nordicnumbers.root-alpine-stream-checkpoint-policy/v2",
                "expanded stream requires reconciliation AND selector",
            )
        selected = {(r["sex"], r["canonical_athlete_id"]) for r in policy["records"]}
    if cohort is not None:
        selected = declared.source_keys(cohort)
    histories = {
        sex: history_input(
            plan["histories"][sex],
            root,
            sex,
            selected_ids={cid for s, cid in selected if s == sex}
            if selected is not None
            else None,
            spool_directory=history_spool_root,
            season=season,
        )
        for sex in ("M", "L")
    }
    source_selection = None
    selection_files = {}
    if plan.get("checkpoint_selection") is not None:
        require(
            selected is not None,
            "scoped selection requires stream checkpoint authority",
        )
        selection_policy, selection_files = load_authority(
            plan["checkpoint_selection"], root, policy, reconciliation=reconciliation
        )
        source_selection = select_sources(
            histories,
            selection_policy,
            policy,
            STREAMS,
            authority_sha256=plan["checkpoint_selection"]["sha256"]
            if reconciliation is not None
            else None,
        )
    registry, observations, raw_performance, base = [], [], {}, {}
    local_keys, event_ids, row_counts = set(), set(), Counter()
    for spec in plan["events"]:
        gap = MissingRace(**spec["event"])
        event = event_metadata(gap, season=season)
        lk = (gap.sex, gap.season, gap.race)
        require(
            lk not in local_keys and event["event_id"] not in event_ids,
            "duplicate event/local mapping",
        )
        local_keys.add(lk)
        event_ids.add(event["event_id"])
        body, _ = pinned_bytes(spec["official_body"], root)
        candidate, _ = pinned_json(spec["candidate"], root)
        require(
            candidate["event"] == spec["event"]
            and candidate["source_sha256"] == digest(body),
            "candidate source/event binding differs",
        )
        parsed = parse_two_run_results(body, gap)

        def stripped(row):
            return {
                k: v
                for k, v in row.items()
                if k not in ("canonical_athlete_id", "canonical_resolution")
            }

        require(
            [stripped(r) for r in candidate["observations"]] == parsed["observations"],
            "candidate observations differ from official source parser",
        )
        require(
            [stripped(r) for r in candidate["classified_performance"]]
            == parsed["classified_performance"],
            "classified source projection differs",
        )
        registry.append(
            {
                **event,
                "source_sha256": digest(body),
                "parser_sha256": digest(
                    Path(__file__).with_name("alpine_two_run_results.py").read_bytes()
                ),
                "source_url": gap.results_url,
            }
        )
        for r in candidate["observations"]:
            cid = r.get("canonical_athlete_id")
            if cid:
                key = (gap.sex, r["fis_competitor_id"])
                b = {
                    "sex": gap.sex,
                    "source_namespace": "FIS:AL",
                    "fis_competitor_id": key[1],
                    "fis_code": r["fis_code"],
                    "canonical_athlete_id": str(cid),
                    "authority": "pinned_previously_reviewed_candidate_base",
                }
                require(
                    key not in base or base[key] == b,
                    "conflicting original source/canonical binding",
                )
                base[key] = b
            observations.append(
                {
                    **r,
                    **event,
                    "source_sha256": digest(body),
                    "parser_sha256": registry[-1]["parser_sha256"],
                }
            )
            row_counts["observations"] += 1
            row_counts["rating_eligible"] += r["elo_eligible"]
            row_counts["classified_performance"] += r["placing_points_eligible"]
    order = [(e["date"], e["sex"], e["race"]) for e in registry]
    require(order == sorted(order), "event registry must be globally chronological")
    for sex in ("M", "L"):
        seq = [e["race"] for e in registry if e["sex"] == sex]
        require(
            seq == list(range(1, len(seq) + 1)),
            "replacement suffix must start at race1 and be complete",
        )
    require(
        len(registry) == plan["expected"]["events"]
        and all(row_counts[k] == plan["expected"][k] for k in row_counts),
        "frozen scope count mismatch",
    )
    identity_map, identity_sha = import_reviewed_bindings(
        plan["identity"], root, list(base.values())
    )
    if reconciliation is not None:
        identity_map = reconciliation.binding(identity_map)
        identity_sha = digest(jsonl_bytes(identity_map))
    cold_states = {}
    newcomer_binding = None
    if plan.get("newcomer_admission") is not None:
        newcomer_binding, cold_state = prepare_admission(
            plan["newcomer_admission"],
            root,
            observations,
            identity_map,
            STREAMS,
            plan["source_code_sha256"],
        )
        identity_map = sorted(
            [*identity_map, newcomer_binding],
            key=lambda b: (b["sex"], b["fis_competitor_id"]),
        )
        identity_sha = digest(jsonl_bytes(identity_map))
        cold_states[(cold_state["sex"], cold_state["canonical_athlete_id"])] = (
            cold_state
        )
    bindings = {(b["sex"], b["fis_competitor_id"]): b for b in identity_map}
    seen = set()
    for r in observations:
        b = bindings.get((r["sex"], r["fis_competitor_id"]))
        if b:
            require(b["fis_code"] == r["fis_code"], "FIS page/code binding conflict")
        cid = b["canonical_athlete_id"] if b else None
        require(
            cid is not None or not r["elo_eligible"],
            "unresolved eligible identity blocks entire build",
        )
        r["canonical_athlete_id"] = cid
        r["identity_map_sha256"] = identity_sha
        r.pop("canonical_resolution", None)
        # Nullable fields in persisted interface are JSON null, never synthetic0.
        for f in (
            "official_place",
            "run1_time",
            "run2_time",
            "total_time",
            "elo_order",
            "elo_group",
        ):
            if r[f] == "":
                r[f] = None
        if cid:
            key = (r["event_id"], r["sex"], cid)
            require(key not in seen, "duplicate canonical event member")
            seen.add(key)
    for sex, h in histories.items():
        bylocal = {e["race"]: e for e in registry if e["sex"] == sex}
        for record in h["suffix"]:
            row = record["row"]
            e = bylocal.get(int(row["Race"]))
            require(
                e
                and row["Date"] == e["date"]
                and row["Distance"] == e["discipline"]
                and row["City"] == e["city"]
                and row["Country"] == e["country"]
                and row["Event"] == (cohort["event_labels"][e["event_id"]] if cohort is not None else "World Cup"),
                "accepted suffix event not in frozen registry",
            )
            key = (e["event_id"], sex, row["ID"])
            require(
                key not in raw_performance,
                "duplicate accepted classified event identity",
            )
            integer(row["Place"], "official classified place", 1)
            raw_performance[key] = row
    classified_keys = {
        (r["event_id"], r["sex"], r["canonical_athlete_id"])
        for r in observations
        if r["placing_points_eligible"]
    }
    require(
        classified_keys == set(raw_performance),
        "classified event/athlete membership differs from accepted suffix",
    )
    for r in observations:
        if r["placing_points_eligible"]:
            row = raw_performance[(r["event_id"], r["sex"], r["canonical_athlete_id"])]
            require(
                int(row["Place"]) == r["official_place"],
                "official classified place changed",
            )
    admission, _ = pinned_json(plan["state_admissions"], root)
    require(
        admission["schema_version"] == "nordicnumbers.alpine-state-admissions/v1",
        "unknown state admission schema",
    )
    # Per-record policy/decision authority must come from separately pinned files.
    authority, _ = pinned_json(plan["state_admission_authority"], root)
    require(
        admission["records"] == authority["approved_records"],
        "state admissions differ from external reviewed authority",
    )
    require(
        authority["phase"] == "state_admission_review"
        and authority["identity_map_sha256"] == identity_sha,
        "state admission authority binding mismatch",
    )
    archive_descriptors = []
    archive_files = dict(selection_files)
    if reconciliation is not None:
        archive_files.update(reconciliation.files)
        validate_reconciled_field(observations, reconciliation)
    if plan.get("archive_initialization") is not None:
        spec = plan["archive_initialization"]
        primary_keys = {
            (sex, cid) for sex, h in histories.items() for cid in h["all_ids"]
        }
        archive_descriptors = validate_archive_authority(
            spec, root, observations, identity_map, primary_keys, STREAMS
        )
        for key in ("policy", "proposals", "decisions", "evidence"):
            archive_files["archive_init_" + key] = pinned_bytes(spec[key], root)[0]
    stream_descriptors = []
    state_coverage = None
    selected_keys = declared.source_keys(cohort) if cohort is not None else None
    if plan.get("stream_checkpoint") is not None:
        spec = plan["stream_checkpoint"]
        stream_descriptors = validate_stream_policy(
            spec,
            root,
            histories,
            observations,
            STREAMS,
            PREVIOUS_COLUMNS,
            reconciliation=reconciliation,
        )
        state_coverage = validate_checkpoint_scope(
            plan["checkpoint_scope_policy"],
            root,
            observations,
            stream_descriptors,
            archive_descriptors,
            cold_states,
            {
                "existing_checkpoint_policy_sha256": spec["policy"]["sha256"],
                "archive_prior_policy_sha256": plan["archive_initialization"]["policy"][
                    "sha256"
                ]
                if archive_descriptors
                else None,
                "sole_newcomer_policy_sha256": plan["newcomer_admission"]["policy"][
                    "sha256"
                ]
                if cold_states
                else None,
                **(
                    {
                        "identity_reconciliation_policy_sha256": reconciliation.contract[
                            "identity_implementation_policy"
                        ]["sha256"]
                    }
                    if reconciliation is not None
                    else {}
                ),
            },
            reconciliation=reconciliation,
        )
        selected_keys = (
            {(d["sex"], d["canonical_athlete_id"]) for d in stream_descriptors}
            if initialize_stream_states
            else set()
        )
        require(
            not admission["records"],
            "scoped checkpoint forbids extra generic admissions",
        )
        for key in ("policy", "proposal", "evidence"):
            archive_files["stream_checkpoint_" + key] = (
                reconciliation.bytes_for(spec[key], root)
                if reconciliation is not None
                else pinned_bytes(spec[key], root)[0]
            )
        archive_files["checkpoint_scope_policy"] = (
            reconciliation.control_bytes["complete_scope_policy"]
            if reconciliation is not None
            else pinned_bytes(plan["checkpoint_scope_policy"], root)[0]
        )
    declared_K_history = declared.count_history(cohort, root) if cohort is not None else None
    if cohort is not None:
        require(set(cohort["event_labels"]) == {e["event_id"] for e in registry}, "complete exact event-label scope required")
        declared.validate_sources(cohort, histories, observations, identity_sha, admission["records"],
                                  {s: (lambda distance, stream=s: stream_includes(stream, distance)) for s in STREAMS}, PREVIOUS_COLUMNS)
        archive_files["declared_cohort_authority"] = cohort_bytes
    states = checkpoint(
        histories,
        admission["records"],
        plan["state_admissions"]["sha256"],
        selected_keys=selected_keys,
        stream_descriptors=stream_descriptors if initialize_stream_states else None,
        source_selection=source_selection if initialize_stream_states else None,
        season=season,
    )
    stream_by_key = {
        (d["sex"], d["canonical_athlete_id"]): d for d in stream_descriptors
    }
    require(
        not (set(states) & set(cold_states)),
        "declared cold-start collides with accepted/admitted state",
    )
    states.update(cold_states)
    archive_by_key = {
        (d["sex"], d["canonical_athlete_id"]): d for d in archive_descriptors
    }
    require(
        not (set(states) & set(archive_by_key)),
        "archive initializer collides with checkpoint",
    )
    if initialize_archive_states and archive_descriptors:
        policy = parse_json(archive_files["archive_init_policy"])
        records = {(r["sex"], r["canonical_athlete_id"]): r for r in policy["records"]}
        for key, d in archive_by_key.items():
            states[key] = archive_state(d, records[key], STREAMS)
    for r in observations:
        if r["elo_eligible"]:
            key = (r["sex"], r["canonical_athlete_id"])
            if key in stream_by_key and not initialize_stream_states:
                continue
            if key in archive_by_key and not initialize_archive_states:
                require(
                    archive_by_key[key]["effective_event"]["date"] <= r["date"],
                    "archive authority starts after observation",
                )
                continue
            require(
                key in states,
                "eligible existing/archive identity lacks reviewed prior state",
            )
            require(
                (
                    states[key]["last_event"] is None
                    and states[key]["admission_effective_event"]["date"] <= r["date"]
                )
                or (
                    states[key]["last_event"] is not None
                    and states[key]["last_event"]["date"] < r["date"]
                ),
                "checkpoint/admission is not strictly before first event",
            )
    observations = [stamped(r, "observation_sha256") for r in observations]
    return {
        "histories": histories,
        "registry": registry,
        "observations": observations,
        "identity_map": identity_map,
        "identity_map_sha256": identity_sha,
        "states": states,
        "legacy": raw_performance,
        "newcomer_binding": newcomer_binding,
        "archive_descriptors": archive_descriptors,
        "archive_authority_files": archive_files,
        "stream_descriptors": stream_descriptors,
        "state_coverage": state_coverage,
        "checkpoint_selection": source_selection,
        "identity_reconciliation_inputs": plan.get("identity_reconciliation"),
        "declared_K_history": declared_K_history,
        "declared_cohort": cohort,
        "declared_cohort_input": ({"path": str((root / plan["cohort_authority"]["path"]).resolve()), "sha256": plan["cohort_authority"]["sha256"]} if cohort is not None else None),
    }


def state_precedes(before, event):
    if before["last_event"] is None:
        role = before.get(
            "admission_provenance"
        ) == "declared_cold_start_not_recovered_prior" or (
            before.get("admission_kind") == ARCHIVE_KIND
            and before.get("admission_provenance") == ARCHIVE_PROVENANCE
        )
        return role and before.get("admission_effective_event") == {
            k: event[k] for k in EVENT_FIELDS
        }
    return before["last_event"]["date"] < event["date"]


def calculate_candidate(plan, prepared):
    """Rating calculations; called only after external execution gate (or tiny tests)."""
    season = plan_season(plan)
    if plan["schema_version"] == declared.PLAN_SCHEMA:
        authority, _ = declared.load({**plan, "cohort_authority": prepared["declared_cohort_input"]}, Path(prepared["declared_cohort_input"]["path"]).parent)
        require(authority == prepared["declared_cohort"], "prepared cohort authority changed")
        admissions = declared.checked_admissions(authority, Path(prepared["declared_cohort_input"]["path"]).parent, prepared["identity_map_sha256"])
        declared.validate_sources(authority, prepared["histories"], prepared["observations"], prepared["identity_map_sha256"], admissions,
                                  {s: (lambda distance, stream=s: stream_includes(stream, distance)) for s in STREAMS}, PREVIOUS_COLUMNS)
        require(declared.count_history(authority, Path(prepared["declared_cohort_input"]["path"]).parent) == prepared["declared_K_history"], "K count metadata changed after preparation")
    states = copy.deepcopy(prepared["states"])
    require(
        all(
            (r["sex"], r["canonical_athlete_id"]) in states
            for r in prepared["observations"]
            if r["elo_eligible"]
        ),
        "archive states require separately released preparation",
    )
    checkpoint_rows = [states[k] for k in sorted(states)]
    checkpoint_sha = digest(jsonl_bytes(checkpoint_rows))
    eligible = [r for r in prepared["observations"] if r["elo_eligible"]]
    k_receipt = {
        "policy": "existing_formula_corrected_full_suffix",
        "causal_prefix_certified": False,
        "by_sex": {},
    }
    for sex, h in prepared["histories"].items():
        history = prepared["declared_K_history"][sex] if plan["schema_version"] == declared.PLAN_SCHEMA else h["k_history"]
        suffix = [
            {"season": season, "distance": r["discipline"]}
            for r in eligible
            if r["sex"] == sex
        ]
        factors = calculate_k_factors(history, suffix, season)
        k_receipt["by_sex"][sex] = {
            "factors": factors,
            "eligible_suffix_rows": len(suffix),
            "history_sha256": h["sha256"],
            "prefix_rowset_sha256": h["prefix_sha256"],
            "suffix_rowset_sha256": object_hash(suffix),
            **({"count_cohort_sha256": prepared["declared_cohort"]["K_count_cohort"][sex]["sha256"], "count_basis": "externally_reviewed_complete_stream_counts"} if plan["schema_version"] == declared.PLAN_SCHEMA else {}),
        }
    k_sha = digest(canonical_bytes(k_receipt) + b"\n")
    transitions, performances = [], []
    compatibility = {sex: [] for sex in prepared["histories"]}
    for event in prepared["registry"]:
        rows = [
            r for r in prepared["observations"] if r["event_id"] == event["event_id"]
        ]
        rated = [r for r in rows if r["elo_eligible"]]
        ids = [r["canonical_athlete_id"] for r in rated]
        active = [s for s in STREAMS if stream_includes(s, event["discipline"])]
        by_id = {cid: copy.deepcopy(states[(event["sex"], cid)]) for cid in ids}
        post = {cid: dict(by_id[cid]["ratings"]) for cid in ids}
        ks = {s: k_receipt["by_sex"][event["sex"]]["factors"][s] for s in active}
        for s in active:
            values = update_ordered_ratings(
                {cid: by_id[cid]["ratings"][s] for cid in ids}, rows, ks[s]
            )
            for cid in ids:
                post[cid][s] = values[cid]
        rowset_sha = object_hash(rows)
        for r in rated:
            cid = r["canonical_athlete_id"]
            before = by_id[cid]
            require(
                state_precedes(before, event),
                "non-strict event sequence/ambiguous same-day state",
            )
            payload = {k: v for k, v in before.items() if k != "state_sha256"}
            payload.update(
                ratings=checked_ratings(post[cid]),
                experience=before["experience"] + 1,
                last_event={k: event[k] for k in EVENT_FIELDS},
            )
            payload["last_stream_update_keys"] = {
                s: event["event_id"]
                if s in active
                else before["last_stream_update_keys"][s]
                for s in STREAMS
            }
            after = stamped(payload, "state_sha256")
            t = stamped(
                {
                    **{k: event[k] for k in EVENT_FIELDS},
                    "canonical_athlete_id": cid,
                    "fis_competitor_id": r["fis_competitor_id"],
                    "fis_code": r["fis_code"],
                    "result_status": r["result_status"],
                    "elo_eligible": True,
                    "elo_order": r["elo_order"],
                    "elo_group": r["elo_group"],
                    "active_streams": active,
                    "K_by_active_stream": ks,
                    "pre_ratings": before["ratings"],
                    "post_ratings": after["ratings"],
                    "pre_experience": before["experience"],
                    "post_experience": after["experience"],
                    "predecessor_state_sha256": before["state_sha256"],
                    "post_state": after,
                    "post_state_sha256": after["state_sha256"],
                    "checkpoint_sha256": checkpoint_sha,
                    "input_rowset_sha256": rowset_sha,
                    "identity_map_sha256": prepared["identity_map_sha256"],
                    "code_sha256": plan["source_code_sha256"],
                    "K_receipt_sha256": k_sha,
                    "observation_sha256": r["observation_sha256"],
                },
                "transition_sha256",
            )
            transitions.append(t)
            states[(event["sex"], cid)] = after
            if r["placing_points_eligible"]:
                legacy = prepared["legacy"][(event["event_id"], event["sex"], cid)]
                corrected = dict(legacy)
                for s in STREAMS:
                    corrected[PREVIOUS_COLUMNS[s]] = str(t["pre_ratings"][s])
                    corrected[s] = str(t["post_ratings"][s])
                corrected["Exp"] = str(t["post_experience"])
                compatibility[event["sex"]].append(corrected)
                performances.append(
                    {
                        **{k: event[k] for k in EVENT_FIELDS},
                        "canonical_athlete_id": cid,
                        "official_place": r["official_place"],
                        "placing_points_eligible": True,
                        "Points_mapping_revision": "unchanged_accepted_Points_or_existing_official_place_curve",
                        "legacy_row": legacy,
                        "pre_ratings": t["pre_ratings"],
                        "post_ratings": t["post_ratings"],
                        "post_experience": t["post_experience"],
                        "observation_sha256": r["observation_sha256"],
                        "rating_transition_sha256": t["transition_sha256"],
                    }
                )
    require(
        len(transitions) == plan["expected"]["rating_eligible"]
        and len(performances) == plan["expected"]["classified_performance"],
        "incomplete transition/performance bundle",
    )
    csv_outputs = {}
    for sex, rows in compatibility.items():
        h = prepared["histories"][sex]
        s = io.StringIO(newline="")
        writer = csv.DictWriter(s, fieldnames=h["fields"], lineterminator="\n")
        writer.writerows(rows)
        csv_outputs[sex] = CompatibilityProjection(
            h["_snapshot"], s.getvalue().encode("utf-8")
        )
    return {
        "checkpoint": checkpoint_rows,
        "observations": prepared["observations"],
        "rating_transitions": transitions,
        "classified_performance": performances,
        "latest_rating_state": [states[k] for k in sorted(states)],
        "event_registry": prepared["registry"],
        "identity_map": prepared["identity_map"],
        "K_receipt": k_receipt,
        "compatibility": csv_outputs,
        "authority_files": prepared.get("archive_authority_files", {}),
        **(
            {"checkpoint_selection_proof": prepared["checkpoint_selection"]["proof"]}
            if prepared.get("checkpoint_selection") is not None
            else {}
        ),
        **(
            {
                "stream_checkpoint_metadata": {
                    "schema_version": "nordicnumbers.alpine-stream-checkpoint-metadata/v1",
                    "records": prepared["stream_descriptors"],
                },
                "state_coverage": prepared["state_coverage"],
            }
            if prepared.get("stream_descriptors")
            else {}
        ),
        **(
            {
                "archive_init_metadata": {
                    "schema_version": "nordicnumbers.alpine-archive-init-metadata/v1",
                    "records": prepared["archive_descriptors"],
                }
            }
            if prepared.get("archive_descriptors")
            else {}
        ),
    }


def safe_output(root, plan, plan_root):
    resolved = root.resolve()
    require(not root.is_symlink(), "output root cannot be symlink")
    require(
        resolved == Path(plan["candidate_output_root"]).resolve(),
        "output root differs from reviewed plan",
    )
    inputs = [plan_root]

    def collect(x):
        if isinstance(x, dict):
            if set(x) == {"path", "sha256"}:
                p = Path(x["path"])
                inputs.append(
                    (plan_root / p).resolve() if not p.is_absolute() else p.resolve()
                )
            else:
                for v in x.values():
                    collect(v)
        elif isinstance(x, list):
            for v in x:
                collect(v)

    collect(plan)
    for p in inputs:
        parent = p if p.is_dir() else p.parent
        require(
            resolved != parent and not resolved.is_relative_to(parent),
            "candidate output inside source/input directory",
        )
    # This implementation has no accepted-data output option.
    require(
        not any(part in {"excel365", ".git"} for part in resolved.parts),
        "accepted/source output forbidden",
    )
    return resolved


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def selection_lock(path):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.close(fd)
        yield
    finally:
        path.unlink()


def atomic_file(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".repair-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(name, path)
        sync_directory(path.parent)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def write_candidate(
    plan_path,
    expected_plan_sha256,
    output_root,
    *,
    release_receipt=None,
    expected_release_sha256=None,
):
    plan_path = plan_path.resolve()
    root = plan_path.parent
    plan = read_plan(plan_path, expected_plan_sha256)
    if release_receipt is None:
        p = prepare_inputs(plan, root)
        return {
            "status": "validated_no_rating_calculations",
            "events": len(p["registry"]),
            "rating_generation_performed": False,
            "plan_sha256": expected_plan_sha256,
            **(
                {"checkpoint_selection_proof": p["checkpoint_selection"]["proof"]}
                if p.get("checkpoint_selection") is not None
                else {}
            ),
        }
    release, _ = pinned_json(
        {"path": str(release_receipt), "sha256": expected_release_sha256}, root
    )
    require(
        release
        == {
            "phase": "isolated_rating_candidate",
            "plan_sha256": expected_plan_sha256,
            "source_code_sha256": plan["source_code_sha256"],
            "execution_released": True,
        },
        "candidate execution release does not match plan/code/phase",
    )
    out = safe_output(output_root, plan, root)
    bundle_id = object_hash(
        {"plan": expected_plan_sha256, "code": plan["source_code_sha256"]}
    )
    target = out / bundle_id
    require(not target.exists(), "version already exists; overwrite prohibited")
    out.mkdir(parents=True, exist_ok=True)
    attempt = {
        "task_id": bundle_id,
        "planned_event_ids": [
            event_metadata(MissingRace(**e["event"]), season=plan_season(plan))["event_id"]
            for e in plan["events"]
        ],
        "status": "started",
        "inputs_sha256": expected_plan_sha256,
        "outputs_sha256": {},
        "error": None,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "finished_at": None,
    }
    ledger = out / "attempts" / (bundle_id + ".json")
    ledger.parent.mkdir(parents=True, exist_ok=True)
    with ledger.open("xb") as f:
        f.write(canonical_bytes(attempt) + b"\n")
        f.flush()
        os.fsync(f.fileno())
    staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=out))
    admission_lock = None
    reservation_path = out / "admission-reservations.json"
    reserved = False
    try:
        if plan.get("newcomer_admission") is not None:
            lock = selection_lock(out / ".admission-reservation.lock")
            lock.__enter__()
            admission_lock = lock
        prepared = prepare_inputs(
            plan,
            root,
            initialize_archive_states=True,
            initialize_stream_states=True,
            history_spool_root=staging,
        )
        if prepared["newcomer_binding"] is not None:
            binding = prepared["newcomer_binding"]
            check_collisions(plan["newcomer_admission"], root, binding)
            current = (
                parse_json(reservation_path.read_bytes())
                if reservation_path.exists()
                else {
                    "schema_version": "nordicnumbers.alpine-candidate-reservations/v1",
                    "entries": [],
                }
            )
            entries = reservation_entries(current, binding, bundle_id)
            atomic_file(
                reservation_path,
                canonical_bytes({**current, "entries": entries}) + b"\n",
            )
            reserved = True
        result = calculate_candidate(plan, prepared)
        files = {}
        for logical, value in result.items():
            if logical in ("compatibility", "authority_files"):
                continue
            name = logical.replace("_", "-") + (
                ".jsonl" if isinstance(value, list) else ".json"
            )
            data = (
                b"".join(canonical_bytes(r) + b"\n" for r in value)
                if isinstance(value, list)
                else canonical_bytes(value) + b"\n"
            )
            (staging / name).write_bytes(data)
            files[logical] = {
                "path": name,
                "sha256": digest(data),
                "rows": len(value) if isinstance(value, list) else None,
            }
        for logical, data in result["authority_files"].items():
            name = logical.replace("_", "-") + ".json"
            (staging / name).write_bytes(data)
            files[logical] = {"path": name, "sha256": digest(data), "rows": None}
        for sex, label in (("M", "men"), ("L", "ladies")):
            data = result["compatibility"][sex]
            name = label + "-classified-history.csv"
            data.write_to(staging / name)
            with (staging / name).open("rb") as handle:
                file_sha = hashlib.file_digest(handle, "sha256").hexdigest()
            files[label + "_classified_history"] = {
                "path": name,
                "sha256": file_sha,
                "rows": prepared["histories"][sex]["prefix_count"]
                + sum(r["sex"] == sex for r in result["classified_performance"]),
            }
        attempt.update(
            status="completed",
            outputs_sha256={k: v["sha256"] for k, v in files.items()},
            finished_at=datetime.now(timezone.utc).isoformat(),
        )
        data = canonical_bytes(attempt) + b"\n"
        (staging / "attempt.json").write_bytes(data)
        files["attempt"] = {
            "path": "attempt.json",
            "sha256": digest(data),
            "rows": None,
        }
        manifest = {
            "schema_version": declared.BUNDLE_SCHEMA if plan["schema_version"] == declared.PLAN_SCHEMA else BUNDLE_SCHEMA,
            **({"cohort_season": plan_season(plan), "cohort_authority_sha256": plan["cohort_authority"]["sha256"]} if plan["schema_version"] == declared.PLAN_SCHEMA else {}),
            "candidate_output_root": str(out),
            "bundle_id": bundle_id,
            "predecessor_bundle_sha256": plan["predecessor_bundle_sha256"],
            "plan_sha256": expected_plan_sha256,
            "source_code_sha256": plan["source_code_sha256"],
            "identity_map_sha256": prepared["identity_map_sha256"],
            "checkpoint_sha256": digest(jsonl_bytes(result["checkpoint"])),
            "K_receipt_sha256": digest(canonical_bytes(result["K_receipt"]) + b"\n"),
            "event_registry_sha256": digest(jsonl_bytes(result["event_registry"])),
            "creation_time": attempt["finished_at"],
            "input_vintage": plan["input_vintage"],
            "generation_provenance": PROVENANCE,
            "causal_prefix_certified": False,
            "source_history_sha256": {
                sex: h["sha256"] for sex, h in prepared["histories"].items()
            },
            "prefix_bytes_sha256": {
                sex: h["prefix_sha256"] for sex, h in prepared["histories"].items()
            },
            "expected": plan["expected"],
            "files": files,
            **(
                {"state_coverage": result["state_coverage"]}
                if result.get("state_coverage")
                else {}
            ),
            "publication_ready": False,
            "production_selection": False,
        }
        (staging / "manifest.json").write_bytes(canonical_bytes(manifest) + b"\n")
        validate_bundle(
            staging,
            digest((staging / "manifest.json").read_bytes()),
            reconciliation_inputs=prepared.get("identity_reconciliation_inputs"),
            cohort_inputs=prepared.get("declared_cohort_input"),
        )
        require(
            sum(p.stat().st_size for p in staging.iterdir()) <= 100 * 1024 * 1024,
            "candidate exceeds 100MiB artifact budget",
        )
        for path in staging.iterdir():
            with path.open("rb") as handle:
                os.fsync(handle.fileno())
        sync_directory(staging)
        os.rename(staging, target)
        sync_directory(out)
        if reserved:
            current = parse_json(reservation_path.read_bytes())
            for r in current["entries"]:
                if r["bundle_id"] == bundle_id:
                    r["status"] = "candidate_committed"
            atomic_file(reservation_path, canonical_bytes(current) + b"\n")
        atomic_file(ledger, canonical_bytes(attempt) + b"\n")
        return {
            "status": "candidate_complete_not_published",
            "bundle": str(target),
            "manifest_sha256": digest((target / "manifest.json").read_bytes()),
            "rating_generation_performed": True,
            "publication_ready": False,
        }
    except Exception as error:
        if reserved and not target.exists():
            current = parse_json(reservation_path.read_bytes())
            current["entries"] = [
                r for r in current["entries"] if r["bundle_id"] != bundle_id
            ]
            atomic_file(reservation_path, canonical_bytes(current) + b"\n")
        attempt.update(
            status="failed",
            error=str(error),
            finished_at=datetime.now(timezone.utc).isoformat(),
        )
        atomic_file(ledger, canonical_bytes(attempt) + b"\n")
        raise
    finally:
        if admission_lock is not None:
            admission_lock.__exit__(None, None, None)
        if staging.exists():
            shutil.rmtree(staging)


def validate_bundle(root, expected_manifest_sha256, *, reconciliation_inputs=None, cohort_inputs=None):
    data = (root / "manifest.json").read_bytes()
    require(
        digest(data) == expected_manifest_sha256,
        "bundle manifest differs from externally selected hash",
    )
    m = parse_json(data)
    require(
        root.parent.resolve() == Path(m["candidate_output_root"]).resolve(),
        "bundle is outside reviewed isolated output root",
    )
    require(
        m["schema_version"] in (BUNDLE_SCHEMA, declared.BUNDLE_SCHEMA)
        and m["generation_provenance"] == PROVENANCE
        and m["causal_prefix_certified"] is False,
        "bundle provenance/schema mismatch",
    )
    rows = {}
    paths = set()
    for key, ref in m["files"].items():
        path = relative_file(root, ref["path"])
        require(
            path not in paths and not (root / ref["path"]).is_symlink(),
            "bundle symlink/duplicate path forbidden",
        )
        paths.add(path)
        b = path.read_bytes()
        require(digest(b) == ref["sha256"], f"bundle file changed: {key}")
        if path.suffix == ".jsonl":
            rows[key] = [parse_json(line) for line in b.splitlines()]
            require(len(rows[key]) == ref["rows"], "bundle row count mismatch")
    cohort = None
    cohort_root = None
    if m["schema_version"] == declared.BUNDLE_SCHEMA:
        require(cohort_inputs is not None, "saved declared cohort requires external authority pin")
        cohort_raw, _ = pinned_bytes(cohort_inputs, root)
        cohort = parse_json(cohort_raw)
        cohort_root = Path(cohort_inputs["path"]).resolve().parent
        saved = m["files"]["declared_cohort_authority"]
        require(saved["sha256"] == m["cohort_authority_sha256"] == cohort_inputs["sha256"] and
                relative_file(root, saved["path"]).read_bytes() == cohort_raw,
                "saved cohort authority differs from external bytes")
        # Validate exact role/schema/bindings from the external document, never only self-member hash.
        policy_plan = {k: cohort[k] for k in ("season","rating_policy","generation_provenance","histories","events","identity","K_count_cohort","state_admissions","state_admission_authority","expected","predecessor_bundle_sha256")}
        policy_plan.update(schema_version=declared.PLAN_SCHEMA, cohort_authority=cohort_inputs)
        declared.load(policy_plan, cohort_root)
        require(m["cohort_season"] == cohort["season"] and m["expected"] == cohort["expected"] and
                m["predecessor_bundle_sha256"] == cohort["predecessor_bundle_sha256"], "saved cohort scope/predecessor changed")
    else:
        require(cohort_inputs is None and "cohort_authority_sha256" not in m, "legacy bundle cannot relabel declared cohort")
    registry = (
        parse_json(
            relative_file(root, m["files"]["event_registry"]["path"]).read_bytes()
        )
        if m["files"]["event_registry"]["path"].endswith(".json")
        else rows["event_registry"]
    )
    require(
        digest(jsonl_bytes(registry)) == m["event_registry_sha256"]
        and len(registry) == m["expected"]["events"],
        "event registry changed/incomplete",
    )
    require(
        [(e["date"], e["sex"], e["race"]) for e in registry]
        == sorted((e["date"], e["sex"], e["race"]) for e in registry),
        "nonchronological registry",
    )
    if cohort is not None:
        expected_registry = []
        for spec in cohort["events"]:
            event = event_metadata(MissingRace(**spec["event"]), season=cohort["season"])
            event.update(source_url=spec["event"]["results_url"], source_sha256=spec["official_body"]["sha256"], parser_sha256=digest(Path(__file__).with_name("alpine_two_run_results.py").read_bytes()))
            expected_registry.append(event)
        require(registry == expected_registry, "saved registry differs from external complete cohort")
    event_map = {e["event_id"]: e for e in registry}
    require(len(event_map) == len(registry), "duplicate registry event")
    require(
        digest(jsonl_bytes(rows["identity_map"])) == m["identity_map_sha256"],
        "identity map changed",
    )
    if cohort is not None:
        require(m["identity_map_sha256"] == cohort["identity_map_sha256"], "saved identity policy vintage mismatch")
        keys = declared.source_keys(cohort)
        original_histories = {sex: history_input(ref, cohort_root, sex, selected_ids={cid for s,cid in keys if s==sex}, retain_prefix=False, retain_checkpoint_records=True, season=cohort["season"]) for sex,ref in cohort["histories"].items()}
        require(m["source_history_sha256"] == {sex: h["sha256"] for sex, h in original_histories.items()},
                "saved source histories differ from external authority")
        require(m["prefix_bytes_sha256"] == {sex: h["prefix_sha256"] for sex, h in original_histories.items()},
                "saved prefix differs from externally pinned original history")
        original_performance = {}
        for sex, h in original_histories.items():
            bylocal = {e["race"]: e for e in registry if e["sex"] == sex}
            for record in h["suffix"]:
                row = record["row"]
                event = bylocal.get(int(row["Race"]))
                require(event is not None and row["Date"] == event["date"]
                        and row["Distance"] == event["discipline"]
                        and row["City"] == event["city"]
                        and row["Country"] == event["country"]
                        and row["Event"] == cohort["event_labels"][event["event_id"]],
                        "externally pinned native suffix event differs")
                key = (event["event_id"], sex, row["ID"])
                require(key not in original_performance, "duplicate externally pinned native suffix member")
                original_performance[key] = row
        admissions = declared.checked_admissions(cohort, cohort_root, m["identity_map_sha256"])
        declared.validate_sources(cohort, original_histories, rows["observations"], m["identity_map_sha256"], admissions,
                                  {s: (lambda distance, stream=s: stream_includes(stream, distance)) for s in STREAMS}, PREVIOUS_COLUMNS)
        expected_checkpoint = checkpoint(original_histories, admissions, cohort["state_admissions"]["sha256"], selected_keys=keys, season=cohort["season"])
        require(rows["checkpoint"] == [expected_checkpoint[k] for k in sorted(expected_checkpoint)], "saved checkpoint differs from pinned original source proof")
    k_receipt = parse_json(
        relative_file(root, m["files"]["K_receipt"]["path"]).read_bytes()
    )
    require(
        digest(canonical_bytes(k_receipt) + b"\n") == m["K_receipt_sha256"]
        and k_receipt["policy"] == "existing_formula_corrected_full_suffix",
        "K receipt changed",
    )

    if cohort is not None:
        K_inputs = declared.count_history(cohort, cohort_root)
        for sex,h in original_histories.items():
            eligible = [{"season": cohort["season"], "distance": r["discipline"]} for r in rows["observations"] if r["sex"]==sex and r["elo_eligible"]]
            expected_K = {"factors": calculate_k_factors(K_inputs[sex], eligible, cohort["season"]),
                          "eligible_suffix_rows":len(eligible), "history_sha256":h["sha256"],
                          "prefix_rowset_sha256":h["prefix_sha256"], "suffix_rowset_sha256":object_hash(eligible),
                          "count_cohort_sha256":cohort["K_count_cohort"][sex]["sha256"],
                          "count_basis":"externally_reviewed_complete_stream_counts"}
            require(k_receipt["by_sex"][sex]==expected_K,"saved K differs from independently pinned complete count cohort")
        # Reparse every externally pinned raw event before trusting saved observation labels/order.
        nullable = {"official_place","run1_time","run2_time","total_time","elo_order","elo_group"}
        for spec in cohort["events"]:
            body,_ = pinned_bytes(spec["official_body"],cohort_root)
            gap = MissingRace(**spec["event"])
            parsed = parse_two_run_results(body,gap)
            expected_rows=[{k: None if k in nullable and v=="" else v for k,v in row.items()} for row in parsed["observations"]]
            eid=event_metadata(gap,season=cohort["season"])["event_id"]
            actual_rows=[{k:r[k] for k in expected_rows[0]} for r in rows["observations"] if r["event_id"]==eid]
            require(actual_rows==expected_rows,"saved observations differ from externally pinned official raw source")

    def event_matches(r):
        require(
            r["event_id"] in event_map
            and all(r[k] == event_map[r["event_id"]][k] for k in EVENT_FIELDS),
            "row event binding differs from registry",
        )

    require(
        digest(jsonl_bytes(rows["checkpoint"])) == m["checkpoint_sha256"],
        "checkpoint rowset changed",
    )
    reconciliation = None
    reconcile_members = {
        k for k in m["files"] if k.startswith("identity_reconciliation_")
    }
    if reconcile_members:
        reconciliation = Reconciliation(reconciliation_inputs, bundle=root, manifest=m)
        require(
            reconcile_members == set(reconciliation.roles),
            "missing/extra reconciliation roles",
        )
        reconciliation.validate_binding(rows["identity_map"])
        validate_reconciled_field(rows["observations"], reconciliation)
    saved_source_selection = None
    saved_stream_authority = None
    if any(r.get("checkpoint_representation") is not None for r in rows["checkpoint"]):
        spref = m["files"]["stream_checkpoint_policy"]
        require(
            spref["sha256"] != checkpoint_selection.STREAM_POLICY_SHA256
            or "checkpoint_selection_policy" in m["files"],
            "saved reviewed stream scope requires checkpoint selection authority",
        )
        saved_policy = parse_json(relative_file(root, spref["path"]).read_bytes())
        if (
            saved_policy["schema_id"]
            == "nordicnumbers.root-alpine-stream-checkpoint-policy/v2"
        ):
            require(
                reconciliation is not None
                and "checkpoint_selection_policy" in m["files"],
                "saved expanded stream requires reconciliation AND selector",
            )
            require(saved_policy == reconciliation.S, "saved expanded policy differs")
        else:
            require(
                reconciliation is None,
                "reconciliation cannot use legacy stream fallback",
            )
        eref = m["files"]["stream_checkpoint_evidence"]
        require(
            saved_policy["evidence_sha256"] == eref["sha256"],
            "saved stream evidence authority mismatch",
        )
        saved_evidence = parse_json(relative_file(root, eref["path"]).read_bytes())
        erows = {
            (r["sex"], r["canonical_athlete_id"]): r for r in saved_evidence["records"]
        }
        require(
            len(erows) == len(saved_evidence["records"]),
            "duplicate saved stream evidence key",
        )
        if reconciliation is not None:
            extension = reconciliation.M["stream_evidence_extension"]
            ek = (extension["sex"], extension["canonical_athlete_id"])
            require(ek not in erows, "reconciliation extension overlaps base evidence")
            erows[ek] = extension
        if "checkpoint_selection_policy" in m["files"]:
            saved_source_selection = saved_selection(
                root, m, saved_policy, STREAMS, reconciliation=reconciliation
            )
        saved_stream_authority = (erows, saved_selected_sources(root, m, saved_policy))
    if "checkpoint_selection_proof" in m["files"]:
        require(
            saved_source_selection is not None,
            "selection proof lacks independently verified authority",
        )
    state = {}
    for s in rows["checkpoint"]:
        check_stamp(s, "state_sha256")
        checked_ratings(s["ratings"])
        require(
            type(s["experience"]) is int and s["experience"] >= 0,
            "checkpoint experience must be integer",
        )
        if s["last_event"] is None:
            require(
                (
                    s.get("admission_provenance")
                    == "declared_cold_start_not_recovered_prior"
                    or (
                        s.get("admission_kind") == ARCHIVE_KIND
                        and s.get("admission_provenance") == ARCHIVE_PROVENANCE
                    )
                )
                and s["experience"] == 0
                and all(v == 1300.0 for v in s["ratings"].values())
                and len(s.get("admission_receipt_sha256", "")) == 64
                and all(k in s["admission_effective_event"] for k in EVENT_FIELDS),
                "cold-start checkpoint policy differs",
            )
        if s.get("admission_kind") == ARCHIVE_KIND:
            require(
                s.get("admission_provenance") == ARCHIVE_PROVENANCE,
                "archive state retagged as newcomer",
            )
            policy_ref = m["files"]["archive_init_policy"]
            require(
                policy_ref["sha256"] == s["admission_receipt_sha256"],
                "archive policy file binding differs",
            )
            policy = parse_json(relative_file(root, policy_ref["path"]).read_bytes())
            require(
                policy["proposal_sha256"]
                == m["files"]["archive_init_proposals"]["sha256"]
                and policy["E_decisions_sha256"]
                == m["files"]["archive_init_decisions"]["sha256"],
                "archive external authority chain differs",
            )
            prop = parse_json(
                relative_file(
                    root, m["files"]["archive_init_proposals"]["path"]
                ).read_bytes()
            )
            require(
                prop["evidence_sha256"]
                == m["files"]["archive_init_evidence"]["sha256"],
                "archive evidence file differs",
            )
            records = [
                r
                for r in policy["records"]
                if (r["sex"], r["canonical_athlete_id"])
                == (s["sex"], s["canonical_athlete_id"])
            ]
            require(
                len(records) == 1
                and root_record_hash(records[0]) == s["admission_policy_record_sha256"],
                "archive root record differs",
            )
            d = s["archive_reference_authority"]
            metadata = parse_json(
                relative_file(
                    root, m["files"]["archive_init_metadata"]["path"]
                ).read_bytes()
            )["records"]
            require(
                d in metadata
                and object_hash(d["raw_reference_rows"])
                == d["raw_reference_rowset_sha256"]
                and object_hash(d["eligible_metadata_subset"])
                == d["eligible_metadata_subset_sha256"]
                and len(d["eligible_metadata_subset"])
                == d["eligible_metadata_subset_count"],
                "archive metadata rowset/subset differs",
            )
            require(
                s["admission_proposal_record_sha256"]
                == records[0]["proposal_record_sha256"]
                and s["admission_decision_record_sha256"]
                == records[0]["E_decision_record_sha256"]
                and s["admission_effective_event"] == d["effective_event"],
                "archive state authority differs",
            )
        if s.get("checkpoint_representation") is not None:
            require(
                s["checkpoint_representation"] == STREAM_REPRESENTATION,
                "unknown stream checkpoint representation",
            )
            pref = m["files"]["stream_checkpoint_policy"]
            require(
                pref["sha256"] == s["stream_checkpoint_policy_sha256"],
                "mixed checkpoint root policy binding differs",
            )
            policy = parse_json(relative_file(root, pref["path"]).read_bytes())
            require(
                policy["proposal_sha256"]
                == m["files"]["stream_checkpoint_proposal"]["sha256"]
                and policy["evidence_sha256"]
                == m["files"]["stream_checkpoint_evidence"]["sha256"],
                "mixed checkpoint authority chain differs",
            )
            records = [
                r
                for r in policy["records"]
                if (r["sex"], r["canonical_athlete_id"])
                == (s["sex"], s["canonical_athlete_id"])
            ]
            require(
                len(records) == 1
                and root_record_hash(records[0])
                == s["stream_checkpoint_record_sha256"],
                "mixed checkpoint policy record differs",
            )
            d = s["stream_checkpoint_metadata"]
            ds = parse_json(
                relative_file(
                    root, m["files"]["stream_checkpoint_metadata"]["path"]
                ).read_bytes()
            )["records"]
            require(
                d in ds
                and d["policy_record_sha256"] == s["stream_checkpoint_record_sha256"],
                "mixed stream metadata differs",
            )
            evidence_records, selected_sources = saved_stream_authority
            sk = (s["sex"], s["canonical_athlete_id"])
            require(sk in evidence_records, "saved stream evidence record missing")
            expected_descriptor = bind_saved_stream_descriptor(
                d,
                records[0],
                evidence_records[sk],
                policy_sha256=pref["sha256"],
                evidence_sha256=m["files"]["stream_checkpoint_evidence"]["sha256"],
                source_history_sha256=m["source_history_sha256"][s["sex"]],
                source_rule_sha256=digest(
                    Path(__file__)
                    .with_name("alpine_results_elo_replay.py")
                    .read_bytes()
                ),
                selected_source=selected_sources[sk],
                streams=STREAMS,
                previous=PREVIOUS_COLUMNS,
            )
            require(
                s["source_row_sha256"]
                == expected_descriptor["selected_raw_record_sha256"]
                and s["source_row_identity"]
                == {
                    "history_sha256": expected_descriptor["source_history_sha256"],
                    "line": expected_descriptor["selected_row"]["csv_line"],
                }
                and s["experience"]
                == integer(
                    expected_descriptor["source_experience"], "saved source experience"
                ),
                "saved checkpoint source/experience differs",
            )
            expected_values, expected_provenance = materialize_stream_checkpoint(
                expected_descriptor
            )
            require(
                s["ratings"] == expected_values
                and s["stream_cell_provenance"] == expected_provenance,
                "mixed checkpoint source transform/provenance differs",
            )
            require(
                s["last_stream_update_keys"]
                == {
                    stream: (
                        c["last_accepted_prefix_stream_update"]["csv_line"]
                        if c["last_accepted_prefix_stream_update"]
                        else None
                    )
                    for stream, c in d["cells"].items()
                },
                "mixed checkpoint invents stream update",
            )
        key = (s["sex"], s["canonical_athlete_id"])
        require(key not in state, "duplicate checkpoint key")
        state[key] = s
    obs = {}
    source_members = set()
    identity_bindings = {
        (b["sex"], b["fis_competitor_id"]): b for b in rows["identity_map"]
    }
    require(
        len(identity_bindings) == len(rows["identity_map"]),
        "duplicate identity map source key",
    )
    for r in rows["observations"]:
        check_stamp(r, "observation_sha256")
        event_matches(r)
        key = (r["event_id"], r["sex"], r["canonical_athlete_id"])
        source_key = (
            r["event_id"],
            r["sex"],
            r["source_namespace"],
            r["fis_competitor_id"],
        )
        require(source_key not in source_members, "duplicate source event member")
        source_members.add(source_key)
        require(
            r["source_sha256"] == event_map[r["event_id"]]["source_sha256"]
            and r["parser_sha256"] == event_map[r["event_id"]]["parser_sha256"]
            and r["identity_map_sha256"] == m["identity_map_sha256"],
            "observation provenance differs",
        )
        binding = identity_bindings.get((r["sex"], r["fis_competitor_id"]))
        require(
            (binding["canonical_athlete_id"] if binding else None)
            == r["canonical_athlete_id"],
            "observation identity map differs",
        )
        if r["canonical_athlete_id"] is not None:
            require(key not in obs, "duplicate observation canonical event member")
            obs[key] = r
        else:
            require(
                not r["elo_eligible"] and not r["placing_points_eligible"],
                "unresolved eligible observation",
            )
        require(
            r["result_status"]
            in {"FINISHED", "DNF2", "DNS2", "DSQ2", "DNQ", "DNF1", "DSQ1", "DNS1"}
            and type(r["elo_eligible"]) is bool
            and r["elo_eligible"] == (r["result_status"] != "DNS1"),
            "bad status/DNS eligibility",
        )
        require(
            type(r["placing_points_eligible"]) is bool
            and r["placing_points_eligible"] == (r["result_status"] == "FINISHED"),
            "points eligibility/status mismatch",
        )
        require(
            (type(r["official_place"]) is int and r["official_place"] > 0)
            if r["placing_points_eligible"]
            else r["official_place"] is None,
            "synthetic official place",
        )
        require(
            (type(r["elo_order"]) is int and r["elo_order"] > 0)
            if r["elo_eligible"]
            else r["elo_order"] is None,
            "invalid EloOrder",
        )
    transitions = {}
    for t in rows["rating_transitions"]:
        check_stamp(t, "transition_sha256")
        check_stamp(t["post_state"], "state_sha256")
        event_matches(t)
        require(
            all(t["post_state"]["last_event"][k] == t[k] for k in EVENT_FIELDS),
            "post-state last event differs",
        )
        require(
            t["post_state"]["sex"] == t["sex"]
            and t["post_state"]["canonical_athlete_id"] == t["canonical_athlete_id"],
            "post-state athlete key changed",
        )
        key = (t["event_id"], t["sex"], t["canonical_athlete_id"])
        sk = key[1:]
        require(
            key not in transitions and key in obs and obs[key]["elo_eligible"],
            "unexpected/duplicate transition",
        )
        before = state[sk]
        require(
            t["predecessor_state_sha256"] == before["state_sha256"]
            and t["pre_ratings"] == before["ratings"]
            and t["pre_experience"] == before["experience"],
            "broken state predecessor chain",
        )
        require(
            state_precedes(before, t),
            "state date not strictly increasing",
        )
        require(
            t["observation_sha256"] == obs[key]["observation_sha256"]
            and t["checkpoint_sha256"] == m["checkpoint_sha256"]
            and t["identity_map_sha256"] == m["identity_map_sha256"]
            and t["K_receipt_sha256"] == m["K_receipt_sha256"]
            and t["code_sha256"] == m["source_code_sha256"],
            "transition provenance mismatch",
        )
        require(
            t["post_state_sha256"] == t["post_state"]["state_sha256"]
            and t["post_ratings"] == t["post_state"]["ratings"]
            and t["post_experience"]
            == t["pre_experience"] + 1
            == t["post_state"]["experience"],
            "post-state mismatch",
        )
        require(
            type(t["pre_experience"]) is int
            and type(t["post_experience"]) is int
            and type(t["post_state"]["experience"]) is int,
            "transition experience must be integer",
        )
        mutable = {
            "state_sha256",
            "ratings",
            "experience",
            "last_event",
            "last_stream_update_keys",
        }
        require(
            set(t["post_state"]) == set(before)
            and all(
                t["post_state"][k] == v for k, v in before.items() if k not in mutable
            ),
            "state admission/source provenance changed across transition",
        )
        require(
            t["post_state"]["last_stream_update_keys"]
            == {
                s: t["event_id"]
                if s in t["active_streams"]
                else before["last_stream_update_keys"][s]
                for s in STREAMS
            },
            "stream update lineage changed",
        )
        checked_ratings(t["pre_ratings"])
        checked_ratings(t["post_ratings"])
        require(
            t["active_streams"]
            == [s for s in STREAMS if stream_includes(s, t["discipline"])],
            "wrong active streams",
        )
        require(
            t["K_by_active_stream"]
            == {
                s: k_receipt["by_sex"][t["sex"]]["factors"][s]
                for s in t["active_streams"]
            },
            "transition K differs from receipt",
        )
        require(
            all(
                type(v) in (int, float) and 1 <= v <= 5
                for v in t["K_by_active_stream"].values()
            ),
            "invalid K stream values",
        )
        require(
            all(
                t["post_ratings"][s] == t["pre_ratings"][s]
                for s in STREAMS
                if s not in t["active_streams"]
            ),
            "inactive stream changed",
        )
        state[sk] = t["post_state"]
        transitions[key] = t
    require(
        set(transitions) == {k for k, r in obs.items() if r["elo_eligible"]},
        "missing eligible transition",
    )
    expected_perf = {k for k, r in obs.items() if r["placing_points_eligible"]}
    if cohort is not None:
        require(set(original_performance) == expected_perf,
                "externally pinned classified membership differs")
    seen = set()
    for r in rows["classified_performance"]:
        key = (r["event_id"], r["sex"], r["canonical_athlete_id"])
        require(
            key in expected_perf and key not in seen, "unexpected classified record"
        )
        seen.add(key)
        t = transitions[key]
        event_matches(r)
        legacy = r["legacy_row"]
        if cohort is not None:
            require(legacy == original_performance[key],
                    "saved native classified row differs from externally pinned original")
        require(
            legacy["Date"] == r["date"]
            and int(legacy["Season"]) == r["season"]
            and int(legacy["Race"]) == r["race"]
            and legacy["Sex"] == r["sex"]
            and legacy["Distance"] == r["discipline"]
            and legacy["City"] == event_map[r["event_id"]]["city"]
            and legacy["Country"] == event_map[r["event_id"]]["country"]
            and legacy["Event"] == (cohort["event_labels"][r["event_id"]] if cohort is not None else "World Cup"),
            "legacy classified event metadata differs from registry",
        )
        require(
            r["official_place"]
            == int(r["legacy_row"]["Place"])
            == obs[key]["official_place"]
            and r["legacy_row"]["ID"] == key[2],
            "classified labels changed",
        )
        require(
            r["rating_transition_sha256"] == t["transition_sha256"]
            and r["observation_sha256"] == obs[key]["observation_sha256"]
            and r["pre_ratings"] == t["pre_ratings"]
            and r["post_ratings"] == t["post_ratings"],
            "classified ratings join changed",
        )
    require(seen == expected_perf, "classified projection incomplete")
    perf = {
        (r["event_id"], r["sex"], r["canonical_athlete_id"]): r
        for r in rows["classified_performance"]
    }
    for sex, label in (("M", "men"), ("L", "ladies")):
        ref = m["files"][label + "_classified_history"]
        h = history_input(
            {"path": ref["path"], "sha256": ref["sha256"]},
            root,
            sex,
            retain_prefix=False,
            season=cohort["season"] if cohort is not None else SEASON,
        )
        require(
            h["prefix_sha256"] == m["prefix_bytes_sha256"][sex],
            "pre-season prefix bytes changed",
        )
        if cohort is not None:
            original = original_histories[sex]
            require(h["prefix_sha256"] == original["prefix_sha256"]
                    and h["prefix_size"] == original["prefix_size"]
                    and h["prefix_count"] == original["prefix_count"]
                    and h["fields"] == original["fields"],
                    "saved history prefix/schema differs from externally pinned original")
        suffix_keys = set()
        for record in h["suffix"]:
            row = record["row"]
            events = [
                e
                for e in registry
                if e["sex"] == sex
                and e["race"] == int(row["Race"])
                and e["date"] == row["Date"]
            ]
            require(len(events) == 1, "classified CSV event binding missing")
            key = (events[0]["event_id"], sex, row["ID"])
            require(
                key in perf and key not in suffix_keys, "classified CSV member differs"
            )
            suffix_keys.add(key)
            p = perf[key]
            changed = {*STREAMS, *PREVIOUS_COLUMNS.values(), "Exp"}
            require(
                all(row[k] == p["legacy_row"][k] for k in row if k not in changed),
                "classified CSV labels/metadata changed",
            )
            require(
                all(
                    float(row[PREVIOUS_COLUMNS[s]]) == p["pre_ratings"][s]
                    and float(row[s]) == p["post_ratings"][s]
                    for s in STREAMS
                )
                and int(row["Exp"]) == p["post_experience"],
                "classified CSV ratings/experience join differs",
            )
        require(
            suffix_keys == {k for k in perf if k[1] == sex},
            "classified CSV omitted performance",
        )
    require(
        rows["latest_rating_state"] == [state[k] for k in sorted(state)],
        "latest state omits terminal update or mutates unrelated state",
    )
    require(
        len(rows["observations"]) == m["expected"]["observations"]
        and len(transitions) == m["expected"]["rating_eligible"]
        and len(seen) == m["expected"]["classified_performance"],
        "incomplete bundle scope",
    )
    if m.get("state_coverage") is not None:
        coverage = m["state_coverage"]
        require(
            coverage
            == parse_json(
                relative_file(root, m["files"]["state_coverage"]["path"]).read_bytes()
            ),
            "state coverage file differs",
        )
        policy = parse_json(
            relative_file(
                root, m["files"]["checkpoint_scope_policy"]["path"]
            ).read_bytes()
        )
        require(
            coverage["scope_policy_sha256"]
            == m["files"]["checkpoint_scope_policy"]["sha256"]
            and coverage["eligible_rows"] == policy["expected_eligible_rows"]
            and coverage["canonical_keys"] == policy["expected_unique_keys"]
            and coverage["full_historical_pool_coverage"] is False,
            "checkpoint coverage policy differs",
        )
        field = {
            (r["sex"], r["canonical_athlete_id"])
            for r in rows["observations"]
            if r["elo_eligible"]
        }
        covered = {(r["sex"], r["canonical_athlete_id"]) for r in rows["checkpoint"]}
        require(
            field
            == covered
            == {
                (r["sex"], r["canonical_athlete_id"]) for r in coverage["covered_keys"]
            },
            "checkpoint field scope missing/extra identity",
        )
        members = [
            {
                "event_id": r["event_id"],
                "sex": r["sex"],
                "canonical_athlete_id": r["canonical_athlete_id"],
            }
            for r in rows["observations"]
            if r["elo_eligible"]
        ]
        require(
            coverage["eligible_field_sha256"]
            == object_hash(
                sorted(
                    members,
                    key=lambda r: (r["event_id"], r["sex"], r["canonical_athlete_id"]),
                )
            )
            and coverage["canonical_keys_sha256"]
            == object_hash(coverage["covered_keys"]),
            "checkpoint field hash differs",
        )
    attempt = parse_json(
        relative_file(root, m["files"]["attempt"]["path"]).read_bytes()
    )
    require(
        attempt["status"] == "completed"
        and attempt["planned_event_ids"] == [e["event_id"] for e in registry]
        and attempt["inputs_sha256"] == m["plan_sha256"]
        and attempt["error"] is None,
        "attempt ledger incomplete/unbound",
    )
    require(
        attempt["outputs_sha256"]
        == {k: v["sha256"] for k, v in m["files"].items() if k != "attempt"},
        "attempt outputs differ from bundle",
    )
    return m


def select_candidate_bundle(
    root,
    expected_manifest_sha256,
    index,
    *,
    review_receipt,
    expected_review_sha256,
    expected_previous_index_sha256,
):
    """Select only an isolated consumer candidate index, never accepted histories.

    Explicit post-build arithmetic/consumer review receipt and compare-and-swap
    predecessor protect against selecting a subset/stale concurrent candidate.
    """
    m = validate_bundle(root, expected_manifest_sha256)
    review, _ = pinned_json(
        {"path": str(review_receipt), "sha256": expected_review_sha256}, Path.cwd()
    )
    require(
        review["phase"] == "candidate_selection"
        and review["manifest_sha256"] == expected_manifest_sha256
        and review["consumer_migration_sha256"]
        and review["arithmetic_review_sha256"],
        "independent candidate arithmetic/consumer review required",
    )
    require(
        index.parent.resolve() == root.parent.resolve() and not index.is_symlink(),
        "index must be isolated beside candidate bundles",
    )
    with selection_lock(index.parent / ".candidate-selection.lock"):
        actual = digest(index.read_bytes()) if index.exists() else None
        require(
            actual == expected_previous_index_sha256,
            "candidate selection predecessor changed",
        )
        atomic_file(
            index,
            canonical_bytes(
                {
                    "schema_version": "nordicnumbers.alpine-repair-candidate-index/v1",
                    "bundle_id": m["bundle_id"],
                    "manifest_sha256": expected_manifest_sha256,
                    "review_sha256": expected_review_sha256,
                    "previous_index_sha256": actual,
                    "production_selection": False,
                }
            )
            + b"\n",
        )


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--plan", type=Path, required=True)
    p.add_argument("--plan-sha256", required=True)
    p.add_argument("--output-root", type=Path, required=True)
    p.add_argument("--execution-release", type=Path)
    p.add_argument("--execution-release-sha256")
    args = p.parse_args(argv)
    try:
        result = write_candidate(
            args.plan,
            args.plan_sha256,
            args.output_root,
            release_receipt=args.execution_release,
            expected_release_sha256=args.execution_release_sha256,
        )
    except (RepairError, ValueError, KeyError, OSError) as error:
        print(
            json.dumps(
                {
                    "status": "blocked",
                    "error": str(error),
                    "publication_ready": False,
                    **(
                        {"checkpoint_selection_diagnostics": error.diagnostics}
                        if hasattr(error, "diagnostics")
                        else {}
                    ),
                }
            )
        )
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
