"""Metadata proof and released materialization of reviewed mixed stream cells.

Never forward-fills or invents a stream event. Validation constructs no rating
vector; the numeric transform is isolated in materialize_stream_checkpoint.
"""

from collections import Counter
import math
from pathlib import Path
from alpine_repair_common import (
    require,
    pinned_json,
    pinned_bytes,
    relative_file,
    object_hash,
    digest,
    integer,
)
from alpine_archive_init import root_record_hash

REPRESENTATION = "reviewed_stream_cells/v1"
OBSERVED = "observed_accepted_finite_cell"
DECLARED = "declared_legacy_blank_BASE"
ROLLOVER = "delayed_previous_season_offseason_from_Pelo_once"
DIRECT = "identity_from_latest_Elo"


def status(raw):
    if not isinstance(raw, str):
        return "missing"
    if not raw.strip():
        return "blank"
    try:
        return "finite" if math.isfinite(float(raw)) else "nonfinite"
    except ValueError:
        return "malformed"


def order(record):
    row = record["row"]
    return row["Date"], int(row["Season"]), int(row["Race"])


def source_record(record, revision, path, column=None):
    r = record["row"]
    d = {
        "revision": revision,
        "source_path": path,
        "csv_line": record["line"],
        "full_row_sha256": object_hash(r),
        "date": r["Date"],
        "season": int(r["Season"]),
        "race": int(r["Race"]),
        "event": r["Event"],
        "discipline": r["Distance"],
    }
    if column is not None:
        d.update(
            column=column, raw_value=r.get(column), cell_status=status(r.get(column))
        )
    return d


def validate_stream_policy(
    spec,
    root,
    histories,
    observations,
    streams,
    previous,
    *,
    reconciliation=None,
    controls=None,
):
    if reconciliation is not None:
        from alpine_existing_primary_reconciliation import validate_expanded_stream

        return validate_expanded_stream(
            spec, root, histories, observations, streams, previous, reconciliation
        )

    def load_bytes(ref, root):
        if controls is None:
            return pinned_bytes(ref, root)
        path = Path(ref["path"])
        path = path if path.is_absolute() else root / path
        return controls(ref, root), path

    def load_json(ref, root):
        if controls is None:
            return pinned_json(ref, root)
        from alpine_reconciliation_evidence import strict_json

        raw, path = load_bytes(ref, root)
        return strict_json(raw), path

    def member_bytes(directory, name, sha):
        if controls is None:
            return relative_file(directory, name).read_bytes()
        require(
            not Path(name).is_absolute() and ".." not in Path(name).parts,
            "unsafe base proof member",
        )
        return controls({"path": str(directory / name), "sha256": sha}, root)

    policy, _ = load_json(spec["policy"], root)
    evidence, _ = load_json(spec["evidence"], root)
    proposal, _ = load_json(spec["proposal"], root)
    pins, _ = load_json(spec["source_pins"], root)
    load_bytes(spec["policy_review"], root)
    manifest, mp = load_json(spec["evidence_manifest"], root)
    for name, sha in manifest.items():
        require(
            digest(member_bytes(mp.parent, name, sha)) == sha,
            "stream evidence manifest changed",
        )
    for name in ("evidence", "proposal", "source_pins"):
        _, p = load_json(spec[name], root)
        require(
            p.is_relative_to(mp.parent) and str(p.relative_to(mp.parent)) in manifest,
            "stream proof outside manifest",
        )
    require(
        policy["schema_id"] == "nordicnumbers.root-alpine-stream-checkpoint-policy/v1"
        and policy["issuer"] == "root"
        and policy["status"] == "approved_for_reviewed_implementation_only",
        "wrong stream policy role",
    )
    require(
        policy["real_checkpoint_vectors_generated"] is False
        and policy["real_rating_initialization_or_replay_authorized"] is False
        and policy["production_activation_authorized"] is False,
        "stream policy is not execution authority",
    )
    require(
        policy["evidence_sha256"] == spec["evidence"]["sha256"]
        and policy["proposal_sha256"] == spec["proposal"]["sha256"]
        and policy["E_report_sha256"] == spec["policy_review"]["sha256"],
        "stream root authority chain differs",
    )
    require(
        spec["authority_as_of"] == policy["issued_at"]
        and policy["accepted_revision"]
        == evidence["source_revision"]
        == pins["revision"]
        == proposal["scope"]["accepted_revision"],
        "stream vintage/asof differs",
    )
    rule = [
        p
        for p in pins["sources"]
        if p["path"] == "elo/python/alpine/polars/alpine_results_elo_replay.py"
    ]
    require(len(rule) == 1, "one source rule required")
    require(
        digest(Path(__file__).with_name("alpine_results_elo_replay.py").read_bytes())
        == rule[0]["sha256"],
        "accepted stream rule changed",
    )
    primary = {p["path"]: p for p in pins["primary_files"]}
    pm = {(r["sex"], r["canonical_athlete_id"]): r for r in policy["records"]}
    em = {(r["sex"], r["canonical_athlete_id"]): r for r in evidence["records"]}
    require(
        len(pm)
        == len(policy["records"])
        == len(em)
        == len(evidence["records"])
        == spec["expected_identities"]
        and set(pm) == set(em),
        "stream scope membership differs",
    )
    own = {k: [] for k in pm}
    for r in observations:
        k = (r["sex"], r.get("canonical_athlete_id"))
        if k in own and r["elo_eligible"]:
            own[k].append(r)
    result = []
    counts = Counter()
    branches = Counter()
    for key, p in sorted(pm.items()):
        sex, cid = key
        ev = em[key]
        sourcepath = ev["selected_row"]["source_path"]
        require(
            sourcepath in primary
            and histories[sex]["sha256"] == primary[sourcepath]["sha256"],
            "primary history hash differs from stream authority",
        )
        require(own[key], "approved primary identity absent from eligible field")
        require(
            p["identity_evidence_record_sha256"] == object_hash(ev)
            and p["selected_row"] == ev["selected_row"],
            "stream per-ID evidence binding differs",
        )
        require(
            p["preserve_original_experience_and_identity_metadata"] is True,
            "stream identity/experience policy retagged",
        )
        prefix = histories[sex]["prefix"]

        def rows():
            return (
                prefix.for_id(cid)
                if hasattr(prefix, "for_id")
                else (r for r in prefix if r["row"]["ID"] == cid)
            )

        selected = max(rows(), key=lambda r: (order(r), r["line"]), default=None)
        require(selected is not None, "approved stream primary identity lacks prefix")
        row = selected["row"]
        selected_order = order(selected)
        require(
            sum(order(r) == selected_order for r in rows()) == 1
            and ev["selected_row_identical_order_count"] == 1,
            "ambiguous selected checkpoint order",
        )
        require(
            source_record(selected, policy["accepted_revision"], sourcepath)
            == p["selected_row"],
            "selected stream source row differs",
        )
        require(
            row["Date"] < min(r["date"] for r in own[key]),
            "checkpoint row is not before own first event",
        )
        integer(row["Exp"], "stream source experience")
        occurrences = [
            {
                "source_event_id": r["source_event_id"],
                "date": r["date"],
                "discipline": r["discipline"],
                "source_sha256": r["source_sha256"],
            }
            for r in own[key]
        ]
        require(
            occurrences == ev["own_scope_occurrences"],
            "stream own event membership changed",
        )
        rollover = row["Event"] == "Offseason" and int(row["Season"]) == 2026
        transform = ROLLOVER if rollover else DIRECT
        require(
            p["transform"] == transform and ev["legacy_rollover_branch"] == rollover,
            "checkpoint transform differs",
        )
        branches[transform] += 1
        pc = {c["stream"]: c for c in p["cells"]}
        ec = {c["stream"]: c for c in ev["cells"]}
        require(
            set(pc) == set(ec) == set(streams)
            and len(pc) == len(p["cells"]) == len(ec) == len(ev["cells"]),
            "exact stream proof set required",
        )
        cells = {}
        for stream in streams:
            col = previous[stream] if rollover else stream
            raw = row.get(col)
            kind = status(raw)
            proof = ec[stream]
            approved = pc[stream]
            require(
                kind in ("finite", "blank"), "malformed/nonfinite/missing selected cell"
            )
            require(
                proof["selected_cell"]
                == source_record(
                    selected, policy["accepted_revision"], sourcepath, col
                ),
                "selected cell raw authority differs",
            )
            require(
                approved["source_column"] == col
                and approved["source_row_sha256"] == object_hash(row)
                and approved["source_cell_evidence_sha256"] == object_hash(proof),
                "stream cell root binding differs",
            )
            same_count = either_count = update_count = 0
            last_record = None
            for r in rows():
                if order(r) < selected_order:
                    for c in (stream, previous[stream]):
                        raw_older = r["row"].get(c)
                        st = status(raw_older)
                        require(
                            st in ("finite", "blank"),
                            "malformed/nonfinite earlier stream cell",
                        )
                        if st == "finite":
                            either_count += 1
                            same_count += c == col
                if r["row"]["Event"] != "Offseason" and (
                    streams[stream] is None or r["row"]["Distance"] in streams[stream]
                ):
                    update_count += 1
                    if last_record is None or (order(r), r["line"]) > (
                        order(last_record),
                        last_record["line"],
                    ):
                        last_record = r
            last_update = (
                source_record(last_record, policy["accepted_revision"], sourcepath)
                if last_record
                else None
            )
            require(
                proof["earlier_finite_same_column_count"] == same_count
                and proof["earlier_finite_either_column_count"] == either_count
                and proof["accepted_stream_participation_rows"] == update_count
                and proof["latest_accepted_stream_participation"] == last_update
                and proof["never_observed_stream_participation_in_primary_prefix"]
                == (not update_count),
                "earlier stream proof/participation differs",
            )
            if kind == "blank":
                require(
                    not either_count and not update_count,
                    "blank cell has earlier finite evidence or stream participation",
                )
            tag = OBSERVED if kind == "finite" else DECLARED
            require(
                approved["approved_origin_tag"] == tag
                and approved["actual_value_or_state_generated"] is False,
                "stream source origin retagged",
            )
            counts["finite" if kind == "finite" else "blank"] += 1
            cells[stream] = {
                "origin_tag": tag,
                "source_column": col,
                "source_cell_evidence_sha256": object_hash(proof),
                "source_row_sha256": object_hash(row),
                "raw_value": raw,
                "transform": transform,
                "transform_applied_once": False,
                "derived_value_status": "pending_released_transform",
                "last_accepted_prefix_stream_update": last_update,
                "earlier_finite_either_column_count": either_count,
                "accepted_stream_participation_rows": update_count,
            }
        result.append(
            {
                "sex": sex,
                "canonical_athlete_id": cid,
                "representation": REPRESENTATION,
                "policy_sha256": spec["policy"]["sha256"],
                "policy_record_sha256": root_record_hash(p),
                "evidence_sha256": spec["evidence"]["sha256"],
                "identity_evidence_record_sha256": object_hash(ev),
                "source_history_sha256": histories[sex]["sha256"],
                "source_rule_sha256": rule[0]["sha256"],
                "selected_row": p["selected_row"],
                "selected_raw_record_sha256": selected["sha256"],
                "source_experience": row["Exp"],
                "transform": transform,
                "cells": cells,
            }
        )
    require(
        dict(counts) == policy["counts"] == spec["expected_counts"],
        "mixed stream cell counts differ",
    )
    require(
        dict(branches) == spec["expected_branches"],
        "stream transform branch counts differ",
    )
    return result


def materialize_stream_checkpoint(descriptor):
    """Only the released builder (or tiny synthetic tests) calls this function."""
    ratings = {}
    provenance = {}
    require(
        descriptor["representation"] == REPRESENTATION,
        "unknown checkpoint representation",
    )
    for stream, c in descriptor["cells"].items():
        require(
            c["transform_applied_once"] is False
            and c["derived_value_status"] == "pending_released_transform",
            "checkpoint transform already applied",
        )
        if c["origin_tag"] == OBSERVED:
            require(
                status(c["raw_value"]) == "finite", "finite checkpoint source required"
            )
            value = float(c["raw_value"])
        else:
            require(
                c["origin_tag"] == DECLARED
                and status(c["raw_value"]) == "blank"
                and c["earlier_finite_either_column_count"] == 0
                and c["accepted_stream_participation_rows"] == 0,
                "unapproved BASE or forwardfill",
            )
            value = 1300.0
        transform = c["transform"]
        require(transform in (ROLLOVER, DIRECT), "unknown checkpoint transform")
        ratings[stream] = (
            value * 0.85 + 1300.0 * 0.15 if transform == ROLLOVER else value
        )
        provenance[stream] = {
            **c,
            "transform_applied_once": True,
            "derived_value_status": "transformed_observed_finite"
            if c["origin_tag"] == OBSERVED
            else "transformed_declared_BASE",
        }
    return ratings, provenance


def validate_checkpoint_scope(
    ref,
    root,
    observations,
    stream_descriptors,
    archive_descriptors,
    cold_states,
    authority_hashes,
    *,
    reconciliation=None,
):
    if reconciliation is not None:
        require(
            ref["sha256"] == reconciliation.contract["complete_scope_policy"]["sha256"],
            "unapproved reconciled coverage",
        )
        policy = reconciliation.C
        from alpine_existing_primary_reconciliation import validate_field

        validate_field(observations, reconciliation)
    else:
        policy, _ = pinned_json(ref, root)
    require(
        policy["schema_id"]
        == (
            "nordicnumbers.root-alpine-repair-checkpoint-scope/v2"
            if reconciliation is not None
            else "nordicnumbers.root-alpine-repair-checkpoint-scope/v1"
        )
        and policy["issuer"] == "root"
        and policy["status"] == "approved_for_reviewed_implementation_only"
        and policy["real_checkpoint_or_replay_execution_authorized"] is False,
        "explicit checkpoint scope implementation authority required",
    )

    def keys(name):
        rows = policy[name]
        ks = {(r["sex"], r["canonical_athlete_id"]) for r in rows}
        require(len(ks) == len(rows), "duplicate policy coverage key")
        return ks

    observed = {(d["sex"], d["canonical_athlete_id"]) for d in stream_descriptors}
    archive = {(d["sex"], d["canonical_athlete_id"]) for d in archive_descriptors}
    new = set(cold_states)
    require(
        keys("required_existing_checkpoint_keys") == observed
        and keys("archive_initialization_keys") == archive
        and keys("newcomer_initialization_keys") == new,
        "checkpoint categories differ from exact policy keys",
    )
    require(
        not (observed & archive or observed & new or archive & new),
        "checkpoint categories overlap",
    )
    eligible = [r for r in observations if r["elo_eligible"]]
    require(
        all(r.get("canonical_athlete_id") for r in eligible),
        "unresolved eligible scope cannot be filtered",
    )
    members = [
        {
            "event_id": r["event_id"],
            "sex": r["sex"],
            "canonical_athlete_id": r["canonical_athlete_id"],
        }
        for r in eligible
    ]
    field = {(r["sex"], r["canonical_athlete_id"]) for r in eligible}
    require(
        len(members) == policy["expected_eligible_rows"]
        and len(field) == policy["expected_unique_keys"]
        and field == observed | archive | new,
        "complete eligible field differs from approved scope",
    )
    require(
        len({(r["event_id"], r["sex"], r["canonical_athlete_id"]) for r in eligible})
        == len(eligible),
        "duplicate field member",
    )
    require(
        policy["authorities"] == authority_hashes,
        "checkpoint scope source authorities differ",
    )
    return {
        "schema_version": "nordicnumbers.alpine-checkpoint-coverage/v1",
        "kind": "complete_repair_eligible_field",
        "scope_policy_sha256": ref["sha256"],
        "eligible_rows": len(eligible),
        "canonical_keys": len(field),
        "observed_checkpoint_keys": len(observed),
        "archive_initialization_keys": len(archive),
        "newcomer_initialization_keys": len(new),
        "covered_keys": [
            {"sex": s, "canonical_athlete_id": cid} for s, cid in sorted(field)
        ],
        "eligible_field_sha256": object_hash(
            sorted(
                members,
                key=lambda r: (r["event_id"], r["sex"], r["canonical_athlete_id"]),
            )
        ),
        "canonical_keys_sha256": object_hash(
            [{"sex": s, "canonical_athlete_id": cid} for s, cid in sorted(field)]
        ),
        "full_historical_pool_coverage": False,
        "future_uncovered_identity_policy": "reject_no_fallback",
    }


def saved_selected_sources(bundle_root, manifest, policy):
    """Find root-approved original rows in the unchanged compatibility prefix.

    Retain only selected records, not a second full in-memory history. Root row
    hashes identify records; source line identities stay those of the authority.
    """
    import csv

    targets = {(p["sex"], p["canonical_athlete_id"]): p for p in policy["records"]}
    require(
        len(targets) == len(policy["records"]), "duplicate saved stream authority key"
    )
    found = {}
    for sex, label in [("M", "men"), ("L", "ladies")]:
        ref = manifest["files"][label + "_classified_history"]
        path = relative_file(bundle_root, ref["path"])
        with path.open("rb") as handle:
            record_bytes = []

            def lines():
                for line in handle:
                    record_bytes.append(line)
                    yield line.decode("utf-8-sig")

            reader = csv.DictReader(lines())
            reader.fieldnames
            record_bytes.clear()
            for row in reader:
                raw = b"".join(record_bytes)
                record_bytes.clear()
                key = (sex, row["ID"])
                p = targets.get(key)
                if p is None or int(row["Season"]) >= 2027:
                    continue
                expected = p["selected_row"]
                if (row["Date"], int(row["Season"]), int(row["Race"])) != (
                    expected["date"],
                    expected["season"],
                    expected["race"],
                ):
                    continue
                require(key not in found, "ambiguous saved selected stream row")
                require(
                    object_hash(row) == expected["full_row_sha256"],
                    "saved selected row differs from root authority",
                )
                found[key] = {"row": row, "sha256": digest(raw)}
    require(
        set(found) == set(targets), "saved bundle lacks root-approved stream source row"
    )
    return found


def bind_saved_stream_descriptor(
    descriptor,
    approved,
    evidence,
    *,
    policy_sha256,
    evidence_sha256,
    source_history_sha256,
    source_rule_sha256,
    selected_source,
    streams,
    previous,
):
    """Independently reconstruct every descriptor field from external authority.

    A copied policy-record hash and self-consistent numeric1300 never authorize
    changing declared empty BASE into observed finite evidence.
    """
    d = descriptor
    p = approved
    ev = evidence
    row = selected_source["row"]
    require(
        (p["sex"], p["canonical_athlete_id"])
        == (ev["sex"], ev["canonical_athlete_id"]),
        "saved stream authority identity differs",
    )
    require(
        p["identity_evidence_record_sha256"] == object_hash(ev)
        and p["selected_row"] == ev["selected_row"]
        and p["selected_row"]["full_row_sha256"] == object_hash(row),
        "saved stream identity/selected evidence binding differs",
    )
    transform = (
        ROLLOVER
        if row["Event"] == "Offseason" and int(row["Season"]) == 2026
        else DIRECT
    )
    require(
        p["transform"] == transform
        and p["preserve_original_experience_and_identity_metadata"] is True,
        "saved stream transform/identity authority differs",
    )
    pc = {c["stream"]: c for c in p["cells"]}
    ec = {c["stream"]: c for c in ev["cells"]}
    require(
        len(pc) == len(p["cells"]) == len(ec) == len(ev["cells"]) == len(streams)
        and set(pc) == set(ec) == set(streams),
        "saved stream evidence membership differs",
    )
    cells = {}
    for stream in streams:
        a = pc[stream]
        proof = ec[stream]
        col = previous[stream] if transform == ROLLOVER else stream
        raw = row.get(col)
        kind = status(raw)
        tag = OBSERVED if kind == "finite" else DECLARED
        require(kind in ("finite", "blank"), "invalid saved stream source scalar")
        require(
            a["source_cell_evidence_sha256"] == object_hash(proof)
            and a["source_column"] == col
            and a["source_row_sha256"] == object_hash(row),
            "saved stream approved cell proof differs",
        )
        expected_cell = {**p["selected_row"], "column": col, "cell_status": kind}
        if proof.get("selected_cell_encoding") == "source_text_sha256_no_value/v1":
            expected_cell["raw_value_sha256"] = digest(raw.encode("utf-8"))
        else:
            require(
                "selected_cell_encoding" not in proof, "unknown stream source encoding"
            )
            expected_cell["raw_value"] = raw
        require(
            proof["selected_cell"] == expected_cell,
            "saved stream selected cell authority differs",
        )
        require(
            a["approved_origin_tag"] == tag
            and a["actual_value_or_state_generated"] is False,
            "saved stream approved origin differs",
        )
        earlier = proof["earlier_finite_either_column_count"]
        participation = proof["accepted_stream_participation_rows"]
        last = proof["latest_accepted_stream_participation"]
        if kind == "blank":
            require(
                earlier == 0 and participation == 0 and last is None,
                "saved BASE source has prior observation",
            )
        cells[stream] = {
            "origin_tag": tag,
            "source_column": col,
            "source_cell_evidence_sha256": object_hash(proof),
            "source_row_sha256": object_hash(row),
            "raw_value": raw,
            "transform": transform,
            "transform_applied_once": False,
            "derived_value_status": "pending_released_transform",
            "last_accepted_prefix_stream_update": last,
            "earlier_finite_either_column_count": earlier,
            "accepted_stream_participation_rows": participation,
        }
    expected = {
        "sex": p["sex"],
        "canonical_athlete_id": p["canonical_athlete_id"],
        "representation": REPRESENTATION,
        "policy_sha256": policy_sha256,
        "policy_record_sha256": root_record_hash(p),
        "evidence_sha256": evidence_sha256,
        "identity_evidence_record_sha256": object_hash(ev),
        "source_history_sha256": source_history_sha256,
        "source_rule_sha256": source_rule_sha256,
        "selected_row": p["selected_row"],
        "selected_raw_record_sha256": selected_source["sha256"],
        "source_experience": row["Exp"],
        "transform": transform,
        "cells": cells,
    }
    require(
        object_hash(d) == object_hash(expected),
        "saved stream descriptor differs from root policy and pinned evidence",
    )
    return expected
