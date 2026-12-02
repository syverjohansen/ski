"""Versioned metadata adapters for the exact adopted existing-primary tuple.

The original247 policy/evidence and numeric routines remain independent. This
module only verifies source references/descriptors and closed authority bindings.
"""

from collections import Counter
from pathlib import Path
from alpine_repair_common import require, object_hash, digest, integer
from alpine_reconciliation_evidence import strict_json


def expanded_hashes():
    from alpine_reconciliation_evidence import declarations

    c = declarations()["contract"]
    return {
        k: c[k]["sha256"]
        for k in (
            "identity_implementation_policy",
            "expanded_stream_policy",
            "complete_scope_policy",
            "checkpoint_selection_policy",
        )
    }


def check_plan(plan, ctx):
    require(
        plan.get("newcomer_admission") is None,
        "N1/newcomer branch forbidden in reconciled replacement",
    )
    require(
        plan.get("stream_checkpoint")
        and plan.get("checkpoint_selection")
        and plan.get("checkpoint_scope_policy"),
        "reconciled replacement requires stream, scope AND selector",
    )
    for actual, expected in [
        (plan["stream_checkpoint"]["policy"], ctx.contract["expanded_stream_policy"]),
        (plan["checkpoint_selection"], ctx.contract["checkpoint_selection_policy"]),
        (plan["checkpoint_scope_policy"], ctx.contract["complete_scope_policy"]),
    ]:
        require(actual == expected, "reconciled plan authority tuple differs")


def load_selector(ref, root, stream_policy, ctx, dependencies=None):
    T = ctx.T
    require(
        ref["sha256"] == ctx.contract["checkpoint_selection_policy"]["sha256"],
        "unapproved reconciled selector",
    )
    require(
        stream_policy == ctx.S
        and T["root_stream_policy"] == ctx.contract["expanded_stream_policy"]
        and T["identity_reconciliation_policy"]
        == ctx.contract["identity_implementation_policy"],
        "selector requires exact reconciliation/stream pair",
    )
    base = strict_json(ctx.bytes_for(T["base_selection_policy"], root))
    require(
        T["exact_authorized_superseded_tie_groups"]
        == base["exact_authorized_superseded_tie_groups"],
        "earlier tie permissions changed",
    )
    old = {
        (r["sex"], r["canonical_athlete_id"], r["stream"]): r
        for r in base["stream_reference_authority"]
    }
    new = {
        (r["sex"], r["canonical_athlete_id"], r["stream"]): r
        for r in T["stream_reference_authority"]
    }
    ext = {
        (r["sex"], r["canonical_athlete_id"], r["stream"]): r
        for r in ctx.M["stream_reference_extension"]
    }
    require(
        not (set(old) & set(ext)) and set(new) == set(old) | set(ext),
        "selector reference scope changed",
    )
    require(
        all(new[k] == v for k, v in {**old, **ext}.items()),
        "selector old/extension reference retagged",
    )
    # The completed original diagnostic stays byte-pinned; extension is M, not a
    # rewritten original1976 record array or a generated self-assertion.
    diag = strict_json(ctx.bytes_for(T["complete_stream_diagnostic"], root))
    expected = [
        {
            "sex": r["sex"],
            "canonical_athlete_id": r["canonical_athlete_id"],
            "stream": r["stream"],
            "source_reference": r["root17f_bound_reference"],
            "root_identity_record_sha256": r["root17f_bound_identity_record_sha256"],
            "root_cell_sha256": r["root17f_bound_cell_sha256"],
        }
        for r in diag["records"]
    ]
    require(
        {(r["sex"], r["canonical_athlete_id"], r["stream"]): r for r in expected}
        == old,
        "base diagnostic differs from unchanged authority",
    )
    files = {
        "checkpoint_selection_policy": ctx.control_bytes["checkpoint_selection_policy"]
    }
    from alpine_checkpoint_selection import DEPENDENCIES

    for name in DEPENDENCIES:
        if dependencies is not None:
            require(
                dependencies[name]["sha256"] == T[name]["sha256"],
                "saved selector dependency changed",
            )
        files["checkpoint_selection_" + name] = ctx.bytes_for(T[name], root)
    return T, files


def validate_expanded_stream(
    spec, root, histories, observations, streams, previous, ctx
):
    from alpine_stream_checkpoint import (
        validate_stream_policy,
        order,
        source_record,
        status,
        OBSERVED,
        DECLARED,
        DIRECT,
    )
    from alpine_archive_init import root_record_hash

    S = ctx.S
    M = ctx.M
    ev = M["stream_evidence_extension"]
    R = ctx.R
    require(
        spec["policy"] == ctx.contract["expanded_stream_policy"]
        and spec["authority_as_of"] == S["issued_at"],
        "expanded stream policy/asof differs",
    )
    require(
        spec["evidence"] == S["base_evidence"]
        and spec["proposal"] == S["extension_evidence"],
        "base versus extension evidence roles differ",
    )
    base_spec = S["base_authority_spec"]
    base_policy = strict_json(ctx.bytes_for(base_spec["policy"], root))
    require(
        base_spec["policy"] == S["base_stream_policy"]
        and base_spec["evidence"] == S["base_evidence"],
        "original247 proof specification changed",
    )
    base = {(r["sex"], r["canonical_athlete_id"]): r for r in base_policy["records"]}
    approved = {(r["sex"], r["canonical_athlete_id"]): r for r in S["records"]}
    key = (R["source_identity"]["sex"], R["canonical_athlete_id"])
    require(
        key not in base
        and set(approved) == set(base) | {key}
        and len(approved) == len(S["records"]),
        "expanded policy key membership",
    )
    require(
        all(approved[k] == r for k, r in base.items()),
        "original247 policy records changed",
    )
    result = validate_stream_policy(
        base_spec,
        root,
        histories,
        observations,
        streams,
        previous,
        controls=ctx.bytes_for,
    )
    for d in result:
        d["policy_sha256"] = spec["policy"]["sha256"]
    p = approved[key]
    history = histories[key[0]]
    prefix = history["prefix"]
    rows = (
        list(prefix.for_id(key[1]))
        if hasattr(prefix, "for_id")
        else [r for r in prefix if r["row"]["ID"] == key[1]]
    )
    require(
        rows and len(rows) == ev["accepted_prefix_rows"],
        "reconciled prefix row membership differs",
    )
    selected = max(rows, key=lambda r: (order(r), r["line"]))
    row = selected["row"]
    selected_order = order(selected)
    require(
        sum(order(r) == selected_order for r in rows)
        == ev["selected_row_identical_order_count"]
        == 1,
        "reconciled final multiplicity",
    )
    require(
        history["sha256"] == R["source_primary_sha256"] == M["accepted_primary_sha256"],
        "reconciled primary source bytes differ",
    )
    sourcepath = p["selected_row"]["source_path"]
    revision = S["accepted_revision"]
    require(
        source_record(selected, revision, sourcepath)
        == p["selected_row"]
        == ev["selected_row"]
        == R["selected_source_row"]
        and selected["sha256"]
        == ev["selected_raw_record_sha256"]
        == M["selected_raw_record_sha256"],
        "reconciled selected source binding differs",
    )
    require(
        object_hash(ev) == p["identity_evidence_record_sha256"],
        "reconciled evidence record hash differs",
    )
    require(
        digest(row["Exp"].encode())
        == ev["source_experience_status"]["source_text_sha256"]
        and ev["source_experience_status"]["integer_nonnegative"] is True,
        "reconciled experience provenance differs",
    )
    integer(row["Exp"], "source experience")
    own = [
        r
        for r in observations
        if (r["sex"], r["canonical_athlete_id"]) == key and r["elo_eligible"]
    ]
    require(
        own and row["Date"] < min(r["date"] for r in own),
        "reconciled prior is not strictly earlier",
    )
    require(
        [
            {
                k: r[k]
                for k in ("source_event_id", "date", "discipline", "source_sha256")
            }
            for r in own
        ]
        == ev["own_scope_occurrences"],
        "reconciled own event set differs",
    )
    first = min(own, key=lambda r: (r["date"], r["sex"], r["race"]))
    require(
        all(first[k] == v for k, v in R["own_first_eligible_event"].items()),
        "first own eligible event changed",
    )
    require(
        p["transform"] == DIRECT
        and not (row["Event"] == "Offseason" and int(row["Season"]) == 2026),
        "reconciled DIRECT source branch differs",
    )
    require(
        p["preserve_original_experience_and_identity_metadata"] is True,
        "metadata preservation required",
    )
    pc = {c["stream"]: c for c in p["cells"]}
    ec = {c["stream"]: c for c in ev["cells"]}
    require(
        len(pc) == len(p["cells"]) == len(ec) == len(ev["cells"]) == len(streams)
        and set(pc) == set(ec) == set(streams),
        "reconciled stream membership differs",
    )
    cells = {}
    for stream, disciplines in streams.items():
        col = stream
        raw = row.get(col)
        kind = status(raw)
        proof = ec[stream]
        a = pc[stream]
        require(kind in ("finite", "blank"), "invalid reconciled source cell")
        older = [r for r in rows if order(r) < selected_order]
        require(
            all(
                status(r["row"].get(c)) in ("finite", "blank")
                for r in rows
                for c in (stream, previous[stream])
            ),
            "invalid reconciled prefix cell",
        )
        same = either = 0
        for r in older:
            for c in (stream, previous[stream]):
                st = status(r["row"].get(c))
                require(
                    st in ("finite", "blank"),
                    "malformed/nonfinite earlier reconciled source",
                )
                if st == "finite":
                    either += 1
                    same += c == col
        participation = [
            r
            for r in rows
            if r["row"]["Event"] != "Offseason"
            and (disciplines is None or r["row"]["Distance"] in disciplines)
        ]
        last = max(participation, key=lambda r: (order(r), r["line"]), default=None)
        latest = source_record(last, revision, sourcepath) if last else None
        expected_proof = {
            "stream": stream,
            "selected_cell_encoding": "source_text_sha256_no_value/v1",
            "selected_cell": dict(
                p["selected_row"],
                column=col,
                cell_status=kind,
                raw_value_sha256=digest(raw.encode()),
            ),
            "earlier_finite_same_column_count": same,
            "earlier_finite_either_column_count": either,
            "accepted_stream_participation_rows": len(participation),
            "latest_accepted_stream_participation": latest,
            "never_observed_stream_participation_in_primary_prefix": not participation,
            "malformed_or_nonfinite_prefix_cells": 0,
        }
        require(
            proof == expected_proof
            and a["source_cell_evidence_sha256"] == object_hash(proof)
            and a["source_row_sha256"] == object_hash(row)
            and a["source_column"] == col
            and a["actual_value_or_state_generated"] is False,
            "reconciled source-cell proof differs",
        )
        if kind == "blank":
            require(
                not either and not participation,
                "reconciled blank has prior observation",
            )
        tag = OBSERVED if kind == "finite" else DECLARED
        require(a["approved_origin_tag"] == tag, "reconciled origin retagged")
        cells[stream] = {
            "origin_tag": tag,
            "source_column": col,
            "source_cell_evidence_sha256": object_hash(proof),
            "source_row_sha256": object_hash(row),
            "raw_value": raw,
            "transform": DIRECT,
            "transform_applied_once": False,
            "derived_value_status": "pending_released_transform",
            "last_accepted_prefix_stream_update": latest,
            "earlier_finite_either_column_count": either,
            "accepted_stream_participation_rows": len(participation),
        }
    result.append(
        {
            "sex": key[0],
            "canonical_athlete_id": key[1],
            "representation": "reviewed_stream_cells/v1",
            "policy_sha256": spec["policy"]["sha256"],
            "policy_record_sha256": root_record_hash(p),
            "evidence_sha256": spec["evidence"]["sha256"],
            "identity_evidence_record_sha256": object_hash(ev),
            "source_history_sha256": history["sha256"],
            "source_rule_sha256": digest(
                Path(__file__).with_name("alpine_results_elo_replay.py").read_bytes()
            ),
            "selected_row": p["selected_row"],
            "selected_raw_record_sha256": selected["sha256"],
            "source_experience": row["Exp"],
            "transform": DIRECT,
            "cells": cells,
        }
    )
    counts = Counter(
        "finite" if c["origin_tag"] == OBSERVED else "blank"
        for d in result
        for c in d["cells"].values()
    )
    branches = Counter(d["transform"] for d in result)
    require(
        len(result) == spec["expected_identities"] == len(S["records"])
        and dict(counts) == S["counts"] == spec["expected_counts"]
        and dict(branches) == spec["expected_branches"],
        "expanded cell/branch counts differ",
    )
    return sorted(result, key=lambda d: (d["sex"], d["canonical_athlete_id"]))


def validate_field(observations, ctx):
    eligible = [r for r in observations if r["elo_eligible"]]
    keys = {(r["sex"], r["canonical_athlete_id"]) for r in eligible}
    members = [
        {
            "event_id": r["event_id"],
            "sex": r["sex"],
            "canonical_athlete_id": r["canonical_athlete_id"],
        }
        for r in eligible
    ]
    require(
        len(
            {
                tuple(r[k] for k in ("event_id", "sex", "canonical_athlete_id"))
                for r in members
            }
        )
        == len(members),
        "duplicate reconciled event member",
    )
    kh = object_hash(
        [{"sex": s, "canonical_athlete_id": cid} for s, cid in sorted(keys)]
    )
    fh = object_hash(
        sorted(
            members, key=lambda r: (r["event_id"], r["sex"], r["canonical_athlete_id"])
        )
    )
    require(
        kh
        == ctx.R["complete_canonical_keys_sha256"]
        == ctx.C["complete_canonical_keys_sha256"]
        == ctx.M["complete_keyset_metadata_sha256"]
        and fh
        == ctx.R["complete_eligible_field_sha256"]
        == ctx.C["complete_eligible_field_sha256"]
        == ctx.M["complete_eligible_field_sha256"],
        "reconciled complete field hash differs",
    )
