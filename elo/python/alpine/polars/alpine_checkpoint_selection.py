"""Scoped source selection only: no rating values, transforms or state creation.

One bounded metadata selector serves preflight, builder and saved validation.
The external root file authorizes exact earlier multiplicity, never an alias.
"""

from collections import defaultdict
from alpine_repair_common import (
    RepairError,
    require,
    pinned_bytes,
    pinned_json,
    parse_json,
    object_hash,
    calendar,
    integer,
)

AUTHORITY_SHA256 = "fa19f481548b2e77eabe375791391e96c1ea80fa93bf3b39846a1f4f13e4b8e7"
STREAM_POLICY_SHA256 = (
    "17f22aabfe3f1c05a3432bfe3fbd21d822783450786fd46d71c943c75f59f06c"
)
DEPENDENCIES = (
    "complete_scope_policy",
    "complete_stream_diagnostic",
    "evidence_manifest",
    "personal_evidence_review",
    "root_stream_policy",
    "tie_evidence",
)


class SelectionError(RepairError):
    def __init__(self, diagnostics):
        self.diagnostics = diagnostics
        super().__init__("checkpoint source selection blocked: " + str(diagnostics))


def load_authority(ref, root, stream_policy, dependencies=None, *, reconciliation=None):
    if reconciliation is not None:
        from alpine_existing_primary_reconciliation import load_selector

        return load_selector(ref, root, stream_policy, reconciliation, dependencies)
    require(
        ref["sha256"] == AUTHORITY_SHA256, "unapproved checkpoint selection authority"
    )
    policy_bytes, _ = pinned_bytes(ref, root)
    policy = parse_json(policy_bytes)
    require(
        policy["schema_id"]
        == "nordicnumbers.alpine-scoped-checkpoint-selection-authority/v1"
        and policy["issuer"] == "root"
        and policy["status"] == "ADOPTED_FOR_REVIEWED_IMPLEMENTATION_ONLY"
        and policy["execution_released"] is False
        and policy["state_vectors_or_rating_math_authorized"] is False
        and policy["real_retry_or_cap_change_authorized"] is False,
        "wrong checkpoint selection authority role",
    )
    files = {"checkpoint_selection_policy": policy_bytes}
    loaded = {}
    for name in DEPENDENCIES:
        actual = dependencies[name] if dependencies else policy[name]
        require(
            actual["sha256"] == policy[name]["sha256"], "selection dependency retagged"
        )
        data, _ = pinned_bytes(actual, root)
        files["checkpoint_selection_" + name] = data
        if name != "personal_evidence_review":
            loaded[name] = parse_json(data)
    require(
        loaded["root_stream_policy"] == stream_policy,
        "selection stream authority differs",
    )
    require(
        policy["exact_authorized_superseded_tie_groups"]
        == loaded["tie_evidence"]["all_repeated_order_groups"],
        "selection tie ledger differs",
    )
    diag = loaded["complete_stream_diagnostic"]["records"]
    expected = [
        {
            "sex": d["sex"],
            "canonical_athlete_id": d["canonical_athlete_id"],
            "stream": d["stream"],
            "source_reference": d["root17f_bound_reference"],
            "root_identity_record_sha256": d["root17f_bound_identity_record_sha256"],
            "root_cell_sha256": d["root17f_bound_cell_sha256"],
        }
        for d in diag
    ]
    require(
        expected == policy["stream_reference_authority"],
        "selection stream ledger differs",
    )
    return policy, files


def source_ref(record, revision, sourcepath):
    row = record["row"]
    return {
        "revision": revision,
        "source_path": sourcepath,
        "csv_line": record["line"],
        "full_row_sha256": object_hash(row),
        "date": row["Date"],
        "season": integer(row["Season"], "selection season", 1),
        "race": integer(row["Race"], "selection race"),
        "event": row["Event"],
        "discipline": row["Distance"],
    }


def select_sources(histories, policy, stream_policy, streams, *, authority_sha256=None):
    """Exhaust complete scoped prefix before accepting any references.

    Retain compact per-order signatures, not all historical row dictionaries.
    Only ultimate rows are retained for the separately released materializer.
    Returned proof contains references only, never derived rating scalars.
    """
    diagnostics = []

    def bad(code, **fields):
        diagnostics.append({"code": code, **fields})

    approved = {
        (p["sex"], p["canonical_athlete_id"]): p for p in stream_policy["records"]
    }
    require(
        len(approved)
        == len(stream_policy["records"])
        == policy["selected_primary_identities"],
        "selection key scope differs",
    )
    inputs = {p["sex"]: p for p in policy["primary_inputs"]}
    ties = {
        (g["sex"], g["canonical_athlete_id"], tuple(g["order"])): g
        for g in policy["exact_authorized_superseded_tie_groups"]
    }
    require(
        len(ties)
        == len(policy["exact_authorized_superseded_tie_groups"])
        == policy["expected_group_count"],
        "duplicate/incorrect approved tie group",
    )
    refs = {
        (r["sex"], r["canonical_athlete_id"], r["stream"]): r
        for r in policy["stream_reference_authority"]
    }
    require(
        len(refs)
        == len(policy["stream_reference_authority"])
        == policy["expected_stream_reference_count"],
        "duplicate stream reference authority",
    )
    orders = defaultdict(lambda: defaultdict(list))
    selected, updates = {}, {}
    count = 0
    for sex, history in histories.items():
        require(
            sex in inputs and history["sha256"] == inputs[sex]["sha256"],
            "selection primary hash/sex differs",
        )
        for record in history["prefix"]:
            row = record["row"]
            key = (sex, row["ID"])
            if key not in approved:
                continue
            count += 1
            require(
                count <= policy["expected_complete_scoped_prefix_rows"],
                "selection scoped row bound exceeded",
            )
            try:
                calendar(row["Date"])
                order = (
                    row["Date"],
                    integer(row["Season"], "selection season", 1),
                    integer(row["Race"], "selection race"),
                )
                require(
                    row["Sex"] == sex and order[1] < 2027,
                    "selection sex/cutoff differs",
                )
                require(
                    type(record["line"]) is int and record["line"] > 1,
                    "invalid physical source line",
                )
            except (ValueError, KeyError, TypeError) as error:
                bad(
                    "invalid_order_source",
                    key=key,
                    line=record["line"],
                    error=str(error),
                )
                continue
            p = approved[key]
            ref = source_ref(
                record, stream_policy["accepted_revision"], inputs[sex]["path"]
            )
            signature = {
                "reference": ref,
                "raw_sha256": record["sha256"],
                "without_Event_sha256": object_hash(
                    {k: v for k, v in row.items() if k != "Event"}
                ),
            }
            orders[key][order].append(signature)
            if key not in selected or order > selected[key][0]:
                selected[key] = (order, record)
            if row["Event"] != "Offseason":
                for stream, disciplines in streams.items():
                    if disciplines is None or row["Distance"] in disciplines:
                        k = (*key, stream)
                        if k not in updates or (*order, record["line"]) > updates[k][0]:
                            updates[k] = ((*order, record["line"]), ref)
    if count != policy["expected_complete_scoped_prefix_rows"]:
        bad(
            "scoped_prefix_count",
            actual=count,
            expected=policy["expected_complete_scoped_prefix_rows"],
        )
    seen_ties = set()
    records = []
    for key, p in sorted(approved.items()):
        if key not in selected:
            bad("missing_key", key=key)
            continue
        maximum, chosen = selected[key]
        for order, members in sorted(orders[key].items()):
            if len(members) < 2:
                continue
            lines = sorted(m["reference"]["csv_line"] for m in members)
            if order == maximum:
                bad("final_multiplicity", key=key, order=order, lines=lines)
                continue
            tk = (*key, order)
            g = ties.get(tk)
            if g is None:
                bad("unlisted_earlier_multiplicity", key=key, order=order, lines=lines)
                continue
            actual = sorted(members, key=lambda m: m["reference"]["csv_line"])
            expected = sorted(g["rows"], key=lambda m: m["csv_line"])
            valid = (
                len(actual) == len(expected) == 2
                and len({m["without_Event_sha256"] for m in actual}) == 1
            )
            values = [
                {
                    "csv_line": m["reference"]["csv_line"],
                    "raw_value": m["reference"]["event"],
                }
                for m in actual
            ]
            valid = (
                valid
                and g["differing_fields"] == {"Event": values}
                and len({v["raw_value"] for v in values}) == 2
            )
            for a, e in zip(actual, expected):
                v = a["reference"]
                valid = valid and (
                    v["csv_line"],
                    v["full_row_sha256"],
                    a["raw_sha256"],
                    v["event"],
                    v["date"],
                    v["season"],
                    v["race"],
                    v["discipline"],
                    v["source_path"],
                ) == (
                    e["csv_line"],
                    e["full_row_object_sha256"],
                    e["raw_csv_record_sha256"],
                    e["event"],
                    e["date"],
                    e["season"],
                    e["race"],
                    e["discipline"],
                    e["source_path"],
                )
                valid = valid and (e["sex"], e["canonical_athlete_id"]) == key
            final = g["ultimate_selected_metadata"]
            valid = (
                valid
                and final["csv_line"] == chosen["line"]
                and final["full_row_object_sha256"] == object_hash(chosen["row"])
                and final["raw_csv_record_sha256"] == chosen["sha256"]
            )
            if not valid:
                bad("approved_tie_source_changed", key=key, order=order, lines=lines)
            else:
                seen_ties.add(tk)
        final_ref = source_ref(
            chosen, stream_policy["accepted_revision"], inputs[key[0]]["path"]
        )
        if final_ref != p["selected_row"]:
            bad("final_source_binding", key=key, line=chosen["line"])
        stream_refs = {}
        pc = {c["stream"]: c for c in p["cells"]}
        for stream in streams:
            k = (*key, stream)
            actual = updates[k][1] if k in updates else None
            authority = refs.get(k)
            if (
                not authority
                or authority["source_reference"] != actual
                or authority["root_identity_record_sha256"]
                != p["identity_evidence_record_sha256"]
                or authority["root_cell_sha256"]
                != pc[stream]["source_cell_evidence_sha256"]
            ):
                bad("stream_reference_binding", key=key, stream=stream)
            stream_refs[stream] = actual
        records.append(
            {
                "sex": key[0],
                "canonical_athlete_id": key[1],
                "selected_source": final_ref,
                "selected_raw_record_sha256": chosen["sha256"],
                "stream_references": stream_refs,
            }
        )
    if seen_ties != set(ties):
        bad(
            "approved_tie_membership",
            missing=[list(k) for k in sorted(set(ties) - seen_ties)],
        )
    if diagnostics:
        raise SelectionError(diagnostics)
    proof = {
        "schema_id": "nordicnumbers.alpine-checkpoint-selection-proof/v1",
        "authority_sha256": authority_sha256 or AUTHORITY_SHA256,
        "scoped_prefix_rows": count,
        "tie_groups": len(seen_ties),
        "records": records,
    }
    return {"selected": {k: r for k, (_, r) in selected.items()}, "proof": proof}


def saved_selection(
    bundle_root, manifest, stream_policy, streams, *, reconciliation=None
):
    """Recompute from actual consumed compatibility bytes, not saved claims."""
    import hashlib
    from alpine_history_stream import VerifiedCSV

    refs = manifest["files"]
    ref = refs["checkpoint_selection_policy"]
    policy, _ = load_authority(
        {"path": ref["path"], "sha256": ref["sha256"]},
        bundle_root,
        stream_policy,
        {
            name: {
                "path": refs["checkpoint_selection_" + name]["path"],
                "sha256": refs["checkpoint_selection_" + name]["sha256"],
            }
            for name in DEPENDENCIES
        },
        reconciliation=reconciliation,
    )

    def prefix(sex, label):
        r = refs[label + "_classified_history"]
        sha = hashlib.sha256()
        with VerifiedCSV(
            {"path": r["path"], "sha256": r["sha256"]}, bundle_root
        ) as reader:
            sha.update(reader.header)
            for record in reader:
                row = record["row"]
                calendar(row["Date"])
                require(row["Sex"] == sex, "saved selection wrong-sex source")
                if integer(row["Season"], "saved selection season", 1) < 2027:
                    sha.update(record["raw"])
                    yield record
        require(
            sha.hexdigest() == manifest["prefix_bytes_sha256"][sex],
            "saved selection prefix bytes differ",
        )

    histories = {
        sex: {
            "sha256": manifest["source_history_sha256"][sex],
            "prefix": prefix(sex, label),
        }
        for sex, label in (("M", "men"), ("L", "ladies"))
    }
    selection = select_sources(
        histories,
        policy,
        stream_policy,
        streams,
        authority_sha256=ref["sha256"] if reconciliation is not None else None,
    )
    r = refs["checkpoint_selection_proof"]
    proof, _ = pinned_json({"path": r["path"], "sha256": r["sha256"]}, bundle_root)
    require(
        proof == selection["proof"],
        "saved checkpoint selection proof differs from raw authority",
    )
    return selection
