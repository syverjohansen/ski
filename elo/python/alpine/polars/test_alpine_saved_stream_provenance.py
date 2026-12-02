"""Reconcile internal hashes after semantic tampering; external authority stays fixed."""

import copy
from pathlib import Path
import unittest
from alpine_repair_common import (
    parse_json,
    canonical_bytes,
    digest,
    object_hash,
    jsonl_bytes,
    RepairError,
)
from alpine_stream_checkpoint import OBSERVED, DIRECT
from alpine_persisted_repair import validate_bundle
import test_alpine_stream_checkpoint as stream_tests


def rehash_tampered_bundle(
    bundle, manifest, *, stream="Downhill_Elo", cell_changes=None, top_changes=None
):
    """Equivalent to E's actual fictional saved-bundle attack, never real data."""
    m = copy.deepcopy(manifest)
    replacements = {}
    cell_changes = cell_changes or {}
    top_changes = top_changes or {}
    authority_keys = {
        "stream_checkpoint_policy",
        "stream_checkpoint_evidence",
        "stream_checkpoint_proposal",
        "checkpoint_scope_policy",
    }
    authority = {
        k: (bundle / m["files"][k]["path"]).read_bytes() for k in authority_keys
    }
    numeric_before = (bundle / m["files"]["rating_transitions"]["path"]).read_bytes()
    before = [parse_json(line) for line in numeric_before.splitlines()]

    def walk(x):
        if isinstance(x, list):
            return [walk(v) for v in x]
        if isinstance(x, str):
            return replacements.get(x, x)
        if not isinstance(x, dict):
            return x
        x = copy.deepcopy(x)
        target = (x.get("sex"), x.get("canonical_athlete_id")) == ("L", "1")
        if target and x.get("representation") == "reviewed_stream_cells/v1":
            x["cells"][stream].update(cell_changes)
            x.update(top_changes)
        if target and x.get("checkpoint_representation") == "reviewed_stream_cells/v1":
            x["stream_cell_provenance"][stream].update(cell_changes)
            if cell_changes.get("origin_tag") == OBSERVED:
                x["stream_cell_provenance"][stream]["derived_value_status"] = (
                    "transformed_observed_finite"
                )
            if "last_accepted_prefix_stream_update" in cell_changes:
                u = cell_changes["last_accepted_prefix_stream_update"]
                x["last_stream_update_keys"][stream] = u["csv_line"] if u else None
        x = {k: walk(v) for k, v in x.items()}
        for field in ("state_sha256", "transition_sha256"):
            if field in x:
                old = x[field]
                x[field] = object_hash({k: v for k, v in x.items() if k != field})
                replacements[old] = x[field]
        return x

    def rewrite(key):
        p = bundle / m["files"][key]["path"]
        old = p.read_bytes()
        data = (
            jsonl_bytes([walk(parse_json(line)) for line in old.splitlines()])
            if p.suffix == ".jsonl"
            else canonical_bytes(walk(parse_json(old))) + b"\n"
        )
        p.write_bytes(data)
        replacements[digest(old)] = digest(data)
        m["files"][key]["sha256"] = digest(data)

    first = [
        "checkpoint",
        "stream_checkpoint_metadata",
        "rating_transitions",
        "latest_rating_state",
        "classified_performance",
    ]
    for k in first:
        rewrite(k)
    for k, ref in m["files"].items():
        if (
            k not in first
            and k not in authority_keys
            and Path(ref["path"]).suffix in (".json", ".jsonl")
        ):
            rewrite(k)
    for k, v in list(m.items()):
        if isinstance(v, str):
            m[k] = replacements.get(v, v)
    data = canonical_bytes(m) + b"\n"
    (bundle / "manifest.json").write_bytes(data)
    assert all(
        (bundle / m["files"][k]["path"]).read_bytes() == data
        for k, data in authority.items()
    )
    after = [
        parse_json(line)
        for line in (bundle / m["files"]["rating_transitions"]["path"])
        .read_bytes()
        .splitlines()
    ]
    assert [(r["pre_ratings"], r["post_ratings"]) for r in before] == [
        (r["pre_ratings"], r["post_ratings"]) for r in after
    ]
    return digest(data)


class SavedStreamProvenanceTests(unittest.TestCase):
    setUp = stream_tests.StreamPolicyTests.setUp
    execute = stream_tests.StreamPolicyTests.execute

    def test_actual_writer_valid_mixed_origin_control(self):
        r = self.execute()
        m = validate_bundle(Path(r["bundle"]), r["manifest_sha256"])
        self.assertEqual(m["state_coverage"]["canonical_keys"], 8)

    def test_exact_E_unchanged_authority_blank_to_observed1300_rejects(self):
        r = self.execute()
        root = Path(r["bundle"])
        m = validate_bundle(root, r["manifest_sha256"])
        sha = rehash_tampered_bundle(
            root, m, cell_changes={"origin_tag": OBSERVED, "raw_value": "1300"}
        )
        with self.assertRaisesRegex(RepairError, "descriptor differs from root policy"):
            validate_bundle(root, sha)

    def test_rehashed_column_transform_update_and_proof_changes_reject(self):
        changes = [
            {"source_column": "Downhill_Elo"},
            {"transform": DIRECT},
            {"last_accepted_prefix_stream_update": {"csv_line": 123}},
            {"source_cell_evidence_sha256": "0" * 64},
            {"source_row_sha256": "0" * 64},
            {"earlier_finite_either_column_count": False},
        ]
        # Fresh tiny candidate and external authorities for each independent case.
        for change in changes:
            helper = stream_tests.StreamPolicyTests()
            helper.setUp()
            try:
                r = helper.execute()
                root = Path(r["bundle"])
                m = validate_bundle(root, r["manifest_sha256"])
                sha = rehash_tampered_bundle(root, m, cell_changes=change)
                with (
                    self.subTest(change=change),
                    self.assertRaisesRegex(
                        RepairError, "descriptor differs from root policy"
                    ),
                ):
                    validate_bundle(root, sha)
            finally:
                helper.doCleanups()

    def test_rehashed_top_identity_rawrecord_experience_and_rule_changes_reject(self):
        for change in [
            {"identity_evidence_record_sha256": "0" * 64},
            {"selected_raw_record_sha256": "0" * 64},
            {"source_experience": "999"},
            {"source_rule_sha256": "0" * 64},
        ]:
            helper = stream_tests.StreamPolicyTests()
            helper.setUp()
            try:
                r = helper.execute()
                root = Path(r["bundle"])
                m = validate_bundle(root, r["manifest_sha256"])
                sha = rehash_tampered_bundle(root, m, top_changes=change)
                with (
                    self.subTest(change=change),
                    self.assertRaisesRegex(
                        RepairError, "descriptor differs from root policy"
                    ),
                ):
                    validate_bundle(root, sha)
            finally:
                helper.doCleanups()
