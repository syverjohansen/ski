"""Fictional prefix/cell proofs only. Never initializes real checkpoint vectors."""

import copy, csv, tempfile, unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch
from alpine_repair_common import RepairError, object_hash, parse_json, digest
from alpine_stream_checkpoint import (
    validate_stream_policy,
    materialize_stream_checkpoint,
    validate_checkpoint_scope,
    source_record,
    status,
    order,
    OBSERVED,
    DECLARED,
    ROLLOVER,
    DIRECT,
)
from alpine_persisted_repair import (
    STREAMS,
    PREVIOUS_COLUMNS,
    history_input,
    source_code_sha256,
    prepare_inputs,
    write_candidate,
    validate_bundle,
    checkpoint,
    event_metadata,
)
from alpine_results_gap import MissingRace
from test_alpine_persisted_repair import synthetic_inputs, dump, pin


def stream_fixture(root):
    plan, path, out = synthetic_inputs(root)
    proof = root / "stream-proof"
    proof.mkdir()
    histories = {}
    for sex in ("M", "L"):
        hp = Path(plan["histories"][sex]["path"])
        with hp.open(newline="") as f:
            reader = csv.DictReader(f)
            fields = reader.fieldnames
            rows = list(reader)
        for r in rows:
            if r["Season"] != "2027":
                for s in ("Downhill_Elo", "Combined_Elo"):
                    r[s] = ""
                    r[PREVIOUS_COLUMNS[s]] = ""
        # Nonparticipant remains byte-preserved in training prefix but must not
        # be silently covered by this repair's eight fictional field identities.
        unused = dict(rows[0])
        unused.update(
            ID="99", Skier="Uncovered", Date="2025-01-01", Season="2025", Race="1"
        )
        rows.insert(0, unused)
        with hp.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields, lineterminator="\r\n")
            w.writeheader()
            w.writerows(rows)
        plan["histories"][sex] = pin(hp)
        histories[sex] = history_input(plan["histories"][sex], path.parent, sex)
    observations = []
    for e in plan["events"]:
        c = parse_json(Path(e["candidate"]["path"]).read_bytes())
        ev = event_metadata(MissingRace(**e["event"]))
        observations.extend(
            {**r, **ev, "source_sha256": c["source_sha256"]} for r in c["observations"]
        )
    revision = "fictional"
    records = []
    policy_records = []
    totals = Counter()
    branches = Counter()
    primary = []
    for sex, h in histories.items():
        sourcepath = f"elo/python/alpine/polars/excel365/{'men' if sex == 'M' else 'ladies'}_chrono.csv"
        primary.append({"path": sourcepath, "sha256": h["sha256"]})
        for cid in ("1", "2", "3", "4"):
            rows = [r for r in h["prefix"] if r["row"]["ID"] == cid]
            selected = max(rows, key=lambda r: (order(r), r["line"]))
            roll = (
                selected["row"]["Event"] == "Offseason"
                and selected["row"]["Season"] == "2026"
            )
            transform = ROLLOVER if roll else DIRECT
            branches[transform] += 1
            older = [r for r in rows if order(r) < order(selected)]
            own = [
                o
                for o in observations
                if (o["sex"], o["canonical_athlete_id"]) == (sex, cid)
                and o["elo_eligible"]
            ]
            cells = []
            pc = []
            for stream in STREAMS:
                col = PREVIOUS_COLUMNS[stream] if roll else stream
                kind = status(selected["row"][col])
                same = [r for r in older if status(r["row"][col]) == "finite"]
                either = [
                    (r, c)
                    for r in older
                    for c in (stream, PREVIOUS_COLUMNS[stream])
                    if status(r["row"][c]) == "finite"
                ]
                updates = [
                    r
                    for r in rows
                    if r["row"]["Event"] != "Offseason"
                    and (
                        STREAMS[stream] is None
                        or r["row"]["Distance"] in STREAMS[stream]
                    )
                ]
                last = (
                    source_record(
                        max(updates, key=lambda r: (order(r), r["line"])),
                        revision,
                        sourcepath,
                    )
                    if updates
                    else None
                )
                c = {
                    "stream": stream,
                    "selected_cell": source_record(selected, revision, sourcepath, col),
                    "earlier_finite_same_column_count": len(same),
                    "earlier_finite_either_column_count": len(either),
                    "accepted_stream_participation_rows": len(updates),
                    "latest_accepted_stream_participation": last,
                    "never_observed_stream_participation_in_primary_prefix": not updates,
                }
                cells.append(c)
                totals[kind] += 1
                pc.append(
                    {
                        "stream": stream,
                        "source_column": col,
                        "source_row_sha256": object_hash(selected["row"]),
                        "source_cell_evidence_sha256": object_hash(c),
                        "approved_origin_tag": OBSERVED
                        if kind == "finite"
                        else DECLARED,
                        "actual_value_or_state_generated": False,
                    }
                )
            record = {
                "sex": sex,
                "canonical_athlete_id": cid,
                "selected_row": source_record(selected, revision, sourcepath),
                "selected_row_identical_order_count": 1,
                "legacy_rollover_branch": roll,
                "own_scope_occurrences": [
                    {
                        "source_event_id": r["source_event_id"],
                        "date": r["date"],
                        "discipline": r["discipline"],
                        "source_sha256": r["source_sha256"],
                    }
                    for r in own
                ],
                "cells": cells,
            }
            records.append(record)
            policy_records.append(
                {
                    "sex": sex,
                    "canonical_athlete_id": cid,
                    "selected_row": record["selected_row"],
                    "identity_evidence_record_sha256": object_hash(record),
                    "transform": transform,
                    "cells": pc,
                    "preserve_original_experience_and_identity_metadata": True,
                }
            )
    er = dump(
        proof / "evidence.json", {"source_revision": revision, "records": records}
    )
    pr = dump(proof / "proposal.json", {"scope": {"accepted_revision": revision}})
    sp = dump(
        proof / "source-pins.json",
        {
            "revision": revision,
            "primary_files": primary,
            "sources": [
                {
                    "path": "elo/python/alpine/polars/alpine_results_elo_replay.py",
                    "sha256": digest(
                        Path(__file__)
                        .with_name("alpine_results_elo_replay.py")
                        .read_bytes()
                    ),
                }
            ],
        },
    )
    mr = dump(
        proof / "manifest.json",
        {Path(r["path"]).name: r["sha256"] for r in [er, pr, sp]},
    )
    report = proof / "review.md"
    report.write_text("Synthetic external review")
    rr = pin(report)
    policy = {
        "schema_id": "nordicnumbers.root-alpine-stream-checkpoint-policy/v1",
        "issuer": "root",
        "status": "approved_for_reviewed_implementation_only",
        "issued_at": "2026-12-01T00:00:00Z",
        "accepted_revision": revision,
        "evidence_sha256": er["sha256"],
        "proposal_sha256": pr["sha256"],
        "E_report_sha256": rr["sha256"],
        "real_checkpoint_vectors_generated": False,
        "real_rating_initialization_or_replay_authorized": False,
        "production_activation_authorized": False,
        "records": policy_records,
        "counts": dict(totals),
    }
    pol = dump(proof / "policy.json", policy)
    spec = {
        "policy": pol,
        "evidence": er,
        "proposal": pr,
        "source_pins": sp,
        "evidence_manifest": mr,
        "policy_review": rr,
        "authority_as_of": policy["issued_at"],
        "expected_identities": 8,
        "expected_counts": dict(totals),
        "expected_branches": dict(branches),
    }
    keys = [
        {"sex": s, "canonical_athlete_id": cid}
        for s in ("L", "M")
        for cid in ("1", "2", "3", "4")
    ]
    scope = dump(
        proof / "scope.json",
        {
            "schema_id": "nordicnumbers.root-alpine-repair-checkpoint-scope/v1",
            "issuer": "root",
            "status": "approved_for_reviewed_implementation_only",
            "real_checkpoint_or_replay_execution_authorized": False,
            "expected_eligible_rows": 8,
            "expected_unique_keys": 8,
            "required_existing_checkpoint_keys": keys,
            "archive_initialization_keys": [],
            "newcomer_initialization_keys": [],
            "authorities": {
                "existing_checkpoint_policy_sha256": pol["sha256"],
                "archive_prior_policy_sha256": None,
                "sole_newcomer_policy_sha256": None,
            },
        },
    )
    plan.update(
        stream_checkpoint=spec,
        checkpoint_scope_policy=scope,
        source_code_sha256=source_code_sha256(),
    )
    dump(path, plan)
    return plan, path, out, histories, observations, policy


class StreamPolicyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.plan, self.path, self.out, self.histories, self.obs, self.policy = (
            stream_fixture(self.root)
        )

    def descriptors(self):
        return validate_stream_policy(
            self.plan["stream_checkpoint"],
            self.path.parent,
            self.histories,
            self.obs,
            STREAMS,
            PREVIOUS_COLUMNS,
        )

    def test_metadata_validation_no_vector_or_update(self):
        with patch(
            "alpine_stream_checkpoint.materialize_stream_checkpoint"
        ) as materialize:
            ds = self.descriptors()
        materialize.assert_not_called()
        self.assertEqual(len(ds), 8)
        self.assertEqual(
            Counter(c["origin_tag"] for d in ds for c in d["cells"].values()),
            {OBSERVED: 48, DECLARED: 16},
        )
        self.assertFalse(any("ratings" in d for d in ds))

    def test_numeric_once_no_floor_and_older_direct(self):
        ds = self.descriptors()
        d = next(d for d in ds if (d["sex"], d["canonical_athlete_id"]) == ("L", "1"))
        ratings, proof = materialize_stream_checkpoint(d)
        self.assertAlmostEqual(ratings["Elo"], 1391 * 0.85 + 195)
        self.assertEqual(ratings["Downhill_Elo"], 1300)
        self.assertEqual(proof["Downhill_Elo"]["origin_tag"], DECLARED)
        self.assertIsNone(proof["Downhill_Elo"]["last_accepted_prefix_stream_update"])
        direct = copy.deepcopy(d)
        direct["cells"]["Elo"].update(transform=DIRECT, raw_value="-10")
        self.assertEqual(materialize_stream_checkpoint(direct)[0]["Elo"], -10)
        direct["cells"]["Elo"]["transform_applied_once"] = True
        with self.assertRaisesRegex(RepairError, "already applied"):
            materialize_stream_checkpoint(direct)

    def test_blank_with_earlier_finite_or_participation_rejects(self):
        d = self.descriptors()[0]
        for field in (
            "earlier_finite_either_column_count",
            "accepted_stream_participation_rows",
        ):
            bad = copy.deepcopy(d)
            bad["cells"]["Downhill_Elo"][field] = 1
            with self.assertRaisesRegex(RepairError, "unapproved BASE"):
                materialize_stream_checkpoint(bad)

    def test_malformed_nonfinite_or_retagged_source_rejects(self):
        for value in ("nan", "inf", "broken"):
            d = copy.deepcopy(self.descriptors()[0])
            d["cells"]["Elo"]["raw_value"] = value
            with self.assertRaisesRegex(RepairError, "finite checkpoint"):
                materialize_stream_checkpoint(d)
        self.policy["records"][0]["cells"][0]["approved_origin_tag"] = DECLARED
        self.plan["stream_checkpoint"]["policy"] = dump(
            Path(self.plan["stream_checkpoint"]["policy"]["path"]), self.policy
        )
        with self.assertRaisesRegex(RepairError, "retagged"):
            self.descriptors()

    def test_legacy_unlisted_checkpoint_remains_strict(self):
        with self.assertRaisesRegex(RepairError, "missing"):
            checkpoint(self.histories, [], None)

    def test_eligible_scope_missing_extra_or_authority_mismatch_rejects(self):
        spec = self.plan["stream_checkpoint"]
        ds = self.descriptors()
        auth = {
            "existing_checkpoint_policy_sha256": spec["policy"]["sha256"],
            "archive_prior_policy_sha256": None,
            "sole_newcomer_policy_sha256": None,
        }
        coverage = validate_checkpoint_scope(
            self.plan["checkpoint_scope_policy"],
            self.path.parent,
            self.obs,
            ds,
            [],
            {},
            auth,
        )
        self.assertEqual(coverage["canonical_keys"], 8)
        self.assertFalse(coverage["full_historical_pool_coverage"])
        with self.assertRaisesRegex(RepairError, "categories"):
            validate_checkpoint_scope(
                self.plan["checkpoint_scope_policy"],
                self.path.parent,
                self.obs,
                ds[:-1],
                [],
                {},
                auth,
            )
        with self.assertRaisesRegex(RepairError, "eligible field"):
            validate_checkpoint_scope(
                self.plan["checkpoint_scope_policy"],
                self.path.parent,
                self.obs[1:],
                ds,
                [],
                {},
                auth,
            )

    def execute(self):
        dump(self.path, self.plan)
        release = dump(
            self.root / "release.json",
            {
                "phase": "isolated_rating_candidate",
                "plan_sha256": digest(self.path.read_bytes()),
                "source_code_sha256": source_code_sha256(),
                "execution_released": True,
            },
        )
        return write_candidate(
            self.path,
            digest(self.path.read_bytes()),
            self.out,
            release_receipt=Path(release["path"]),
            expected_release_sha256=release["sha256"],
        )

    def test_default_dry_no_stream_materialization(self):
        with (
            patch(
                "alpine_persisted_repair.materialize_stream_checkpoint"
            ) as materialize,
            patch("alpine_persisted_repair.update_ordered_ratings") as update,
        ):
            p = prepare_inputs(self.plan, self.path.parent)
            r = write_candidate(self.path, digest(self.path.read_bytes()), self.out)
        materialize.assert_not_called()
        update.assert_not_called()
        self.assertEqual(p["states"], {})
        self.assertFalse(self.out.exists())
        self.assertFalse(r["rating_generation_performed"])

    def test_actual_fictional_writer_preserves_unrelated_prefix_and_declares_coverage(
        self,
    ):
        r = self.execute()
        bundle = Path(r["bundle"])
        m = validate_bundle(bundle, r["manifest_sha256"])
        self.assertEqual(m["state_coverage"]["canonical_keys"], 8)
        states = [
            parse_json(line)
            for line in (bundle / m["files"]["checkpoint"]["path"])
            .read_bytes()
            .splitlines()
        ]
        self.assertFalse(any(s["canonical_athlete_id"] == "99" for s in states))
        for s in states:
            self.assertEqual(
                s["stream_cell_provenance"]["Downhill_Elo"]["origin_tag"], DECLARED
            )
            self.assertIsNone(s["last_stream_update_keys"]["Downhill_Elo"])
        for sex, label in [("M", "men"), ("L", "ladies")]:
            self.assertTrue(
                (bundle / m["files"][label + "_classified_history"]["path"])
                .read_bytes()
                .startswith(self.histories[sex]["prefix_bytes"])
            )


class StreamPrefixGuardTests(unittest.TestCase):
    setUp = StreamPolicyTests.setUp

    def test_recomputed_earlier_finite_and_participation_cannot_be_hidden(self):
        for field, value in [("Downhill_Pelo", "1400"), ("Distance", "Downhill")]:
            histories = copy.deepcopy({sex: {**h, "prefix": list(h["prefix"])} for sex, h in self.histories.items()})
            row = next(
                r["row"]
                for r in histories["L"]["prefix"]
                if r["row"]["ID"] == "1" and r["row"]["Event"] != "Offseason"
            )
            row[field] = value
            with (
                self.subTest(field=field),
                self.assertRaisesRegex(RepairError, "earlier stream proof"),
            ):
                validate_stream_policy(
                    self.plan["stream_checkpoint"],
                    self.path.parent,
                    histories,
                    self.obs,
                    STREAMS,
                    PREVIOUS_COLUMNS,
                )

    def test_ambiguous_latest_order_rejects(self):
        histories = copy.deepcopy({sex: {**h, "prefix": list(h["prefix"])} for sex, h in self.histories.items()})
        row = max(
            (r for r in histories["L"]["prefix"] if r["row"]["ID"] == "1"), key=order
        )
        histories["L"]["prefix"].append(copy.deepcopy(row))
        with self.assertRaisesRegex(RepairError, "ambiguous"):
            validate_stream_policy(
                self.plan["stream_checkpoint"],
                self.path.parent,
                histories,
                self.obs,
                STREAMS,
                PREVIOUS_COLUMNS,
            )
