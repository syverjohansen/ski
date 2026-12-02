"""Fictional histories only, no actual state/replay or real input scan."""

import copy, csv, tempfile, unittest
from collections import defaultdict
from pathlib import Path
from unittest.mock import patch
import alpine_checkpoint_selection as selector
from alpine_repair_common import (
    object_hash,
    parse_json,
    RepairError,
    digest,
    canonical_bytes,
)
from alpine_stream_checkpoint import order
from alpine_persisted_repair import (
    STREAMS,
    write_candidate,
    validate_bundle,
    source_code_sha256,
)
from test_alpine_persisted_repair import dump, pin, synthetic_inputs
from test_alpine_stream_checkpoint import stream_fixture


def fixture(root):
    def with_tie(r):
        plan, path, out = synthetic_inputs(r)
        hp = Path(plan["histories"]["L"]["path"])
        with hp.open(newline="") as f:
            rd = csv.DictReader(f)
            fields = rd.fieldnames
            rows = list(rd)
        i = next(
            i
            for i, x in enumerate(rows)
            if x["ID"] == "1" and x["Date"] == "2026-01-03"
        )
        rows[i]["Event"] = "Invented A"
        rows.insert(i + 1, dict(rows[i], Event="Invented B"))
        with hp.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields, lineterminator="\r\n")
            w.writeheader()
            w.writerows(rows)
        plan["histories"]["L"] = pin(hp)
        dump(path, plan)
        return plan, path, out

    with patch("test_alpine_stream_checkpoint.synthetic_inputs", side_effect=with_tie):
        plan, path, out, histories, obs, sp = stream_fixture(root)
    groups = []
    refs = []
    n = 0
    primary = []
    ev = parse_json(Path(plan["stream_checkpoint"]["evidence"]["path"]).read_bytes())
    em = {(e["sex"], e["canonical_athlete_id"]): e for e in ev["records"]}

    def meta(r, sex, sourcepath):
        x = r["row"]
        return dict(
            sex=sex,
            canonical_athlete_id=x["ID"],
            source_path=sourcepath,
            csv_line=r["line"],
            raw_csv_record_sha256=r["sha256"],
            full_row_object_sha256=object_hash(x),
            date=x["Date"],
            season=int(x["Season"]),
            race=int(x["Race"]),
            event=x["Event"],
            discipline=x["Distance"],
        )

    for sex, h in histories.items():
        sourcepath = next(
            p["selected_row"]["source_path"] for p in sp["records"] if p["sex"] == sex
        )
        primary.append(dict(sex=sex, path=sourcepath, sha256=h["sha256"]))
        for p in (p for p in sp["records"] if p["sex"] == sex):
            rs = [r for r in h["prefix"] if r["row"]["ID"] == p["canonical_athlete_id"]]
            n += len(rs)
            final = max(rs, key=order)
            g = defaultdict(list)
            for r in rs:
                g[order(r)].append(r)
            for o, m in g.items():
                if len(m) > 1:
                    m = sorted(m, key=lambda r: r["line"])
                    groups.append(
                        dict(
                            sex=sex,
                            canonical_athlete_id=p["canonical_athlete_id"],
                            order=list(o),
                            rows=[meta(r, sex, sourcepath) for r in m],
                            differing_fields={
                                "Event": [
                                    dict(
                                        csv_line=r["line"], raw_value=r["row"]["Event"]
                                    )
                                    for r in m
                                ]
                            },
                            ultimate_selected_metadata=meta(final, sex, sourcepath),
                        )
                    )
            for c in p["cells"]:
                e = next(
                    e
                    for e in em[(sex, p["canonical_athlete_id"])]["cells"]
                    if e["stream"] == c["stream"]
                )
                refs.append(
                    dict(
                        sex=sex,
                        canonical_athlete_id=p["canonical_athlete_id"],
                        stream=c["stream"],
                        source_reference=e["latest_accepted_stream_participation"],
                        root_identity_record_sha256=p[
                            "identity_evidence_record_sha256"
                        ],
                        root_cell_sha256=c["source_cell_evidence_sha256"],
                    )
                )
    pol = dict(
        schema_id="nordicnumbers.alpine-scoped-checkpoint-selection-authority/v1",
        issuer="root",
        status="ADOPTED_FOR_REVIEWED_IMPLEMENTATION_ONLY",
        execution_released=False,
        state_vectors_or_rating_math_authorized=False,
        real_retry_or_cap_change_authorized=False,
        primary_inputs=primary,
        selected_primary_identities=8,
        expected_complete_scoped_prefix_rows=n,
        expected_group_count=len(groups),
        expected_stream_reference_count=len(refs),
        exact_authorized_superseded_tie_groups=groups,
        stream_reference_authority=refs,
    )
    d = root / "selection"
    d.mkdir()
    deps = {
        "complete_scope_policy": {},
        "root_stream_policy": sp,
        "tie_evidence": {"all_repeated_order_groups": groups},
        "complete_stream_diagnostic": {
            "records": [
                dict(
                    sex=r["sex"],
                    canonical_athlete_id=r["canonical_athlete_id"],
                    stream=r["stream"],
                    root17f_bound_reference=r["source_reference"],
                    root17f_bound_identity_record_sha256=r[
                        "root_identity_record_sha256"
                    ],
                    root17f_bound_cell_sha256=r["root_cell_sha256"],
                )
                for r in refs
            ]
        },
        "evidence_manifest": {},
        "personal_evidence_review": {},
    }
    for k, v in deps.items():
        pol[k] = dump(d / (k + ".json"), v)
    plan["checkpoint_selection"] = dump(d / "policy.json", pol)
    plan["source_code_sha256"] = source_code_sha256()
    dump(path, plan)
    return plan, path, out, histories, sp, pol


class SelectionTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.root = Path(self.t.name)
        self.plan, self.path, self.out, self.histories, self.sp, self.pol = fixture(
            self.root
        )
        p = patch.object(
            selector, "AUTHORITY_SHA256", self.plan["checkpoint_selection"]["sha256"]
        )
        p.start()
        self.addCleanup(p.stop)

    def run_selector(self, h=None, p=None):
        return selector.select_sources(
            h or self.histories, p or self.pol, self.sp, STREAMS
        )

    def mutable(self):
        return {
            s: {**h, "prefix": copy.deepcopy(list(h["prefix"]))}
            for s, h in self.histories.items()
        }

    def test_independent_oracle(self):
        got = self.run_selector()
        for rec in got["proof"]["records"]:
            rs = [
                r
                for r in self.histories[rec["sex"]]["prefix"]
                if r["row"]["ID"] == rec["canonical_athlete_id"]
            ]
            key = lambda r: (
                r["row"]["Date"],
                int(r["row"]["Season"]),
                int(r["row"]["Race"]),
            )
            maximum = max(map(key, rs))
            expected = [r for r in rs if key(r) == maximum]
            self.assertEqual(len(expected), 1)
            self.assertEqual(rec["selected_source"]["csv_line"], expected[0]["line"])
            for s, ds in STREAMS.items():
                cs = [
                    r
                    for r in rs
                    if r["row"]["Event"] != "Offseason"
                    and (ds is None or r["row"]["Distance"] in ds)
                ]
                e = max(cs, key=lambda r: (*key(r), r["line"])) if cs else None
                self.assertEqual(
                    rec["stream_references"][s]["csv_line"]
                    if rec["stream_references"][s]
                    else None,
                    e["line"] if e else None,
                )

    def test_unsorted(self):
        h = self.mutable()
        for v in h.values():
            v["prefix"].reverse()
        self.assertEqual(self.run_selector()["proof"], self.run_selector(h)["proof"])

    def test_final_duplicates_identical_or_conflicting(self):
        for changed in (False, True):
            h = self.mutable()
            r = max((r for r in h["L"]["prefix"] if r["row"]["ID"] == "1"), key=order)
            x = copy.deepcopy(r)
            x["line"] += 100
            if changed:
                x["row"]["Elo"] = "9999"
            h["L"]["prefix"].append(x)
            p = copy.deepcopy(self.pol)
            p["expected_complete_scoped_prefix_rows"] += 1
            with (
                self.subTest(changed=changed),
                self.assertRaisesRegex(selector.SelectionError, "final_multiplicity"),
            ):
                self.run_selector(h, p)

    def test_unlisted_earlier_duplicate_even_identical(self):
        h = self.mutable()
        r = next(r for r in h["M"]["prefix"] if r["row"]["ID"] == "2")
        x = copy.deepcopy(r)
        x["line"] += 1000
        h["M"]["prefix"].append(x)
        p = copy.deepcopy(self.pol)
        p["expected_complete_scoped_prefix_rows"] += 1
        with self.assertRaisesRegex(selector.SelectionError, "unlisted_earlier"):
            self.run_selector(h, p)

    def test_group_tamper(self):
        for field, value in [
            ("Elo", "9999"),
            ("Event", "Other"),
            ("Distance", "Downhill"),
            ("Exp", "999"),
            ("Sex", "M"),
            ("Season", "2027"),
            ("Date", "not-a-date"),
            ("ID", "999"),
        ]:
            h = self.mutable()
            r = next(r for r in h["L"]["prefix"] if r["row"]["Event"] == "Invented B")
            r["row"][field] = value
            with self.subTest(field=field), self.assertRaises(RepairError):
                self.run_selector(h)
        for field, value in [("line", 777), ("sha256", "0" * 64)]:
            h = self.mutable()
            r = next(r for r in h["L"]["prefix"] if r["row"]["Event"] == "Invented B")
            r[field] = value
            with self.subTest(field=field), self.assertRaises(RepairError):
                self.run_selector(h)

    def test_missing_and_source(self):
        h = self.mutable()
        h["M"]["prefix"] = [r for r in h["M"]["prefix"] if r["row"]["ID"] != "2"]
        with self.assertRaisesRegex(selector.SelectionError, "missing_key"):
            self.run_selector(h)
        h = self.mutable()
        h["L"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(RepairError, "primary hash"):
            self.run_selector(h)

    def test_reference_retag(self):
        p = copy.deepcopy(self.pol)
        r = next(
            r
            for r in p["stream_reference_authority"]
            if r["sex"] == "L"
            and r["canonical_athlete_id"] == "1"
            and r["stream"] == "Elo"
        )
        r["source_reference"]["csv_line"] -= 1
        with self.assertRaisesRegex(
            selector.SelectionError, "stream_reference_binding"
        ):
            self.run_selector(p=p)

    def test_authority_dependency(self):
        selector.load_authority(self.plan["checkpoint_selection"], self.root, self.sp)
        ref = copy.deepcopy(self.plan["checkpoint_selection"])
        ref["sha256"] = "0" * 64
        with self.assertRaisesRegex(RepairError, "unapproved"):
            selector.load_authority(ref, self.root, self.sp)
        with self.assertRaisesRegex(RepairError, "stream authority"):
            selector.load_authority(self.plan["checkpoint_selection"], self.root, {})

    def test_dry_preflight_before_math(self):
        with (
            patch(
                "alpine_persisted_repair.materialize_stream_checkpoint",
                side_effect=AssertionError("math"),
            ),
            patch(
                "alpine_persisted_repair.calculate_k_factors",
                side_effect=AssertionError("K"),
            ),
            patch(
                "alpine_persisted_repair.prepare_admission",
                side_effect=AssertionError("init"),
            ),
        ):
            result = write_candidate(self.path, pin(self.path)["sha256"], self.out)
            self.assertEqual(
                result["checkpoint_selection_proof"], self.run_selector()["proof"]
            )
            self.assertFalse(self.out.exists())

    def test_ordinary_checkpoint_guard_unchanged(self):
        from alpine_persisted_repair import checkpoint

        with self.assertRaisesRegex(RepairError, "conflicting checkpoint rows"):
            checkpoint(self.histories, [], None, selected_keys={("L", "1")})

    def test_invalid_metadata_rejects_before_any_initializer(self):
        plan = copy.deepcopy(self.plan)
        hp = Path(plan["histories"]["L"]["path"])
        hp.write_bytes(hp.read_bytes().replace(b"Invented B", b"Invented C"))
        plan["histories"]["L"] = pin(hp)
        from alpine_persisted_repair import prepare_inputs

        with (
            patch(
                "alpine_persisted_repair.materialize_stream_checkpoint",
                side_effect=AssertionError("math"),
            ),
            patch(
                "alpine_persisted_repair.prepare_admission",
                side_effect=AssertionError("init"),
            ),
            patch(
                "alpine_persisted_repair.archive_state",
                side_effect=AssertionError("archive"),
            ),
            patch(
                "alpine_persisted_repair.calculate_k_factors",
                side_effect=AssertionError("K"),
            ),
        ):
            with self.assertRaisesRegex(RepairError, "primary hash"):
                prepare_inputs(
                    plan,
                    self.root,
                    initialize_archive_states=True,
                    initialize_stream_states=True,
                )

    def test_dependency_changed_bytes_reject(self):
        p = Path(self.pol["tie_evidence"]["path"])
        p.write_bytes(p.read_bytes() + b" ")
        with self.assertRaisesRegex(RepairError, "input hash mismatch"):
            selector.load_authority(
                self.plan["checkpoint_selection"], self.root, self.sp
            )

    def test_required_policy_cannot_be_omitted(self):
        from alpine_persisted_repair import prepare_inputs

        plan = copy.deepcopy(self.plan)
        del plan["checkpoint_selection"]
        with patch.object(
            selector,
            "STREAM_POLICY_SHA256",
            plan["stream_checkpoint"]["policy"]["sha256"],
        ):
            with self.assertRaisesRegex(RepairError, "requires checkpoint selection"):
                prepare_inputs(plan, self.root)

    def test_selection_reference_mutation_rejects_before_math(self):
        from alpine_persisted_repair import prepare_inputs, checkpoint

        prepared = prepare_inputs(self.plan, self.root)
        chosen = prepared["checkpoint_selection"]
        chosen["proof"]["records"][0]["stream_references"]["Elo"] = None
        with patch(
            "alpine_persisted_repair.materialize_stream_checkpoint",
            side_effect=AssertionError("math"),
        ):
            with self.assertRaisesRegex(RepairError, "references differ"):
                checkpoint(
                    prepared["histories"],
                    [],
                    None,
                    selected_keys=set(chosen["selected"]),
                    stream_descriptors=prepared["stream_descriptors"],
                    source_selection=chosen,
                )

    def test_tiny_writer_saved_validator(self):
        ref = dump(
            self.root / "release.json",
            dict(
                phase="isolated_rating_candidate",
                plan_sha256=pin(self.path)["sha256"],
                source_code_sha256=self.plan["source_code_sha256"],
                execution_released=True,
            ),
        )
        result = write_candidate(
            self.path,
            pin(self.path)["sha256"],
            self.out,
            release_receipt=Path(ref["path"]),
            expected_release_sha256=ref["sha256"],
        )
        bundle = Path(result["bundle"])
        validate_bundle(bundle, result["manifest_sha256"])
        manifest = parse_json((bundle / "manifest.json").read_bytes())
        file = bundle / manifest["files"]["checkpoint_selection_proof"]["path"]
        v = parse_json(file.read_bytes())
        v["records"][0]["stream_references"]["Elo"] = None
        file.write_bytes(canonical_bytes(v) + b"\n")
        manifest["files"]["checkpoint_selection_proof"]["sha256"] = digest(
            file.read_bytes()
        )
        dump(bundle / "manifest.json", manifest)
        with self.assertRaisesRegex(RepairError, "selection proof differs"):
            validate_bundle(bundle, pin(bundle / "manifest.json")["sha256"])


if __name__ == "__main__":
    unittest.main()
