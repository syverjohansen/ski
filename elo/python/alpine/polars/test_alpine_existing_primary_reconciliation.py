"""Raw-source/authority negatives and tiny fictional writer only; no real data."""

import copy, gzip, io, json, os, subprocess, tempfile, time, unittest
from pathlib import Path
from unittest.mock import patch
from bs4 import BeautifulSoup
from alpine_repair_common import (
    RepairError,
    digest,
    canonical_bytes,
    parse_json,
    object_hash,
)
import alpine_reconciliation_evidence as evidence
import alpine_persisted_repair as producer
from test_alpine_persisted_repair import dump, pin
from test_alpine_reconciliation_fixture import (
    fixture,
    trusted_fixture,
    PROFILE,
    CODE,
    CID,
)


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.f = fixture(self.root / "source")
        self.trust = trusted_fixture(self.f)
        self.trust.__enter__()
        self.addCleanup(self.trust.__exit__, None, None, None)

    def context(self):
        return evidence.Reconciliation(self.f["inputs"])

    def execute(self):
        dump(self.f["path"], self.f["plan"])
        r = dump(
            self.root / "synthetic-release.json",
            {
                "phase": "isolated_rating_candidate",
                "plan_sha256": digest(self.f["path"].read_bytes()),
                "source_code_sha256": self.f["plan"]["source_code_sha256"],
                "execution_released": True,
            },
        )
        return producer.write_candidate(
            self.f["path"],
            digest(self.f["path"].read_bytes()),
            self.f["out"],
            release_receipt=Path(r["path"]),
            expected_release_sha256=r["sha256"],
        )

    def test_full_raw_positive_and_metadata_without_materializer(self):
        c = self.context()
        self.assertEqual(len(c.catalogs), 2)
        with (
            patch.object(
                producer,
                "materialize_stream_checkpoint",
                side_effect=AssertionError("no transform"),
            ),
            patch.object(
                producer, "calculate_k_factors", side_effect=AssertionError("no K")
            ),
        ):
            p = producer.prepare_inputs(self.f["plan"], self.f["path"].parent)
        self.assertEqual(len(p["stream_descriptors"]), 8)
        self.assertEqual(p["states"], {})
        target = next(
            x for x in p["stream_descriptors"] if x["canonical_athlete_id"] == CID
        )
        self.assertEqual(target["transform"], "identity_from_latest_Elo")
        self.assertEqual(
            CounterTags(target),
            {"observed_accepted_finite_cell": 4, "declared_legacy_blank_BASE": 4},
        )

    def test_tiny_writer_saved_validator_normal_dated_no_reservation(self):
        result = self.execute()
        bundle = Path(result["bundle"])
        m = producer.validate_bundle(
            bundle, result["manifest_sha256"], reconciliation_inputs=self.f["inputs"]
        )
        self.assertEqual(
            len([k for k in m["files"] if k.startswith("identity_reconciliation_")]), 7
        )
        self.assertFalse((self.f["out"] / "admission-reservations.json").exists())
        cp = [
            parse_json(x)
            for x in (bundle / m["files"]["checkpoint"]["path"])
            .read_bytes()
            .splitlines()
        ]
        target = next(r for r in cp if r["canonical_athlete_id"] == CID)
        self.assertIsNotNone(target["last_event"])
        self.assertNotIn("admission_provenance", target)

    def test_saved_redundant_external_control_cannot_override_bundle(self):
        result = self.execute()
        inputs = copy.deepcopy(self.f["inputs"])
        changed = self.root / "changed-external-policy.json"
        original = Path(inputs["controls"]["identity_reconciliation_policy"]["path"])
        changed.write_bytes(original.read_bytes() + b" ")
        inputs["controls"]["identity_reconciliation_policy"] = {
            "kind": "FILE",
            "path": str(changed),
        }
        with self.assertRaisesRegex(RepairError, "cap|hash"):
            producer.validate_bundle(
                Path(result["bundle"]),
                result["manifest_sha256"],
                reconciliation_inputs=inputs,
            )

    def test_missing_unknown_witness_role(self):
        for change in ("missing", "unknown"):
            f = copy.deepcopy(self.f["inputs"])
            if change == "missing":
                f["witnesses"].pop(next(iter(f["witnesses"])))
            else:
                f["witnesses"]["not-authorized"] = {"kind": "FILE", "path": "/nope"}
            with (
                self.subTest(change=change),
                self.assertRaisesRegex(RepairError, "role set"),
            ):
                evidence.Reconciliation(f)

    def test_no_semantic_control_runtime_override(self):
        f = copy.deepcopy(self.f["inputs"])
        f["controls"]["embedded_semantic_control"] = {"kind": "FILE", "path": "/nope"}
        with self.assertRaisesRegex(RepairError, "semantic override"):
            evidence.Reconciliation(f)

    def test_omitted_control_and_unknown_control(self):
        for change in ("missing", "unknown"):
            f = copy.deepcopy(self.f["inputs"])
            if change == "missing":
                f["controls"].pop("base_stream_control:evidence")
            else:
                f["controls"]["arbitrary"] = {"kind": "FILE", "path": "/nope"}
            with self.subTest(change=change), self.assertRaises(RepairError):
                evidence.Reconciliation(f)

    def test_changed_control_bytes_before_parser(self):
        p = Path(self.f["inputs"]["controls"]["identity_reconciliation_policy"]["path"])
        p.write_bytes(p.read_bytes() + b" ")
        with self.assertRaisesRegex(RepairError, "cap|hash"):
            self.context()

    def test_wrong_FILE_or_symlink_descriptor(self):
        f = copy.deepcopy(self.f["inputs"])
        role = "priority_payload:README.md"
        p = self.root / "symlink"
        p.symlink_to(self.f["source_paths"][role])
        f["witnesses"][role] = {"kind": "FILE", "path": str(p)}
        with self.assertRaisesRegex(RepairError, "unsafe"):
            evidence.Reconciliation(f)
        f["witnesses"][role] = {"kind": "HTTP", "url": "https://example.invalid"}
        with self.assertRaises(RepairError):
            evidence.Reconciliation(f)

    def test_actual_single_open_snapshot_replacement(self):
        path = self.root / "input"
        path.write_bytes(b"APPROVED")
        replacement = self.root / "replacement"
        replacement.write_bytes(b"UNAUTHORIZED")
        original = os.open
        calls = []

        def swap(p, flags, *args, **kw):
            fd = original(p, flags, *args, **kw)
            if Path(p) == path:
                calls.append(1)
                os.replace(replacement, path)
            return fd

        with patch.object(evidence.os, "open", side_effect=swap):
            got = evidence.snapshot(
                {"kind": "FILE", "path": str(path)},
                {"bytes": 8, "sha256": digest(b"APPROVED")},
                time.monotonic() + 5,
            )
        self.assertEqual(got, b"APPROVED")
        self.assertEqual(len(calls), 1)
        self.assertEqual(path.read_bytes(), b"UNAUTHORIZED")

    def test_snapshot_changed_tail_and_early_EOF(self):
        p = self.root / "input"
        for value in (b"prefixwrongtail", b"prefix"):
            p.write_bytes(value)
            with self.subTest(value=value), self.assertRaises(RepairError):
                evidence.snapshot(
                    {"kind": "FILE", "path": str(p)},
                    {
                        "bytes": len(b"prefixrighttail"),
                        "sha256": digest(b"prefixrighttail"),
                    },
                    time.monotonic() + 5,
                )

    def test_decoded_gzip_caps_concat_trailing_and_hash(self):
        good = gzip.compress(b"<html>fixture</html>", mtime=0)

        def entry(raw):
            return {
                "bytes": len(raw),
                "sha256": digest(raw),
                "compressed_limit": 1048576,
                "codec": "gzip",
                "decoded_bytes": len(b"<html>fixture</html>"),
                "decoded_sha256": digest(b"<html>fixture</html>"),
                "decoded_limit": 1024,
                "encoding": "utf-8",
            }

        self.assertEqual(
            evidence.decode_witness(good, entry(good)), b"<html>fixture</html>"
        )
        for raw in (
            good + good,
            good + b"trailing",
            gzip.compress(b"x" * 2000, mtime=0),
        ):
            with self.subTest(length=len(raw)), self.assertRaises(RepairError):
                evidence.decode_witness(raw, entry(raw))
        e = entry(good)
        e["decoded_sha256"] = "0" * 64
        with self.assertRaisesRegex(RepairError, "decoded"):
            evidence.decode_witness(good, e)

    def test_strict_json_overflow_duplicate_and_UTF8(self):
        for raw in (
            b'{"a":1,"a":2}',
            b'{"a":1e999}',
            b"NaN",
            b'{"a":"\xff"}',
            '{"a":1}'.encode("utf-16"),
        ):
            with (
                self.subTest(raw=raw),
                self.assertRaises((RepairError, ValueError, UnicodeDecodeError)),
            ):
                evidence.strict_json(raw)

    def test_git_full_blob_and_failure_controls(self):
        repo = self.root / "git"
        repo.mkdir()
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        p = repo / "blob.txt"
        p.write_bytes(b"git fixture")
        subprocess.run(["git", "-C", str(repo), "add", "blob.txt"], check=True)
        subprocess.run(
            [
                "git",
                "-C",
                str(repo),
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-qm",
                "fictional",
            ],
            check=True,
        )
        rev = subprocess.check_output(
            ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
        ).strip()
        d = {
            "kind": "Git",
            "repository": str(repo),
            "revision": rev,
            "path": "blob.txt",
        }
        self.assertEqual(
            evidence.snapshot(
                d, {"bytes": 11, "sha256": digest(b"git fixture")}, time.monotonic() + 5
            ),
            b"git fixture",
        )
        for mut in ({"revision": "main"}, {"path": "../blob.txt"}, {"path": "missing"}):
            with self.subTest(mut=mut), self.assertRaises(RepairError):
                evidence.snapshot(
                    {**d, **mut},
                    {"bytes": 11, "sha256": digest(b"git fixture")},
                    time.monotonic() + 5,
                )

    def test_csv_changed_tail_hash_not_selected_prefix_only(self):
        p = self.f["source_paths"]["existing_ladies_primary"]
        p.write_bytes(p.read_bytes() + b"tail")
        with self.assertRaises((RepairError, ValueError)):
            self.context()

    def test_csv_BOM_CRLF_quoted_newline_same_consumed_guard(self):
        # Direct CSV role test uses owned synthetic bytes and matching exact per-role pins.
        ctx = self.context()
        p = self.root / "multiline.csv"
        data = b'\xef\xbb\xbfID,Sex,Skier,Nation,Birthday,Date,Season,Race,Distance,Place,Event,City,Country\r\n4180,L,"Fictional\nName",TST,2003-01-01,2025-01-01,2025,1,Slalom,1,WSC,City,Country\r\n'
        p.write_bytes(data)
        e = {
            "codec": "identity",
            "encoding": "utf-8-sig",
            "media_type": "text/csv",
            "bytes": len(data),
            "sha256": digest(data),
            "decoded_bytes": len(data),
            "decoded_sha256": digest(data),
            "compressed_limit": len(data),
            "decoded_limit": len(data),
        }
        ctx.witness_map["fixture_csv"] = e
        ctx.inputs["witnesses"]["fixture_csv"] = {"kind": "FILE", "path": str(p)}
        found = ctx._csv(
            "fixture_csv", "fixture-path", {("2025-01-01", "City", "Slalom", "1")}
        )
        self.assertEqual(found[("2025-01-01", "City", "Slalom", "1")], {CID})
        self.assertEqual(ctx.catalogs["fixture-path"][0]["csv_line"], 2)

    def test_raw_profile_wrong_positive_place_rejects_even_report_present(self):
        ctx = self.context()
        role = "raw_official_body:" + PROFILE + "-2021-results.html.gz"
        body = ctx.raw[role]
        s = BeautifulSoup(body, "html.parser")
        s.select_one(".g-xs-24.g-sm.g-md.g-lg.justify-right").string = "0"
        changed = str(s).encode()
        ctx.raw[role] = changed
        newhash = digest(changed)
        ctx.witness_map[role]["decoded_sha256"] = newhash
        recovery = ctx.json("priority_payload:receipt-recovery.json")
        for r in recovery:
            if r["requested_season"] == 2021:
                r["sha256"] = newhash
        ctx.raw["priority_payload:receipt-recovery.json"] = canonical_bytes(recovery)
        # Trusted semantic declaration still requires the original three raw events.
        with self.assertRaisesRegex(RepairError, "bridge"):
            ctx._semantics()

    def test_bio_DOB_precision_not_placeholder_normalization(self):
        ctx = self.context()
        role = "raw_official_body:" + PROFILE + ".html.gz"
        body = ctx.raw[role].replace(b"14-05-2003", b"2003")
        ctx.raw[role] = body
        ctx.witness_map[role]["decoded_sha256"] = digest(body)
        receipt = ctx.json("original_acquisition_receipt:" + PROFILE + ".receipt.json")
        receipt["sha256"] = digest(body)
        ctx.raw["original_acquisition_receipt:" + PROFILE + ".receipt.json"] = (
            canonical_bytes(receipt)
        )
        with self.assertRaisesRegex(RepairError, "precision"):
            ctx._semantics()

    def test_native_literal_code_or_place_raw_negatives(self):
        for index, value in ((0, "31"), (2, "WRONG")):
            ctx = self.context()
            role = "raw_official_body:FIS-122898.html"
            s = BeautifulSoup(ctx.raw[role], "html.parser")
            s.select_one(".g-row.justify-sb").find_all("div", recursive=False)[
                index
            ].string = value
            ctx.raw[role] = str(s).encode()
            ctx.semantic["required_native_final"]["source_html_sha256"] = digest(
                ctx.raw[role]
            )
            with (
                self.subTest(index=index),
                self.assertRaisesRegex(RepairError, "literal"),
            ):
                ctx._semantics()

    def test_catalog_event_other_ID_ambiguity_detected(self):
        ctx = self.context()
        p = self.f["source_paths"]["existing_ladies_archive"]
        original = p.read_bytes()
        lines = original.splitlines(keepends=True)
        duplicate = lines[1].replace(b"4180", b"9999", 1)
        p.write_bytes(original + duplicate)
        e = ctx.witness_map["existing_ladies_archive"]
        e.update(
            bytes=p.stat().st_size,
            sha256=digest(p.read_bytes()),
            decoded_bytes=p.stat().st_size,
            decoded_sha256=digest(p.read_bytes()),
            compressed_limit=p.stat().st_size,
            decoded_limit=p.stat().st_size,
        )
        with self.assertRaisesRegex(RepairError, "candidate ambiguity"):
            ctx._semantics()

    def test_new_policy_without_selector_or_context_rejects_before_transform(self):
        for key in ("checkpoint_selection", "identity_reconciliation"):
            p = copy.deepcopy(self.f["plan"])
            p.pop(key)
            with (
                self.subTest(key=key),
                patch.object(
                    producer,
                    "materialize_stream_checkpoint",
                    side_effect=AssertionError("transform"),
                ),
                self.assertRaises((RepairError, KeyError)),
            ):
                producer.prepare_inputs(p, self.f["path"].parent)

    def test_no_N1_fallback_or_base_identity_overlap(self):
        p = copy.deepcopy(self.f["plan"])
        p["newcomer_admission"] = {}
        with self.assertRaisesRegex(RepairError, "N1"):
            producer.prepare_inputs(p, self.f["path"].parent)
        ctx = self.context()
        with self.assertRaisesRegex(RepairError, "overlaps"):
            ctx.binding(
                [
                    {
                        "sex": "L",
                        "fis_competitor_id": PROFILE,
                        "canonical_athlete_id": "fis-l-" + PROFILE,
                    }
                ]
            )

    def test_changed_scope_field_hash_blocks_before_materializer(self):
        with patch.object(
            producer,
            "materialize_stream_checkpoint",
            side_effect=AssertionError("transform"),
        ):
            p = copy.deepcopy(self.f["plan"])
            p["expected"]["rating_eligible"] = 7
            with self.assertRaisesRegex(RepairError, "scope count"):
                producer.prepare_inputs(p, self.f["path"].parent)

    def test_planning_role_and_typed_limit_metadata_rejects(self):
        ctx = self.context()
        ctx.R["schema_id"] = (
            "nordicnumbers.scoped-identity-reconciliation-root-decision/v1"
        )
        with self.assertRaisesRegex(RepairError, "implementation identity policy"):
            ctx._tuple()
        ctx = self.context()
        ctx.R["witness_validation_limits"]["threads"] = True
        with self.assertRaisesRegex(RepairError, "limits"):
            ctx._tuple()

    def test_legacy_stream_or_selector_fallback_rejects(self):
        for key in ("stream_checkpoint", "checkpoint_selection"):
            plan = copy.deepcopy(self.f["plan"])
            if key == "stream_checkpoint":
                plan[key] = copy.deepcopy(
                    self.f["policies"]["S"]["base_authority_spec"]
                )
            else:
                plan[key] = copy.deepcopy(
                    self.f["policies"]["T"]["base_selection_policy"]
                )
            with (
                self.subTest(key=key),
                self.assertRaisesRegex(RepairError, "authority tuple"),
            ):
                producer.prepare_inputs(plan, self.f["path"].parent)

    def test_unknown_authority_release_or_embedded_byte_change(self):
        with patch.dict(evidence.constants.BLOBS, {"adoption": b"{}"}):
            with self.assertRaisesRegex(RepairError, "embedded"):
                self.context()

    def test_rehashed_saved_origin_retag_rejects(self):
        result = self.execute()
        bundle = Path(result["bundle"])
        m = parse_json((bundle / "manifest.json").read_bytes())
        cp = bundle / m["files"]["checkpoint"]["path"]
        rows = [parse_json(x) for x in cp.read_bytes().splitlines()]
        target = next(r for r in rows if r["canonical_athlete_id"] == CID)
        target["stream_checkpoint_metadata"]["cells"]["Downhill_Elo"]["origin_tag"] = (
            "observed_accepted_finite_cell"
        )
        target["stream_checkpoint_metadata"]["cells"]["Downhill_Elo"]["raw_value"] = (
            "1300"
        )
        target["state_sha256"] = object_hash(
            {k: v for k, v in target.items() if k != "state_sha256"}
        )
        metadata_path = bundle / m["files"]["stream_checkpoint_metadata"]["path"]
        metadata = parse_json(metadata_path.read_bytes())
        for index, row in enumerate(metadata["records"]):
            if row["canonical_athlete_id"] == CID:
                metadata["records"][index] = copy.deepcopy(
                    target["stream_checkpoint_metadata"]
                )
        metadata_path.write_bytes(canonical_bytes(metadata) + b"\n")
        m["files"]["stream_checkpoint_metadata"]["sha256"] = digest(
            metadata_path.read_bytes()
        )
        raw = b"".join(canonical_bytes(r) + b"\n" for r in rows)
        cp.write_bytes(raw)
        m["files"]["checkpoint"]["sha256"] = digest(raw)
        m["checkpoint_sha256"] = digest(raw)
        (bundle / "manifest.json").write_bytes(canonical_bytes(m) + b"\n")
        with self.assertRaisesRegex(RepairError, "descriptor"):
            producer.validate_bundle(
                bundle,
                digest((bundle / "manifest.json").read_bytes()),
                reconciliation_inputs=self.f["inputs"],
            )

    def test_saved_omitted_reconciliation_member_rejects(self):
        result = self.execute()
        bundle = Path(result["bundle"])
        m = parse_json((bundle / "manifest.json").read_bytes())
        m["files"].pop("identity_reconciliation_personal_decisions")
        (bundle / "manifest.json").write_bytes(canonical_bytes(m) + b"\n")
        with self.assertRaises(RepairError):
            producer.validate_bundle(
                bundle,
                digest((bundle / "manifest.json").read_bytes()),
                reconciliation_inputs=self.f["inputs"],
            )


def CounterTags(descriptor):
    from collections import Counter

    return dict(Counter(c["origin_tag"] for c in descriptor["cells"].values()))


if __name__ == "__main__":
    unittest.main()
