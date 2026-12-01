"""Synthetic metadata and fictional fields: no real newcomer initialization."""

import gzip, tempfile, unittest
from pathlib import Path
from alpine_repair_common import RepairError, digest, parse_json
from alpine_repair_admission import (
    prepare_admission,
    strict_vector,
    reservation_entries,
)
from alpine_persisted_repair import (
    source_code_sha256,
    STREAMS,
    state_precedes,
)
from test_alpine_persisted_repair import dump, synthetic_inputs
from alpine_results_gap import MissingRace
from alpine_persisted_repair import event_metadata


def metadata_fixture(root):
    plan, pp, _ = synthetic_inputs(root)
    spec = plan["events"][0]
    c = parse_json(Path(spec["candidate"]["path"]).read_bytes())
    r = c["observations"][3]
    ev = event_metadata(MissingRace(**spec["event"]))
    row = {**r, **ev, "source_sha256": c["source_sha256"]}
    event = {
        k: row[k]
        for k in (
            "source_namespace",
            "source_event_id",
            "stage",
            "sex",
            "date",
            "season",
            "race",
            "discipline",
            "result_status",
            "elo_eligible",
        )
    }
    event["source_body_sha256"] = row["source_sha256"]
    e = root / "bio"
    e.mkdir()
    body = b'<h1>Synthetic Athlete 4</h1><span class="country__name-short">TST</span><li id="FIS Code"><span class="profile-info__value">8004</span></li><li id="Birthdate"><span class="profile-info__value">01-01-2000</span></li><li id="Gender"><span class="profile-info__value">Female</span></li>'
    packed = gzip.compress(body, mtime=0)
    (e / "bio.gz").write_bytes(packed)
    url = "https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid=904&type=biog"
    profiles = dump(
        e / "profiles.json",
        [
            {
                "sex": "L",
                "fis_competitor_id": "904",
                "url": url,
                "sha256": digest(body),
                "compressed_sha256": digest(packed),
                "body_file": "bio.gz",
            }
        ],
    )
    request = {
        "accepted_ski_revision": "synthetic",
        "source_namespace": "FIS:AL",
        "sex": "L",
        "fis_competitor_id": "904",
        "fis_code": "8004",
        "first_eligible_event_in_repaired_scope": event,
        "official_biography": {
            "url": url,
            "sha256": digest(body),
            "name": "Synthetic Athlete 4",
            "nation_code": "TST",
            "birthdate_iso": "2000-01-01",
            "birthdate_precision": "day",
        },
    }
    rr = dump(root / "request.json", request)
    review = root / "review.md"
    review.write_text("Synthetic external policy review only")
    reviewref = {"path": str(review), "sha256": digest(review.read_bytes())}
    policy = {
        "schema_id": "nordicnumbers.root-alpine-newcomer-policy-decision/v1",
        "status": "N1_P1_approved_for_reviewed_implementation_only",
        "request_sha256": rr["sha256"],
        "E_review_report_sha256": reviewref["sha256"],
        "accepted_source_revision": "synthetic",
        "source_key": {
            "namespace": "FIS:AL",
            "sex": "L",
            "competitor_id": "904",
            "fis_code": "8004",
        },
        "N1": {
            "namespace": "registered_fis_alpine_token_v1",
            "proposed_id": "fis-l-904",
            "effective_event": event,
        },
        "P1": {
            "ratings": {s: 1300.0 for s in STREAMS},
            "experience": 0,
            "prior_event": None,
            "existing_archive_ids_covered": False,
        },
    }
    pr = dump(root / "policy.json", policy)
    consumer = root / "consumer-review.md"
    consumer.write_text("Synthetic consumer string-ID review")
    cr = {"path": str(consumer), "sha256": digest(consumer.read_bytes())}
    adapter = dump(
        root / "adapter-review.json",
        {
            "phase": "string_namespace_adapter_review",
            "namespace": "registered_fis_alpine_token_v1",
            "source_code_sha256": source_code_sha256(),
            "consumer_review_sha256": cr["sha256"],
        },
    )
    catalogs = []
    for n in range(5):
        path = root / f"catalog{n}.csv"
        path.write_text("Sex,ID\nL,42\n")
        catalogs.append(
            {
                "file": {"path": str(path), "sha256": digest(path.read_bytes())},
                "sex_field": "Sex",
                "id_field": "ID",
                "sex": None,
            }
        )
    registry = dump(
        root / "registry.json",
        {"schema_version": "nordicnumbers.alpine-canonical-registry/v1", "entries": []},
    )
    return (
        {
            "policy": pr,
            "request": rr,
            "policy_review": reviewref,
            "consumer_review": cr,
            "adapter_review": adapter,
            "profiles": profiles,
            "collision_sources": catalogs,
            "current_registry": registry,
        },
        row,
        policy,
    )


class AdmissionTests(unittest.TestCase):
    def test_exact_external_authorities_return_metadata_only(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            spec, row, _ = metadata_fixture(root)
            b, s = prepare_admission(
                spec, root, [row], [], STREAMS, source_code_sha256()
            )
            self.assertEqual(b["canonical_athlete_id"], "fis-l-904")
            self.assertIsNone(s["last_event"])
            self.assertEqual(s["experience"], 0)
            self.assertEqual(s["admission_receipt_sha256"], spec["policy"]["sha256"])
            self.assertTrue(state_precedes(s, row))
            self.assertFalse(state_precedes(s, {**row, "date": "2026-11-15"}))

    def test_policy_numeric_types_and_finiteness_both_vectors(self):
        for bad in (True, "1300", None, float("nan"), float("inf")):
            values = {s: 1300.0 for s in STREAMS}
            values["Elo"] = bad
            with self.subTest(bad=bad), self.assertRaises((RepairError, ValueError)):
                strict_vector(values, STREAMS)

    def test_rehashed_policy_bool_prior_event_scope_and_namespace_reject(self):
        changes = [
            lambda p: p["P1"]["ratings"].__setitem__("Elo", True),
            lambda p: p["P1"].__setitem__("experience", True),
            lambda p: p["P1"].__setitem__("prior_event", {"date": "2026-01-01"}),
            lambda p: p["N1"].__setitem__("proposed_id", "123"),
            lambda p: p["N1"]["effective_event"].__setitem__("date", "2026-11-15"),
        ]
        for change in changes:
            with tempfile.TemporaryDirectory() as t:
                root = Path(t)
                spec, row, p = metadata_fixture(root)
                change(p)
                spec["policy"] = dump(Path(spec["policy"]["path"]), p)
                with self.assertRaises(RepairError):
                    prepare_admission(
                        spec, root, [row], [], STREAMS, source_code_sha256()
                    )

    def test_current_registry_catalog_and_inflight_collisions_reject(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            spec, row, _ = metadata_fixture(root)
            b, _ = prepare_admission(
                spec, root, [row], [], STREAMS, source_code_sha256()
            )
            ledger = {
                "schema_version": "nordicnumbers.alpine-candidate-reservations/v1",
                "entries": reservation_entries(
                    {
                        "schema_version": "nordicnumbers.alpine-candidate-reservations/v1",
                        "entries": [],
                    },
                    b,
                    "job1",
                ),
            }
            with self.assertRaisesRegex(RepairError, "reservation collision"):
                reservation_entries(ledger, b, "job2")
            spec["current_registry"] = dump(
                Path(spec["current_registry"]["path"]),
                {
                    "schema_version": "nordicnumbers.alpine-canonical-registry/v1",
                    "entries": [b],
                },
            )
            with self.assertRaisesRegex(RepairError, "registry collision"):
                prepare_admission(spec, root, [row], [], STREAMS, source_code_sha256())
            spec["current_registry"] = dump(
                Path(spec["current_registry"]["path"]),
                {
                    "schema_version": "nordicnumbers.alpine-canonical-registry/v1",
                    "entries": [],
                },
            )
            p = Path(spec["collision_sources"][0]["file"]["path"])
            p.write_text("Sex,ID\nL,fis-l-904\n")
            spec["collision_sources"][0]["file"] = {
                "path": str(p),
                "sha256": digest(p.read_bytes()),
            }
            with self.assertRaisesRegex(RepairError, "token collision"):
                prepare_admission(spec, root, [row], [], STREAMS, source_code_sha256())

    def test_missing_adapter_or_changed_biography_never_self_approve(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            spec, row, _ = metadata_fixture(root)
            spec["adapter_review"] = dump(
                Path(spec["adapter_review"]["path"]), {"approved": True}
            )
            with self.assertRaisesRegex(RepairError, "adapter review"):
                prepare_admission(spec, root, [row], [], STREAMS, source_code_sha256())


def attach_admission(plan, path, root):
    from alpine_repair_common import jsonl_bytes

    extra = root / "newcomer-fixture"
    extra.mkdir()
    spec, _, _ = metadata_fixture(extra)
    l = next(e for e in plan["events"] if e["event"]["sex"] == "L")
    c = parse_json(Path(l["candidate"]["path"]).read_bytes())
    c["observations"][3]["canonical_athlete_id"] = None
    l["candidate"] = dump(Path(l["candidate"]["path"]), c)
    observations = []
    base = []
    for e in plan["events"]:
        v = parse_json(Path(e["candidate"]["path"]).read_bytes())
        event = event_metadata(MissingRace(**e["event"]))
        for r in v["observations"]:
            observations.append({**r, **event, "source_sha256": v["source_sha256"]})
            if r["canonical_athlete_id"]:
                base.append(
                    {
                        "sex": event["sex"],
                        "source_namespace": "FIS:AL",
                        "fis_competitor_id": r["fis_competitor_id"],
                        "fis_code": r["fis_code"],
                        "canonical_athlete_id": r["canonical_athlete_id"],
                        "authority": "pinned_previously_reviewed_candidate_base",
                    }
                )
    b, _ = prepare_admission(
        spec, path.parent, observations, base, STREAMS, source_code_sha256()
    )
    sh = digest(
        jsonl_bytes(
            sorted([*base, b], key=lambda r: (r["sex"], r["fis_competitor_id"]))
        )
    )
    plan["newcomer_admission"] = spec
    plan["state_admission_authority"] = dump(
        Path(plan["state_admission_authority"]["path"]),
        {
            "phase": "state_admission_review",
            "identity_map_sha256": sh,
            "approved_records": [],
        },
    )
    dump(path, plan)


class AdmissionWriterTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.plan, self.path, self.out = synthetic_inputs(self.root)
        attach_admission(self.plan, self.path, self.root)

    def execute(self):
        from alpine_persisted_repair import write_candidate

        dump(self.path, self.plan)
        rel = dump(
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
            release_receipt=Path(rel["path"]),
            expected_release_sha256=rel["sha256"],
        )

    def test_actual_writer_scoped_string_state_and_candidate_reservation(self):
        r = self.execute()
        bundle = Path(r["bundle"])
        m = parse_json((bundle / "manifest.json").read_bytes())
        ts = [
            parse_json(line)
            for line in (bundle / m["files"]["rating_transitions"]["path"])
            .read_bytes()
            .splitlines()
        ]
        t = next(t for t in ts if t["canonical_athlete_id"] == "fis-l-904")
        self.assertEqual((t["pre_experience"], t["post_experience"]), (0, 1))
        self.assertEqual(t["pre_ratings"], {s: 1300.0 for s in STREAMS})
        self.assertIsNone(
            next(
                s
                for s in map(
                    parse_json,
                    (bundle / m["files"]["checkpoint"]["path"])
                    .read_bytes()
                    .splitlines(),
                )
                if s["canonical_athlete_id"] == "fis-l-904"
            )["last_event"]
        )
        registry = parse_json((self.out / "admission-reservations.json").read_bytes())
        self.assertEqual(registry["entries"][0]["status"], "candidate_committed")
        self.assertFalse(registry["entries"][0]["production_registration"])
        self.assertFalse((self.out / ".admission-reservation.lock").exists())
        csv = (bundle / m["files"]["ladies_classified_history"]["path"]).read_text()
        self.assertNotIn("fis-l-904", csv)

    def test_failure_rolls_back_candidate_reservation(self):
        from unittest.mock import patch

        with patch(
            "alpine_persisted_repair.calculate_candidate",
            side_effect=RepairError("synthetic failure"),
        ):
            with self.assertRaisesRegex(RepairError, "synthetic failure"):
                self.execute()
        self.assertEqual(
            parse_json((self.out / "admission-reservations.json").read_bytes())[
                "entries"
            ],
            [],
        )
        self.assertFalse((self.out / ".admission-reservation.lock").exists())
        self.assertFalse(list(self.out.glob(".staging-*")))

    def test_existing_lock_preserved_no_override(self):
        self.out.mkdir()
        lock = self.out / ".admission-reservation.lock"
        lock.write_text("other synthetic owner")
        with self.assertRaises(FileExistsError):
            self.execute()
        self.assertEqual(lock.read_text(), "other synthetic owner")
