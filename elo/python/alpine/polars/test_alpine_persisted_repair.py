"""Fictional tiny fields only; no accepted data or actual nine-event ratings."""

import copy, csv, gzip, io, tempfile, unittest
from pathlib import Path
from unittest.mock import patch
from bs4 import BeautifulSoup
from alpine_repair_common import RepairError, digest, canonical_bytes, parse_json
from alpine_repair_identity import import_reviewed_bindings, biography_facts
from alpine_results_elo_replay import STREAMS, PREVIOUS_COLUMNS
from alpine_two_run_results import parse_two_run_results
from alpine_persisted_repair import (
    PLAN_SCHEMA,
    PROVENANCE,
    source_code_sha256,
    prepare_inputs,
    calculate_candidate,
    write_candidate,
    validate_bundle,
    select_candidate_bundle,
)
from test_alpine_two_run_results import LEVI, GURGL, source, group_rows


def pin(path):
    return {"path": str(path), "sha256": digest(path.read_bytes())}


def dump(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(canonical_bytes(value) + b"\n")
    return pin(path)


def tiny_body(gap):
    s = BeautifulSoup(source(gap), "html.parser")
    keep = [
        *s.select_one("#events-info-results").select("a.table-row")[:3],
        group_rows(s, "Did not finish 1st run")[0],
    ]
    if gap is GURGL:
        keep.append(group_rows(s, "Did not start 1st run")[0])
    for row in list(s.select("a.table-row")):
        if all(row is not r for r in keep):
            row.decompose()
    for n, row in enumerate(keep, 1):
        row["href"] = (
            f"https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid={900 + n}"
        )
        cells = row.select_one(".g-row.justify-sb").find_all("div", recursive=False)
        cells[2].string = str(8000 + n)
        row.select_one(".athlete-name").string = f"Synthetic Athlete {n}"
        if n <= 3:
            cells[0].string = str(n)
    return str(s).encode()


def synthetic_inputs(root):
    inputs = root / "inputs"
    inputs.mkdir()
    out = root / "candidate-output"
    fields = [
        "Date",
        "City",
        "Country",
        "Sex",
        "Distance",
        "Event",
        "Place",
        "Skier",
        "Nation",
        "ID",
        "Season",
        "Race",
        "Birthday",
        "Age",
        "Exp",
        "Points",
        *PREVIOUS_COLUMNS.values(),
        *STREAMS,
    ]
    histories, specs = {}, []
    for sex, gap in (("L", LEVI), ("M", GURGL)):
        rows = []
        for race in range(1, 4):
            for cid in ("1", "2", "3", "4"):
                row = dict.fromkeys(fields, "")
                row.update(
                    Date=f"2026-01-0{race}",
                    City="Synthetic",
                    Country="Test",
                    Sex=sex,
                    Distance="Slalom",
                    Event="World Cup",
                    Place=cid,
                    Skier="Synthetic Athlete " + cid,
                    Nation="TST",
                    ID=cid,
                    Season="2026",
                    Race=str(race),
                    Birthday="2000-01-01",
                    Age="26",
                    Exp=str(race),
                    Points="0",
                )
                for n, s in enumerate(STREAMS):
                    row[s] = str(1400 + n * 10 + int(cid))
                    row[PREVIOUS_COLUMNS[s]] = str(1390 + n * 10 + int(cid))
                rows.append(row)
        offseason = dict(rows[-4])
        offseason.update(Date="2026-05-01", Event="Offseason", Race="0")
        rows.append(offseason)
        body = tiny_body(gap)
        html = inputs / (sex + ".html")
        html.write_bytes(body)
        view = parse_two_run_results(body, gap)
        for n, r in enumerate(view["observations"], 1):
            r["canonical_athlete_id"] = str(n) if r["elo_eligible"] else None
            r["canonical_resolution"] = "synthetic fixture"
        event = dict(gap.__dict__)
        event["race"] = 1
        c = dump(
            inputs / (sex + "-candidate.json"),
            {
                "event": event,
                "source_sha256": digest(body),
                "observations": view["observations"],
                "classified_performance": view["classified_performance"],
            },
        )
        for n in (1, 2, 3):
            suffix = dict(next(r for r in reversed(rows) if r["ID"] == str(n)))
            suffix.update(
                Date=gap.date,
                City=gap.city,
                Country=gap.country,
                Sex=sex,
                Distance=gap.distance,
                Event="World Cup",
                Place=str(n),
                ID=str(n),
                Season="2027",
                Race="1",
                Exp="4",
            )
            rows.append(suffix)
        path = inputs / (sex + "-history.csv")
        with path.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields, lineterminator="\r\n")
            w.writeheader()
            w.writerows(rows)
        histories[sex] = pin(path)
        specs.append({"event": event, "official_body": pin(html), "candidate": c})
    evidence = inputs / "identity"
    evidence.mkdir()
    proposal = dump(evidence / "proposals.json", {"proposals": []})
    profiles = dump(evidence / "profiles.json", [])
    manifest = dump(
        evidence / "SHA256SUMS.json",
        {"proposals.json": proposal["sha256"], "profiles.json": profiles["sha256"]},
    )
    decisions = dump(inputs / "decisions.json", {"individual_decisions": []})
    identity = {
        "evidence_manifests": [manifest],
        "proposals": proposal,
        "profiles": profiles,
        "prior_decisions": decisions,
        "decisions": decisions,
        "expected_supported_bindings": 0,
    }
    base = [
        {
            "sex": sex,
            "source_namespace": "FIS:AL",
            "fis_competitor_id": str(900 + n),
            "fis_code": str(8000 + n),
            "canonical_athlete_id": str(n),
            "authority": "pinned_previously_reviewed_candidate_base",
        }
        for sex in ("M", "L")
        for n in (1, 2, 3, 4)
    ]
    _, sh = import_reviewed_bindings(identity, inputs, base)
    admission = dump(
        inputs / "admissions.json",
        {"schema_version": "nordicnumbers.alpine-state-admissions/v1", "records": []},
    )
    authority = dump(
        inputs / "authority.json",
        {
            "phase": "state_admission_review",
            "identity_map_sha256": sh,
            "approved_records": [],
        },
    )
    plan = {
        "schema_version": PLAN_SCHEMA,
        "season": 2027,
        "source_code_sha256": source_code_sha256(),
        "rating_policy": "existing_formula_corrected_full_suffix",
        "generation_provenance": PROVENANCE,
        "histories": histories,
        "events": specs,
        "expected": {
            "events": 2,
            "observations": 9,
            "rating_eligible": 8,
            "classified_performance": 6,
        },
        "identity": identity,
        "state_admissions": admission,
        "state_admission_authority": authority,
        "candidate_output_root": str(out),
        "predecessor_bundle_sha256": "a" * 64,
        "input_vintage": {
            "label": "fictional synthetic fixture",
            "availability_verified": False,
        },
    }
    path = inputs / "plan.json"
    dump(path, plan)
    return plan, path, out


class SyntheticRepairCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.plan, self.path, self.out = synthetic_inputs(self.root)

    def prepared(self):
        return prepare_inputs(self.plan, self.path.parent)

    def execute(self):
        dump(self.path, self.plan)
        release = dump(
            self.root / "release.json",
            {
                "phase": "isolated_rating_candidate",
                "plan_sha256": digest(self.path.read_bytes()),
                "source_code_sha256": self.plan["source_code_sha256"],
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


class PersistedRepairTests(SyntheticRepairCase):
    def test_default_does_not_calculate_or_write(self):
        with patch("alpine_persisted_repair.update_ordered_ratings") as call:
            r = write_candidate(self.path, digest(self.path.read_bytes()), self.out)
        call.assert_not_called()
        self.assertFalse(r["rating_generation_performed"])
        self.assertFalse(self.out.exists())

    def test_checkpoint_rollover_and_older_state(self):
        p = self.prepared()
        for sex in ("M", "L"):
            self.assertAlmostEqual(
                p["states"][(sex, "1")]["ratings"]["Elo"], 1391 * 0.85 + 1300 * 0.15
            )
            self.assertEqual(p["states"][(sex, "2")]["ratings"]["Elo"], 1402)
            self.assertEqual(p["states"][(sex, "1")]["last_event"]["season"], 2026)
        original = copy.deepcopy(p)
        a = calculate_candidate(self.plan, p)
        self.assertEqual(a, calculate_candidate(self.plan, p))
        self.assertEqual(p, original)

    def test_K_three_terminal_persistence_all_streams_classified_zero(self):
        p = self.prepared()
        r = calculate_candidate(self.plan, p)
        for sex in ("M", "L"):
            k = r["K_receipt"]["by_sex"][sex]["factors"]
            self.assertEqual(
                [k[s] for s in ("Elo", "Tech_Elo", "Slalom_Elo")], [3.0, 3.0, 3.0]
            )
        self.assertEqual(len(r["rating_transitions"]), 8)
        self.assertEqual(len(r["classified_performance"]), 6)
        for t in r["rating_transitions"]:
            self.assertEqual(t["post_experience"], 4)
            self.assertEqual(set(t["pre_ratings"]), set(STREAMS))
            self.assertTrue(
                all(
                    t["pre_ratings"][s] == t["post_ratings"][s]
                    for s in STREAMS
                    if s not in t["active_streams"]
                )
            )
            if t["canonical_athlete_id"] == "4":
                st = next(
                    s
                    for s in r["latest_rating_state"]
                    if (s["sex"], s["canonical_athlete_id"]) == (t["sex"], "4")
                )
                self.assertEqual(st["state_sha256"], t["post_state_sha256"])
                self.assertLess(st["ratings"]["Elo"], t["pre_ratings"]["Elo"])
        self.assertFalse(
            any(t["result_status"] == "DNS1" for t in r["rating_transitions"])
        )
        for sex, data in r["compatibility"].items():
            self.assertTrue(bytes(data).startswith(p["histories"][sex]["prefix_bytes"]))
            suffix = [
                x
                for x in csv.DictReader(io.StringIO(bytes(data).decode()))
                if x["Season"] == "2027"
            ]
            self.assertEqual(len(suffix), 3)
            self.assertEqual(
                (suffix[0]["Place"], suffix[0]["Points"], suffix[0]["Exp"]),
                ("1", "0", "4"),
            )

    def test_bundle_atomic_no_overwrite_and_tamper(self):
        r = self.execute()
        bundle = Path(r["bundle"])
        m = validate_bundle(bundle, r["manifest_sha256"])
        self.assertFalse(m["publication_ready"])
        self.assertFalse(list(self.out.glob(".staging-*")))
        with self.assertRaisesRegex(RepairError, "overwrite"):
            self.execute()
        p = bundle / m["files"]["rating_transitions"]["path"]
        p.write_bytes(p.read_bytes() + b" ")
        with self.assertRaisesRegex(RepairError, "file changed"):
            validate_bundle(bundle, r["manifest_sha256"])

    def test_failure_ledger_no_subset(self):
        with patch(
            "alpine_persisted_repair.calculate_candidate",
            side_effect=RepairError("synthetic arithmetic failure"),
        ):
            with self.assertRaisesRegex(RepairError, "arithmetic failure"):
                self.execute()
        ledgers = list((self.out / "attempts").glob("*.json"))
        self.assertEqual(len(ledgers), 1)
        self.assertEqual(parse_json(ledgers[0].read_bytes())["status"], "failed")
        self.assertEqual([p for p in self.out.iterdir() if p.name != "attempts"], [])

    def test_plan_code_release_and_output_guards(self):
        with self.assertRaisesRegex(RepairError, "plan hash"):
            write_candidate(self.path, "0" * 64, self.out)
        self.plan["source_code_sha256"] = "0" * 64
        dump(self.path, self.plan)
        with self.assertRaisesRegex(RepairError, "source code"):
            write_candidate(self.path, digest(self.path.read_bytes()), self.out)

    def test_unresolved_eligible_before_rating_calls(self):
        spec = self.plan["events"][0]
        p = parse_json(Path(spec["candidate"]["path"]).read_bytes())
        p["observations"][3]["canonical_athlete_id"] = None
        spec["candidate"] = dump(Path(spec["candidate"]["path"]), p)
        with patch("alpine_persisted_repair.update_ordered_ratings") as call:
            with self.assertRaisesRegex(RepairError, "unresolved eligible"):
                self.prepared()
            call.assert_not_called()

    def test_event_sequence_and_accepted_labels(self):
        saved = copy.deepcopy(self.plan)
        self.plan["events"].append(copy.deepcopy(self.plan["events"][0]))
        with self.assertRaisesRegex(RepairError, "duplicate event"):
            self.prepared()
        self.plan = saved
        p = Path(self.plan["histories"]["M"]["path"])
        p.write_text(
            p.read_text().replace(
                "Gurgl,Austria,M,Slalom,World Cup,1,",
                "Gurgl,Austria,M,Slalom,World Cup,2,",
            )
        )
        self.plan["histories"]["M"] = pin(p)
        with self.assertRaisesRegex(RepairError, "place changed"):
            self.prepared()

    def test_archive_identity_not_prior_state(self):
        spec = self.plan["events"][0]
        p = parse_json(Path(spec["candidate"]["path"]).read_bytes())
        p["observations"][3]["canonical_athlete_id"] = "99"
        spec["candidate"] = dump(Path(spec["candidate"]["path"]), p)
        base = []
        for s in self.plan["events"]:
            for r in parse_json(Path(s["candidate"]["path"]).read_bytes())[
                "observations"
            ]:
                if r["canonical_athlete_id"]:
                    base.append(
                        {
                            "sex": s["event"]["sex"],
                            "source_namespace": "FIS:AL",
                            "fis_competitor_id": r["fis_competitor_id"],
                            "fis_code": r["fis_code"],
                            "canonical_athlete_id": r["canonical_athlete_id"],
                            "authority": "pinned_previously_reviewed_candidate_base",
                        }
                    )
        _, sh = import_reviewed_bindings(self.plan["identity"], self.path.parent, base)
        self.plan["state_admission_authority"] = dump(
            Path(self.plan["state_admission_authority"]["path"]),
            {
                "phase": "state_admission_review",
                "identity_map_sha256": sh,
                "approved_records": [],
            },
        )
        with self.assertRaisesRegex(RepairError, "lacks reviewed prior state"):
            self.prepared()

    def test_selection_review_and_predecessor_nonproduction(self):
        r = self.execute()
        bundle = Path(r["bundle"])
        index = self.out / "candidate-index.json"
        review = dump(
            self.root / "review.json",
            {
                "phase": "candidate_selection",
                "manifest_sha256": r["manifest_sha256"],
                "consumer_migration_sha256": "c" * 64,
                "arithmetic_review_sha256": "d" * 64,
            },
        )
        args = dict(
            review_receipt=Path(review["path"]),
            expected_review_sha256=review["sha256"],
            expected_previous_index_sha256=None,
        )
        select_candidate_bundle(bundle, r["manifest_sha256"], index, **args)
        self.assertFalse(parse_json(index.read_bytes())["production_selection"])
        with self.assertRaisesRegex(RepairError, "predecessor changed"):
            select_candidate_bundle(bundle, r["manifest_sha256"], index, **args)


class BiographyAuthorityTests(unittest.TestCase):
    def fixture(self, root):
        e = root / "evidence"
        e.mkdir()
        p = {
            "source_identity_key": "FIS:AL:L:competitor:123",
            "sex": "L",
            "fis_competitor_id": "123",
            "fis_code": "4567",
            "official_name": "Synthetic Person",
            "official_nation_code": "TST",
            "official_birthdate_iso": "2000-02-29",
            "official_birth_year": "2000",
            "official_birthdate_precision": "day",
            "proposed_canonical_id": "42",
            "held_candidate_canonical_id": None,
        }
        body = b'<h1>Synthetic Person<button>Other</button></h1><span class="country__name-short">TST</span><li id="FIS Code"><span class="profile-info__value">4567</span></li><li id="Birthdate"><span class="profile-info__value">29-02-2000</span></li><li id="Gender"><span class="profile-info__value">Female</span></li>'
        packed = gzip.compress(body, mtime=0)
        (e / "bio.gz").write_bytes(packed)
        profile = {
            "sex": "L",
            "fis_competitor_id": "123",
            "body_file": "bio.gz",
            "sha256": digest(body),
            "compressed_sha256": digest(packed),
            "url": "https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid=123&type=biog",
        }
        p.update(
            official_profile_url=profile["url"],
            official_profile_sha256=profile["sha256"],
        )
        prop = dump(e / "proposal.json", {"proposals": [p]})
        profiles = dump(e / "profiles.json", [profile])
        m = dump(
            e / "manifest.json",
            {
                "proposal.json": prop["sha256"],
                "profiles.json": profiles["sha256"],
                "bio.gz": digest(packed),
            },
        )
        d = {
            "source_identity_key": p["source_identity_key"],
            "disposition": "support_for_later_explicit_integration",
            "canonical_id_for_review": "42",
            "official_name": p["official_name"],
            "metadata_conditions": ["preserve conflicting DOB"],
        }
        dec = dump(root / "decisions.json", {"individual_decisions": [d]})
        return (
            {
                "evidence_manifests": [m],
                "proposals": prop,
                "profiles": profiles,
                "prior_decisions": dec,
                "decisions": dec,
                "expected_supported_bindings": 1,
            },
            p,
            profile,
            body,
        )

    def test_binding_does_not_initialize_state_or_repair_metadata(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            spec, _, _, _ = self.fixture(root)
            rows, _ = import_reviewed_bindings(spec, root, [])
            self.assertEqual(rows[0]["canonical_athlete_id"], "42")
            self.assertFalse(rows[0]["prior_rating_state_inferred"])
            self.assertNotIn("ratings", rows[0])
            self.assertEqual(
                rows[0]["metadata_conditions"], ["preserve conflicting DOB"]
            )

    def test_rehashed_bio_changes_cannot_override_external_authority(self):
        for field, value in {
            "official_name": "Other",
            "fis_code": "9999",
            "official_nation_code": "NOR",
            "sex": "M",
            "official_birthdate_iso": "1990-01-01",
            "official_birth_year": "1990",
            "official_birthdate_precision": "year",
        }.items():
            with self.subTest(field=field), tempfile.TemporaryDirectory() as t:
                root = Path(t)
                spec, p, _, _ = self.fixture(root)
                p[field] = value
                spec["proposals"] = dump(
                    Path(spec["proposals"]["path"]), {"proposals": [p]}
                )
                mp = Path(spec["evidence_manifests"][0]["path"])
                m = parse_json(mp.read_bytes())
                m["proposal.json"] = spec["proposals"]["sha256"]
                spec["evidence_manifests"][0] = dump(mp, m)
                with self.assertRaises(RepairError):
                    import_reviewed_bindings(spec, root, [])

    def test_foreign_authority_and_nonleap_date(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            _, _, p, b = self.fixture(root)
            with self.assertRaises(RepairError):
                biography_facts(
                    b, dict(p, url=p["url"].replace("www.fis-ski.com", "example.org"))
                )
            bad = b.replace(b"29-02-2000", b"29-02-2001")
            with self.assertRaises(ValueError):
                biography_facts(bad, dict(p, sha256=digest(bad)))


class BundleSemanticTests(SyntheticRepairCase):
    """Inherited synthetic fixtures plus rehashed semantic corruption probes."""

    def altered(self, logical, change):
        result = self.execute()
        root = Path(result["bundle"])
        mp = root / "manifest.json"
        m = parse_json(mp.read_bytes())
        p = root / m["files"][logical]["path"]
        rows = [parse_json(line) for line in p.read_bytes().splitlines()]
        change(rows)
        p.write_bytes(b"".join(canonical_bytes(r) + b"\n" for r in rows))
        m["files"][logical].update(sha256=digest(p.read_bytes()), rows=len(rows))
        dump(mp, m)
        return root, digest(mp.read_bytes())

    def test_missing_transition_cannot_be_hidden_by_rehash(self):
        root, sha = self.altered("rating_transitions", lambda rows: rows.pop())
        with self.assertRaisesRegex(RepairError, "missing eligible"):
            validate_bundle(root, sha)

    def test_predecessor_chain_cannot_be_hidden_by_rehash(self):
        from alpine_repair_common import stamped

        def change(rows):
            row = {k: v for k, v in rows[0].items() if k != "transition_sha256"}
            row["predecessor_state_sha256"] = "0" * 64
            rows[0] = stamped(row, "transition_sha256")

        root, sha = self.altered("rating_transitions", change)
        with self.assertRaisesRegex(RepairError, "predecessor chain"):
            validate_bundle(root, sha)

    def test_terminal_official_place_cannot_be_synthetic(self):
        from alpine_repair_common import stamped

        def change(rows):
            i = next(i for i, r in enumerate(rows) if r["result_status"] == "DNF1")
            row = {k: v for k, v in rows[i].items() if k != "observation_sha256"}
            row["official_place"] = 4
            rows[i] = stamped(row, "observation_sha256")

        root, sha = self.altered("observations", change)
        with self.assertRaisesRegex(RepairError, "synthetic official place"):
            validate_bundle(root, sha)

    def test_rehashed_classified_top_date_cannot_disagree_with_registry(self):
        root, sha = self.altered(
            "classified_performance",
            lambda rows: rows[0].__setitem__("date", "2026-11-13"),
        )
        with self.assertRaisesRegex(RepairError, "event binding"):
            validate_bundle(root, sha)

    def test_rehashed_legacy_date_cannot_disagree_with_classified_event(self):
        root, sha = self.altered(
            "classified_performance",
            lambda rows: rows[0]["legacy_row"].__setitem__("Date", "2026-11-13"),
        )
        with self.assertRaisesRegex(RepairError, "legacy classified event metadata"):
            validate_bundle(root, sha)

    def test_candidate_order_conflict_fails_before_calculation(self):
        spec = self.plan["events"][0]
        p = parse_json(Path(spec["candidate"]["path"]).read_bytes())
        p["observations"][3]["elo_order"] = 1
        spec["candidate"] = dump(Path(spec["candidate"]["path"]), p)
        with patch("alpine_persisted_repair.update_ordered_ratings") as call:
            with self.assertRaisesRegex(RepairError, "observations differ"):
                self.prepared()
            call.assert_not_called()

    def test_foreign_output_root_and_unreleased_execution(self):
        from alpine_persisted_repair import safe_output

        self.plan["candidate_output_root"] = str(self.path.parent / "bad")
        with self.assertRaisesRegex(RepairError, "inside source/input"):
            safe_output(self.path.parent / "bad", self.plan, self.path.parent)
        bad = dump(
            self.root / "bad-release.json",
            {"phase": "isolated_rating_candidate", "execution_released": False},
        )
        dump(self.path, self.plan)
        with self.assertRaisesRegex(RepairError, "release does not match"):
            write_candidate(
                self.path,
                digest(self.path.read_bytes()),
                self.out,
                release_receipt=Path(bad["path"]),
                expected_release_sha256=bad["sha256"],
            )

    def test_duplicate_header_and_nonfinite_checkpoint_reject(self):
        ref = self.plan["histories"]["M"]
        p = Path(ref["path"])
        original = p.read_bytes()
        p.write_bytes(original.replace(b",Pelo,", b",Elo,", 1))
        self.plan["histories"]["M"] = pin(p)
        with self.assertRaisesRegex(RepairError, "duplicate.*header"):
            self.prepared()
        p.write_bytes(original.replace(b",1402,", b",nan,"))
        self.plan["histories"]["M"] = pin(p)
        with self.assertRaisesRegex(RepairError, "nonfinite"):
            self.prepared()
