"""Tiny fictional archive metadata, synthetic initialization only."""

import csv, gzip, tempfile, unittest
from pathlib import Path
from unittest.mock import patch
from alpine_archive_init import (
    validate_archive_authority,
    archive_state,
    root_record_hash,
    KIND,
    PROVENANCE,
)
from alpine_repair_common import RepairError, object_hash, parse_json, digest
from alpine_persisted_repair import (
    STREAMS,
    EVENT_FIELDS,
    state_precedes,
    source_code_sha256,
    prepare_inputs,
    write_candidate,
    validate_bundle,
)
from test_alpine_persisted_repair import dump, pin, synthetic_inputs


def archive_fixture(root, only_r1=False):
    root.mkdir(parents=True, exist_ok=True)
    raw = root / "raw.csv"
    rows = []
    all_records = []
    decisions = []
    proposals = []
    evidence = []
    observations = []
    bindings = []
    profiles = []
    event = {
        "event_id": "FIS:AL:race:131579:final:L",
        "source_namespace": "FIS:AL",
        "source_event_id": "131579",
        "stage": "final",
        "sex": "L",
        "date": "2026-11-14",
        "season": 2027,
        "race": 1,
        "discipline": "Slalom",
    }
    # IDs/dates below are fictional test metadata, not actual admission.
    for case, cid, code, bd, dates in [
        ("R1", "4", "8004", "2000-01-01", ["2000-01-01"]),
        ("R2", "5945", "85945", "2006-11-15", ["2002-01-21"] * 4 + ["2006-11-15"] * 3),
        ("R3", "6226", "86226", "2007-06-26", ["2003-01-31"] * 4 + ["2004-02-24"] * 2),
    ]:
        if only_r1 and case != "R1":
            continue
        fis = "904" if case == "R1" else "9" + cid
        name = "Synthetic É " + cid
        sourcekey = f"FIS:AL:L:competitor:{fis}"
        own = []
        for n, born in enumerate(dates, 1):
            row = {
                "ID": cid,
                "Sex": "L",
                "Date": f"2026-01-{n:02d}",
                "Skier": name,
                "Nation": "Test",
                "Birthday": born + "T00:00:00.000000",
                "Exp": "99",
            }
            rows.append(row)
            own.append(
                {"line": len(rows) + 1, "full_row_sha256": object_hash(row), "row": row}
            )
        selected = own[-1]
        effective = {k: v for k, v in event.items() if k != "event_id"}
        effective["source_body_sha256"] = "a" * 64
        proposal = {
            "sex": "L",
            "canonical_athlete_id": cid,
            "source_identity_key": sourcekey,
            "first_own_eligible_event": effective,
            "existing_checkpoint": None,
            "proposed_kind": KIND,
            "prior_event": None,
            "reviewed_state_admission_policy_sha256": None,
            "reference_seed_path": "elo/python/alpine/polars/excel365/all_ladies_scrape.csv",
            "reference_seed_line": selected["line"],
            "reference_seed_full_row_sha256": selected["full_row_sha256"],
            "reference_seed_date": selected["row"]["Date"],
            "accepted_canonical_name": name,
            "accepted_canonical_nation": "Test",
            "all_reference_birthday_values": sorted(set(dates)),
            "mechanical_current_domain": "pass" if case == "R1" else "fail",
        }
        decision = {
            "sex": "L",
            "canonical_id": cid,
            "first_eligible_event": effective,
            "earlier_reference_rows": len(dates),
            "reference_DOB_groups": {x: dates.count(x) for x in dates},
            "selected_reference_line": selected["line"],
            "metadata_flags": ["synthetic metadata condition"],
            "recommendation": {
                "R1": "R1_reference_domain_policy_with_conditions",
                "R2": "R2_three_official_DOB_subset_exception",
                "R3": "R3_official_DOB_state_only_exception",
            }[case],
        }
        url = f"https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid={fis}&type=biog"
        day = "-".join(reversed(bd.split("-")))
        body = f'<h1>{name}</h1><span class="country__name-short">TST</span><li id="FIS Code"><span class="profile-info__value">{code}</span></li><li id="Birthdate"><span class="profile-info__value">{day}</span></li><li id="Gender"><span class="profile-info__value">Female</span></li>'.encode()
        packed = gzip.compress(body, mtime=0)
        (root / (cid + ".gz")).write_bytes(packed)
        profiles.append(
            {
                "sex": "L",
                "fis_competitor_id": fis,
                "url": url,
                "sha256": digest(body),
                "compressed_sha256": digest(packed),
                "body_file": cid + ".gz",
            }
        )
        evidence.append(
            {
                "sex": "L",
                "canonical_athlete_id": cid,
                "source_identity_key": sourcekey,
                "fis_code": code,
                "first_own_eligible_event": effective,
                "official_biography": {
                    "url": url,
                    "sha256": digest(body),
                    "name": name,
                    "nation_code": "TST",
                    "birthdate_iso": bd,
                    "birth_year": bd[:4],
                    "precision": "day",
                },
                "metadata_flags": decision["metadata_flags"],
            }
        )
        p = {
            "sex": "L",
            "canonical_athlete_id": cid,
            "source_identity_key": sourcekey,
            "policy_case": case,
            "kind": KIND,
            "provenance": PROVENANCE,
            "last_event": None,
            "prior_event": None,
            "actual_state_created": False,
            "ratings": {s: 1300.0 for s in STREAMS},
            "experience": 0,
            "effective_event": effective,
            "proposal_record_sha256": root_record_hash(proposal),
            "E_decision_record_sha256": root_record_hash(decision),
            "reference_metadata": {
                "path": proposal["reference_seed_path"],
                "line": selected["line"],
                "full_row_sha256": selected["full_row_sha256"],
                "date": selected["row"]["Date"],
                "not_prior_rating_event": True,
            },
            "metadata_conditions_to_preserve": decision["metadata_flags"],
        }
        all_records.append(p)
        proposals.append(proposal)
        decisions.append(decision)
        observations.append(
            {
                **event,
                "fis_competitor_id": fis,
                "fis_code": code,
                "elo_eligible": True,
                "source_sha256": "a" * 64,
            }
        )
        bindings.append(
            {
                "sex": "L",
                "canonical_athlete_id": cid,
                "fis_competitor_id": fis,
                "fis_code": code,
            }
        )
    with raw.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    ref = {
        **pin(raw),
        "source_path": "elo/python/alpine/polars/excel365/all_ladies_scrape.csv",
    }
    er = dump(
        root / "evidence.json", {"accepted_ski_revision": "test", "records": evidence}
    )
    pr = dump(
        root / "proposals.json",
        {
            "accepted_ski_revision": "test",
            "evidence_sha256": er["sha256"],
            "records": proposals,
        },
    )
    dr = dump(root / "decisions.json", {"records": decisions})
    sp = dump(
        root / "source-evidence.json",
        {
            "revision": "test",
            "files": [{"path": ref["source_path"], "sha256": ref["sha256"]}],
        },
    )
    mr = dump(
        root / "manifest.json",
        {Path(x["path"]).name: x["sha256"] for x in [er, pr, sp]},
    )
    profilesref = dump(root / "profiles.json", profiles)
    report = root / "review.md"
    report.write_text("Synthetic external review")
    rr = pin(report)
    policy = {
        "schema_id": "nordicnumbers.root-alpine-archive-prior-policy-decisions/v1",
        "issuer": "root",
        "no_real_initialization_replay_or_publication_authorized": True,
        "status": "R1_R2_R3_R4_approved_for_reviewed_implementation_only",
        "issued_at": "2026-12-01T00:00:00Z",
        "accepted_evidence_revision": "test",
        "proposal_sha256": pr["sha256"],
        "E_decisions_sha256": dr["sha256"],
        "E_report_sha256": rr["sha256"],
        "records": all_records,
    }
    pol = dump(root / "policy.json", policy)
    spec = {
        "policy": pol,
        "proposals": pr,
        "decisions": dr,
        "evidence": er,
        "source_evidence": sp,
        "evidence_manifest": mr,
        "policy_review": rr,
        "profiles": profilesref,
        "references": {"L": ref},
        "authority_as_of": policy["issued_at"],
        "expected_records": len(all_records),
        "expected_cases": {"R1": 1} if only_r1 else {"R1": 1, "R2": 1, "R3": 1},
    }
    return spec, observations, bindings, policy


class ArchiveMetadataTests(unittest.TestCase):
    def fixture(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        root = Path(t.name)
        return root, *archive_fixture(root)

    def test_all_cases_raw_subset_no_states_or_reference_experience(self):
        root, spec, obs, b, p = self.fixture()
        with patch("alpine_archive_init.archive_state") as state:
            ds = validate_archive_authority(spec, root, obs, b, set(), STREAMS)
        state.assert_not_called()
        self.assertEqual([d["eligible_metadata_subset_count"] for d in ds], [1, 3, 0])
        self.assertFalse(any("ratings" in d or "last_event" in d for d in ds))
        for d in ds:
            record = next(
                r
                for r in p["records"]
                if r["canonical_athlete_id"] == d["canonical_athlete_id"]
            )
            st = archive_state(d, record, STREAMS)
            self.assertIsNone(st["last_event"])
            self.assertEqual(st["experience"], 0)
            self.assertEqual(st["admission_kind"], KIND)
            self.assertTrue(state_precedes(st, obs[0]))
            self.assertFalse(state_precedes(st, {**obs[0], "date": "2026-11-13"}))

    def test_ascii_root_hash_is_not_raw_utf8_row_hash(self):
        value = {"name": "É"}
        self.assertNotEqual(root_record_hash(value), object_hash(value))

    def test_policy_roles_asof_scope_prior_and_types_reject(self):
        changes = [
            lambda s, o, b, p: p.__setitem__("issuer", "self"),
            lambda s, o, b, p: p.__setitem__(
                "no_real_initialization_replay_or_publication_authorized", False
            ),
            lambda s, o, b, p: s.__setitem__("authority_as_of", "future"),
            lambda s, o, b, p: p.__setitem__("status", "approved"),
            lambda s, o, b, p: p["records"][0].__setitem__(
                "kind", "reviewed_newcomer_state"
            ),
            lambda s, o, b, p: p["records"][0].__setitem__(
                "prior_event", {"date": "2026-01-01"}
            ),
            lambda s, o, b, p: p["records"][0]["ratings"].__setitem__("Elo", True),
            lambda s, o, b, p: p["records"][0].__setitem__("experience", 99),
            lambda s, o, b, p: p["records"][0]["effective_event"].__setitem__(
                "date", "2026-11-15"
            ),
            lambda s, o, b, p: b.pop(),
            lambda s, o, b, p: o[0].__setitem__("fis_competitor_id", "999"),
        ]
        for change in changes:
            root, spec, obs, b, p = self.fixture()
            change(spec, obs, b, p)
            spec["policy"] = dump(Path(spec["policy"]["path"]), p)
            with self.assertRaises((RepairError, KeyError, ValueError)):
                validate_archive_authority(spec, root, obs, b, set(), STREAMS)

    def test_existing_primary_and_rehashed_raw_subset_reject(self):
        root, spec, obs, b, p = self.fixture()
        with self.assertRaisesRegex(RepairError, "primary identity"):
            validate_archive_authority(spec, root, obs, b, {("L", "4")}, STREAMS)
        path = Path(spec["references"]["L"]["path"])
        path.write_text(path.read_text().replace("2006-11-15T", "2002-01-21T", 1))
        spec["references"]["L"].update(sha256=digest(path.read_bytes()))
        with self.assertRaisesRegex(RepairError, "catalog authority"):
            validate_archive_authority(spec, root, obs, b, set(), STREAMS)


def attached_archive_fixture(root):
    plan, path, out = synthetic_inputs(root)
    spec, obs, bindings, policy = archive_fixture(root / "archive", only_r1=True)
    # Match the official-layout fictional input body, then re-pin the externally
    # scoped policy/proposal/decision/evidence fixtures. No real identity is used.
    from alpine_persisted_repair import event_metadata
    from alpine_results_gap import MissingRace

    l = next(e for e in plan["events"] if e["event"]["sex"] == "L")
    candidate = parse_json(Path(l["candidate"]["path"]).read_bytes())
    event = event_metadata(MissingRace(**l["event"]))
    effective = {k: event[k] for k in EVENT_FIELDS if k != "event_id"}
    effective["source_body_sha256"] = candidate["source_sha256"]
    for name, key in [
        ("proposals", "first_own_eligible_event"),
        ("decisions", "first_eligible_event"),
        ("evidence", "first_own_eligible_event"),
    ]:
        p = Path(spec[name]["path"])
        value = parse_json(p.read_bytes())
        value["records"][0][key] = effective
        spec[name] = dump(p, value)
    p = Path(spec["proposals"]["path"])
    v = parse_json(p.read_bytes())
    v["evidence_sha256"] = spec["evidence"]["sha256"]
    spec["proposals"] = dump(p, v)
    pp = policy["records"][0]
    pp["effective_event"] = effective
    pp["proposal_record_sha256"] = root_record_hash(
        parse_json(Path(spec["proposals"]["path"]).read_bytes())["records"][0]
    )
    pp["E_decision_record_sha256"] = root_record_hash(
        parse_json(Path(spec["decisions"]["path"]).read_bytes())["records"][0]
    )
    policy["proposal_sha256"] = spec["proposals"]["sha256"]
    policy["E_decisions_sha256"] = spec["decisions"]["sha256"]
    spec["policy"] = dump(Path(spec["policy"]["path"]), policy)
    mp = Path(spec["evidence_manifest"]["path"])
    m = parse_json(mp.read_bytes())
    for key in ["proposals", "evidence"]:
        m[Path(spec[key]["path"]).name] = spec[key]["sha256"]
    spec["evidence_manifest"] = dump(mp, m)
    # This terminal ID is absent from all primary rows, exactly as required for
    # archive-only admission. Its classified opponents retain their histories.
    hp = Path(plan["histories"]["L"]["path"])
    with hp.open(newline="") as f:
        reader = csv.DictReader(f)
        fields = reader.fieldnames
        rows = [r for r in reader if r["ID"] != "4"]
    with hp.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, lineterminator="\r\n")
        w.writeheader()
        w.writerows(rows)
    plan["histories"]["L"] = pin(hp)
    plan["archive_initialization"] = spec
    plan["source_code_sha256"] = source_code_sha256()
    dump(path, plan)
    return plan, path, out


class ArchiveWriterTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.plan, self.path, self.out = attached_archive_fixture(self.root)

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

    def test_dry_preparation_returns_authority_without_archive_state(self):
        with (
            patch("alpine_persisted_repair.archive_state") as state,
            patch("alpine_persisted_repair.update_ordered_ratings") as math,
        ):
            p = prepare_inputs(self.plan, self.path.parent)
            r = write_candidate(self.path, digest(self.path.read_bytes()), self.out)
        state.assert_not_called()
        math.assert_not_called()
        self.assertNotIn(("L", "4"), p["states"])
        self.assertEqual(len(p["archive_descriptors"]), 1)
        self.assertFalse(self.out.exists())
        self.assertFalse(r["rating_generation_performed"])

    def test_released_fictional_writer_and_null_event_chain(self):
        r = self.execute()
        bundle = Path(r["bundle"])
        m = validate_bundle(bundle, r["manifest_sha256"])
        states = [
            parse_json(line)
            for line in (bundle / m["files"]["checkpoint"]["path"])
            .read_bytes()
            .splitlines()
        ]
        s = next(
            s for s in states if (s["sex"], s["canonical_athlete_id"]) == ("L", "4")
        )
        self.assertIsNone(s["last_event"])
        self.assertEqual(s["experience"], 0)
        self.assertEqual(s["admission_provenance"], PROVENANCE)
        self.assertEqual(
            m["files"]["archive_init_policy"]["sha256"],
            self.plan["archive_initialization"]["policy"]["sha256"],
        )
        ts = [
            parse_json(line)
            for line in (bundle / m["files"]["rating_transitions"]["path"])
            .read_bytes()
            .splitlines()
        ]
        t = next(t for t in ts if (t["sex"], t["canonical_athlete_id"]) == ("L", "4"))
        self.assertEqual(t["post_experience"], 1)
        self.assertEqual(
            t["post_state"]["archive_reference_authority"],
            s["archive_reference_authority"],
        )
        self.assertEqual(t["predecessor_state_sha256"], s["state_sha256"])

    def test_wrong_metadata_subset_blocks_actual_writer_before_math(self):
        self.plan["archive_initialization"]["authority_as_of"] = "future"
        with patch("alpine_persisted_repair.update_ordered_ratings") as math:
            with self.assertRaisesRegex(RepairError, "as-of"):
                self.execute()
        math.assert_not_called()
        self.assertFalse(list(self.out.glob(".staging-*")))


class ArchiveAuthorityTamperTests(unittest.TestCase):
    def test_changed_reference_subset_rehash_cannot_replace_reviewed_groups(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            s, o, b, p = archive_fixture(root)
            path = Path(s["references"]["L"]["path"])
            path.write_text(path.read_text().replace("2006-11-15T", "2002-01-21T", 1))
            s["references"]["L"]["sha256"] = digest(path.read_bytes())
            sp = Path(s["source_evidence"]["path"])
            source = parse_json(sp.read_bytes())
            source["files"][0]["sha256"] = s["references"]["L"]["sha256"]
            s["source_evidence"] = dump(sp, source)
            mp = Path(s["evidence_manifest"]["path"])
            m = parse_json(mp.read_bytes())
            m[sp.name] = s["source_evidence"]["sha256"]
            s["evidence_manifest"] = dump(mp, m)
            with self.assertRaisesRegex(RepairError, "DOB groups"):
                validate_archive_authority(s, root, o, b, set(), STREAMS)

    def test_retagged_raw_biography_rehash_still_rejects(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            s, o, b, p = archive_fixture(root)
            pp = Path(s["profiles"]["path"])
            profiles = parse_json(pp.read_bytes())
            profile = profiles[1]
            bp = pp.parent / profile["body_file"]
            body = gzip.decompress(bp.read_bytes()).replace(
                b"15-11-2006", b"01-01-2000"
            )
            packed = gzip.compress(body, mtime=0)
            bp.write_bytes(packed)
            profile.update(sha256=digest(body), compressed_sha256=digest(packed))
            s["profiles"] = dump(pp, profiles)
            with self.assertRaisesRegex(RepairError, "biography fields"):
                validate_archive_authority(s, root, o, b, set(), STREAMS)

    def test_unlisted_policy_and_partial_vector_reject(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            s, o, b, p = archive_fixture(root)
            p["records"][0]["ratings"].pop("Speed_Elo")
            s["policy"] = dump(Path(s["policy"]["path"]), p)
            with self.assertRaisesRegex(RepairError, "eight-stream"):
                validate_archive_authority(s, root, o, b, set(), STREAMS)
            p["records"].pop()
            s["policy"] = dump(Path(s["policy"]["path"]), p)
            with self.assertRaisesRegex(RepairError, "membership"):
                validate_archive_authority(s, root, o, b, set(), STREAMS)
