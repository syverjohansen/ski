"""Supplied metadata/CLI tests only: no actual histories, Elo, provider or model."""

from pathlib import Path
import copy, csv, json, os, shutil, subprocess, sys, tempfile, unittest
import skijump_results_intake as intake
import athlete_identity_queue as queue

ROOT = Path(__file__).resolve().parents[4]
FIELDS = [
    "date",
    "sex",
    "season",
    "race",
    "event_kind",
    "place",
    "fis_competitor_id",
    "fis_code",
    "name",
    "nation",
    "member_order",
    "team_name",
    "team_nation",
    "birth_year",
    "source_url",
    "source_sha256",
]
ALIAS = [
    "fis_competitor_id",
    "fis_code",
    "fis_name",
    "canonical_sex",
    "canonical_id",
    "canonical_name",
]


def write(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)
    return path


def result(native="100", *, sex="M", race="1", name="ALPHA Original", code="1000"):
    return dict(
        zip(
            FIELDS,
            [
                "2026-12-20",
                sex,
                "2027",
                race,
                "individual",
                "1",
                native,
                code,
                name,
                "EXA",
                "",
                "",
                "",
                "1990",
                f"https://www.fis-ski.com/DB/general/results.html?sectorcode=JP&raceid={race}",
                "a" * 64,
            ],
        )
    )


class QueueTests(unittest.TestCase):
    def observation(
        self,
        store=None,
        *,
        sector="JP",
        provider="FIS",
        sex="M",
        native="100",
        record=1,
        year="1990",
        code="1000",
    ):
        key = queue.identity_key(
            sector=sector,
            provider=provider,
            sex=sex,
            native_id=native,
            source_locator=None if native else dict(sha256="a" * 64, record=record),
        )
        return queue.upsert_occurrence(
            store or queue.empty_store(),
            key=key,
            event_key="event",
            record=record,
            input_sha256="a" * 64,
            source_sha256=None,
            source_label="Raw label",
            source_nation="EXA",
            source_year=year,
            provider_code=code,
            evidence={"url": "retained-source"},
            identity_state="unresolved",
            reason="unmapped",
        )

    def test_repeat_is_byte_idempotent_all_occurrences_retained(self):
        a, iid, _ = self.observation()
        b, _, _ = self.observation(a)
        self.assertEqual(queue.encoded(a), queue.encoded(b))
        c, _, _ = self.observation(a, record=2)
        self.assertEqual(len(c["items"][0]["occurrences"]), 2)

    def test_sport_sex_provider_and_opaque_namespaces(self):
        keys = [
            self.observation(sector=s, sex=x)[1]
            for s, x in [("JP", "M"), ("JP", "L"), ("AL", "M")]
        ]
        self.assertEqual(len(set(keys)), 3)
        store, _, _ = self.observation(
            sector="IBU", provider="IBU", native="opaque-native/123", code=""
        )
        self.assertEqual(
            store["items"][0]["identity_key"]["native_id"], "opaque-native/123"
        )

    def test_no_native_uses_source_locator_never_local_id(self):
        store, _, _ = self.observation(native="")
        key = store["items"][0]["identity_key"]
        self.assertEqual(key["native_id"], "")
        self.assertEqual(key["source_locator"], dict(sha256="a" * 64, record=1))
        self.assertNotIn("local_id", key)

    def test_review_approve_reject_retry_existing_target_only(self):
        store, iid, _ = self.observation()
        binding = dict(
            sector="JP",
            sex="M",
            local_id="42",
            source_role="canonical_local",
            provider_code="1000",
            authority_sha256="b" * 64,
        )
        with self.assertRaisesRegex(ValueError, "existing registry"):
            queue.decide(
                store,
                iid=iid,
                action="approve",
                binding=binding,
                known_targets=[],
                reason="proof",
                evidence=["retained"],
                reviewer="reviewer",
            )
        approved = queue.decide(
            store,
            iid=iid,
            action="approve",
            binding=binding,
            known_targets=[("JP", "M", "42", "canonical_local")],
            reason="proof",
            evidence=["retained"],
            reviewer="reviewer",
        )
        key = store["items"][0]["identity_key"]
        self.assertEqual(queue.reviewed_binding(approved, key, "1000"), binding)
        self.assertIsNone(queue.reviewed_binding(approved, key, "999"))
        rejected = queue.decide(
            approved,
            iid=iid,
            action="reject",
            reason="needs correction",
            evidence=["retained"],
            reviewer="reviewer",
        )
        self.assertIsNone(queue.reviewed_binding(rejected, key, "1000"))
        retry = queue.decide(
            rejected,
            iid=iid,
            action="retry",
            reason="new evidence",
            evidence=["retained2"],
            reviewer="reviewer",
        )
        self.assertEqual(len(retry["items"][0]["occurrences"]), 1)

    def test_unknown_sex_and_wrong_role_cannot_approve(self):
        store, iid, _ = self.observation(sex="")
        b = dict(
            sector="JP",
            sex="M",
            local_id="42",
            source_role="canonical_local",
            provider_code="1000",
            authority_sha256="b" * 64,
        )
        with self.assertRaisesRegex(ValueError, "source sex"):
            queue.decide(
                store,
                iid=iid,
                action="approve",
                binding=b,
                known_targets=[("JP", "M", "42", "canonical_local")],
                reason="proof",
                evidence=["source"],
                reviewer="reviewer",
            )
        b["sector"] = "IBU"
        with self.assertRaisesRegex(ValueError, "source role"):
            queue.validate_binding(b)

    def test_atomic_cas_and_idempotence(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "queue.json"
            store, _, _ = self.observation()
            queue.atomic_update(
                path, lambda old: store, expected_sha256=queue.digest(b"")
            )
            old = path.read_bytes()
            r = queue.atomic_update(
                path, lambda current: current, expected_sha256=queue.digest(old)
            )
            self.assertFalse(r["written"])
            with self.assertRaisesRegex(ValueError, "changed concurrently"):
                queue.atomic_update(
                    path, lambda current: current, expected_sha256="0" * 64
                )
            self.assertEqual(path.read_bytes(), old)

    def test_tampered_namespace_and_occurrence_rejected(self):
        store, iid, _ = self.observation()
        store["items"][0]["identity_key"]["sex"] = "L"
        with self.assertRaisesRegex(ValueError, "altered queue key"):
            queue.validate_store(store)


class IntakeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.inputs = self.root / "inputs"
        self.inputs.mkdir()
        self.men = write(
            self.inputs / "all_men_scrape.csv",
            ["Date", "ID", "Skier", "Nation", "Birthday"],
            [
                dict(
                    Date="2026-01-01",
                    ID="42",
                    Skier="Original Alpha",
                    Nation="Example",
                    Birthday="1990",
                ),
                dict(
                    Date="2026-01-01",
                    ID="43",
                    Skier="Pending Bravo",
                    Nation="Example",
                    Birthday="1990",
                ),
            ],
        )
        self.ladies = write(
            self.inputs / "all_ladies_scrape.csv",
            ["Date", "ID", "Skier", "Nation", "Birthday"],
            [
                dict(
                    Date="2026-01-01",
                    ID="88",
                    Skier="Known Lady",
                    Nation="Example",
                    Birthday="1990",
                )
            ],
        )
        self.aliases = write(
            self.inputs / "aliases.csv",
            ALIAS,
            [
                dict(
                    zip(
                        ALIAS,
                        ["100", "1000", "ALPHA Original", "M", "42", "Original Alpha"],
                    )
                ),
                dict(
                    zip(ALIAS, ["200", "2000", "LADY Known", "L", "88", "Known Lady"])
                ),
            ],
        )
        self.rows = [
            result(),
            result("101", name="BRAVO Pending", code="1001"),
            result(race="2"),
            result("200", sex="L", race="3", name="LADY Known", code="2000"),
        ]

    def tearDown(self):
        self.temp.cleanup()

    def run_intake(self, rows=None, out="out", **kwargs):
        path = write(
            self.inputs / (out + "-results.csv"),
            FIELDS,
            self.rows if rows is None else rows,
        )
        before = {
            p: queue.digest(p.read_bytes())
            for p in [self.men, self.ladies, self.aliases, path]
        }
        r = intake.map_intake(
            results=path,
            men_history=self.men,
            ladies_history=self.ladies,
            aliases_path=self.aliases,
            output_dir=self.root / out,
            cutoff="2026-12-20",
            **kwargs,
        )
        self.assertEqual(before, {p: queue.digest(p.read_bytes()) for p in before})
        return r

    def test_unknown_nonfatal_preserves_all_raw_and_withholds_coupled_men(self):
        r = self.run_intake()
        self.assertEqual(r["status"], "success")
        self.assertEqual(r["source_appearance_count"], 4)
        self.assertEqual(r["identity_counts"], {"known": 3, "unresolved": 1})
        self.assertEqual(r["canonical_rating"]["eligible_input_rows"], 1)
        self.assertEqual(r["canonical_rating"]["withheld_input_rows"], 3)
        self.assertIn(
            "coupled_rating_season_pending", {e["withheld_reason"] for e in r["events"]}
        )
        self.assertTrue(
            all(
                e["history_state"] == "unchecked" and e["model_admission"] == "pending"
                for e in r["entrants"]
            )
        )
        self.assertEqual(read_count(self.root / "out/raw_results.csv"), 4)

    def test_zero_rated_rows_is_success_pending_not_complete(self):
        r = self.run_intake(self.rows[:2])
        self.assertEqual(r["status"], "success")
        self.assertEqual(r["canonical_rating"]["eligible_input_rows"], 0)
        self.assertEqual(r["canonical_rating"]["state"], "pending")
        self.assertEqual(r["publication_state"], "candidate_not_published")
        self.assertEqual(read_count(self.root / "out/raw_results.csv"), 2)

    def test_name_candidate_is_not_auto_linked(self):
        r = self.run_intake()
        unknown = next(e for e in r["entrants"] if e["native_id"] == "101")
        self.assertIsNone(unknown["canonical_local_id"])
        self.assertEqual(unknown["reason"], "unreviewed_name_candidate")
        self.assertTrue(unknown["candidates"])

    def test_approval_resumption_restores_whole_original_component(self):
        self.run_intake()
        path = self.root / "out/identity_queue.json"
        store = queue.load_store(path)
        item = next(
            i for i in store["items"] if i["identity_key"]["native_id"] == "101"
        )
        binding = dict(
            sector="JP",
            sex="M",
            local_id="43",
            source_role="canonical_local",
            provider_code="1001",
            authority_sha256="b" * 64,
        )
        store = queue.decide(
            store,
            iid=item["item_id"],
            action="approve",
            binding=binding,
            known_targets=[("JP", "M", "43", "canonical_local")],
            reason="exact source proof",
            evidence=["retained"],
            reviewer="reviewer",
        )
        approved = self.inputs / "approved.json"
        approved.write_bytes(queue.encoded(store))
        resumed = self.run_intake(
            out="resumed",
            queue_input=approved,
            raw_ledger_input=self.root / "out/raw_contexts.json",
        )
        self.assertEqual(resumed["canonical_rating"]["eligible_input_rows"], 4)
        self.assertEqual(resumed["canonical_rating"]["withheld_input_rows"], 0)
        self.assertEqual(resumed["identity_counts"], {"known": 4})
        self.assertEqual(
            len(queue.load_store(self.root / "resumed/identity_queue.json")["items"]), 3
        )

    def test_repeat_same_input_queue_and_raw_ledger_idempotent(self):
        self.run_intake()
        self.run_intake(
            out="repeat",
            queue_input=self.root / "out/identity_queue.json",
            raw_ledger_input=self.root / "out/raw_contexts.json",
        )
        self.assertEqual(
            (self.root / "out/identity_queue.json").read_bytes(),
            (self.root / "repeat/identity_queue.json").read_bytes(),
        )
        self.assertEqual(
            (self.root / "out/raw_contexts.json").read_bytes(),
            (self.root / "repeat/raw_contexts.json").read_bytes(),
        )

    def test_conflict_queues_without_failing_independent_ladies(self):
        rows = copy.deepcopy(self.rows)
        rows[0]["fis_code"] = "wrong"
        r = self.run_intake(rows)
        self.assertGreaterEqual(r["identity_counts"]["conflict"], 1)
        self.assertEqual(r["canonical_rating"]["eligible_input_rows"], 1)

    def test_known_binding_missing_metadata_is_known_not_fake_state(self):
        write(self.men, ["Date", "ID", "Skier", "Nation", "Birthday"], [])
        r = self.run_intake([result()])
        e = r["entrants"][0]
        self.assertEqual(e["identity_state"], "known")
        self.assertEqual(e["canonical_local_id"], "42")
        self.assertFalse(e["canonical_application_ready"])
        self.assertEqual(r["canonical_rating"]["eligible_input_rows"], 0)

    def test_no_native_preserves_locator_and_occurrence(self):
        row = result("")
        row["fis_code"] = ""
        r = self.run_intake([row])
        e = r["entrants"][0]
        self.assertIsNone(e["native_id"])
        self.assertIsNone(e["canonical_local_id"])
        store = queue.load_store(self.root / "out/identity_queue.json")
        self.assertEqual(store["items"][0]["identity_key"]["native_id"], "")
        self.assertIsNotNone(store["items"][0]["identity_key"]["source_locator"])
        self.assertEqual(read_count(self.root / "out/raw_results.csv"), 1)

    def test_future_or_malformed_event_still_fails(self):
        row = result()
        row["date"] = "2026-12-21"
        with self.assertRaisesRegex(ValueError, "beyond"):
            self.run_intake([row])

    def test_missing_git_proof_cannot_apply_outputs(self):
        self.run_intake()
        p = self.root / "out/report.json"
        with self.assertRaisesRegex(ValueError, "native accepted Git"):
            intake.apply_intake(
                report_path=p,
                expected_report_sha256=queue.digest(p.read_bytes()),
                queue_target=self.inputs / "queue.json",
                ledger_target=self.inputs / "raw.json",
                receipt_path=self.root / "receipt.json",
            )

    def test_source_context_tamper_rejected(self):
        self.run_intake()
        p = self.root / "out/raw_contexts.json"
        ledger = json.loads(p.read_bytes())
        ledger["contexts"][0]["rows"][0]["place"] = "999"
        bad = self.inputs / "tampered.json"
        bad.write_bytes(queue.encoded(ledger))
        with self.assertRaisesRegex(ValueError, "context hash changed"):
            self.run_intake(out="bad", raw_ledger_input=bad)

    def test_no_native_occurrences_do_not_inherit_sorted_summary_reasons(self):
        rows = [result("", name="BRAVO Pending", code="")] + [
            result("", name="Untracked " + str(i), code="") for i in range(2, 13)
        ]
        report = self.run_intake(rows)
        self.assertEqual(report["unique_native_count"], 0)
        self.assertEqual(report["source_claim_count"], 12)
        self.assertEqual(report["entrants"][0]["reason"], "unreviewed_name_candidate")
        self.assertTrue(report["entrants"][0]["candidates"])
        self.assertTrue(all(e["reason"] == "missing" for e in report["entrants"][1:]))
        self.assertEqual(
            [e["source_record"] for e in report["entrants"]], list(range(1, 13))
        )

    def test_later_known_occurrence_never_clears_same_batch_conflict(self):
        bad = result(code="wrong")
        good = result(race="2")
        report = self.run_intake([bad, good])
        store = queue.load_store(self.root / "out/identity_queue.json")
        self.assertEqual(store["items"][0]["identity_state"], "conflict")
        self.assertEqual(
            [e["identity_state"] for e in report["entrants"]], ["conflict", "known"]
        )
        self.assertIsNone(report["entrants"][0]["canonical_local_id"])
        self.assertEqual(report["entrants"][1]["reason"], "accepted_provider_binding")
        self.assertEqual(report["canonical_rating"]["eligible_input_rows"], 0)

    def test_new_body_vintage_after_approval_resumes_identical_result_component(self):
        self.run_intake()
        store = queue.load_store(self.root / "out/identity_queue.json")
        item = next(
            i for i in store["items"] if i["identity_key"]["native_id"] == "101"
        )
        binding = dict(
            sector="JP",
            sex="M",
            local_id="43",
            source_role="canonical_local",
            provider_code="1001",
            authority_sha256="b" * 64,
        )
        approved = queue.decide(
            store,
            iid=item["item_id"],
            action="approve",
            binding=binding,
            known_targets=[("JP", "M", "43", "canonical_local")],
            reason="supplied source proof",
            evidence=["fixture://exact"],
            reviewer="fixture",
        )
        path = self.inputs / "approved.json"
        path.write_bytes(queue.encoded(approved))
        rows = copy.deepcopy(self.rows)
        for row in rows:
            row["source_sha256"] = "b" * 64
        report = self.run_intake(
            rows,
            out="new-vintage",
            queue_input=path,
            raw_ledger_input=self.root / "out/raw_contexts.json",
        )
        ledger = json.loads((self.root / "new-vintage/raw_contexts.json").read_bytes())
        self.assertEqual(report["canonical_rating"]["eligible_input_rows"], 4)
        self.assertEqual(len(ledger["contexts"]), 6)
        self.assertTrue(
            all(
                c["identity_complete"] and not c["source_context_conflict"]
                for c in ledger["contexts"]
            )
        )
        self.assertEqual(
            {r["source_sha256"] for c in ledger["contexts"] for r in c["rows"]},
            {"a" * 64, "b" * 64},
        )
        by_event = {}
        for context in ledger["contexts"]:
            by_event.setdefault(context["event_key"], set()).add(
                context["result_projection_sha256"]
            )
        self.assertTrue(all(len(values) == 1 for values in by_event.values()))

    def test_changed_result_facts_still_hold_without_replacing_raw_vintages(self):
        self.run_intake([result()])
        changed = result()
        changed["place"] = "2"
        changed["source_sha256"] = "b" * 64
        report = self.run_intake(
            [changed],
            out="revision",
            queue_input=self.root / "out/identity_queue.json",
            raw_ledger_input=self.root / "out/raw_contexts.json",
        )
        self.assertEqual(report["status"], "success")
        self.assertEqual(
            report["events"][0]["withheld_reason"], "source_context_conflict"
        )
        self.assertEqual(report["canonical_rating"]["eligible_input_rows"], 0)
        ledger = json.loads((self.root / "revision/raw_contexts.json").read_bytes())
        self.assertEqual(
            {r["place"] for c in ledger["contexts"] for r in c["rows"]}, {"1", "2"}
        )

    def test_identity_exception_never_waives_wrong_sector_source(self):
        row = result("")
        row["source_url"] = row["source_url"].replace("sectorcode=JP", "sectorcode=AL")
        with self.assertRaisesRegex(ValueError, "unsupported FIS"):
            self.run_intake([row])

    def test_correspondence_rejects_missing_occurrence_after_rehash(self):
        report = self.run_intake()
        store = queue.load_store(self.root / "out/identity_queue.json")
        ledger = json.loads((self.root / "out/raw_contexts.json").read_bytes())
        item = next(
            i for i in store["items"] if i["identity_key"]["native_id"] == "101"
        )
        item["occurrences"] = []
        report["queue"]["sha256"] = queue.digest(queue.encoded(store))
        with self.assertRaisesRegex(ValueError, "occurrence provenance"):
            intake.validate_correspondence(
                report, store, ledger, (self.root / "out/raw_results.csv").read_bytes()
            )

    def test_correspondence_rejects_reordered_appearance_partition(self):
        report = self.run_intake()
        report["entrants"].reverse()
        store = queue.load_store(self.root / "out/identity_queue.json")
        ledger = json.loads((self.root / "out/raw_contexts.json").read_bytes())
        with self.assertRaisesRegex(ValueError, "appearance order"):
            intake.validate_correspondence(
                report, store, ledger, (self.root / "out/raw_results.csv").read_bytes()
            )

    def test_mixed_equal_numeric_local_ids_remain_distinct_and_explicitly_unsupported(
        self,
    ):
        histories = {"M": [], "L": []}
        aliases = []
        rows = []
        keys = [
            ("M", "42"),
            ("M", "43"),
            ("L", "42"),
            ("L", "89"),
            ("M", "44"),
            ("M", "45"),
            ("L", "90"),
            ("L", "91"),
        ]
        for index, (sex, local) in enumerate(keys):
            canonical = "Canonical " + sex + local
            native = str(300 + index)
            code = str(3000 + index)
            source = "SOURCE " + native
            histories[sex].append(
                dict(
                    Date="2026-01-01",
                    ID=local,
                    Skier=canonical,
                    Nation="Example",
                    Birthday="1990",
                )
            )
            aliases.append(
                dict(zip(ALIAS, [native, code, source, sex, local, canonical]))
            )
            row = result(native, sex="Mixed", name=source, code=code)
            row.update(
                event_kind="team",
                place=str(index // 4 + 1),
                member_order=str(index % 4 + 1),
                team_name="Team " + str(index // 4 + 1),
                team_nation="EXA" if index < 4 else "EXB",
            )
            rows.append(row)
        for sex, path in [("M", self.men), ("L", self.ladies)]:
            write(path, ["Date", "ID", "Skier", "Nation", "Birthday"], histories[sex])
        write(self.aliases, ALIAS, aliases)
        report = self.run_intake(rows)
        self.assertEqual(report["identity_counts"], {"known": 8})
        self.assertEqual(report["canonical_rating"]["eligible_input_rows"], 0)
        self.assertEqual(
            report["events"][0]["withheld_reason"],
            "canonical_consumer_namespace_pending",
        )
        self.assertEqual(report["coverage_state"], "canonical_pending")
        self.assertEqual(read_count(self.root / "out/raw_results.csv"), 8)

    def test_unknown_provider_year_is_retained_without_inventing_a_year(self):
        row = result("999", name="Unlisted Source", code="")
        row["birth_year"] = "-"
        report = self.run_intake([row])
        self.assertEqual(report["status"], "success")
        self.assertEqual(report["entrants"][0]["source_year"], "-")
        self.assertEqual(report["entrants"][0]["source_year_status"], "unknown")
        store = queue.load_store(self.root / "out/identity_queue.json")
        self.assertEqual(store["items"][0]["observations"][0]["source_year"], "-")
        self.assertEqual(report["canonical_rating"]["eligible_input_rows"], 0)

    def test_duplicate_csv_headers_remain_source_integrity_failure(self):
        with self.assertRaisesRegex(ValueError, "CSV shape"):
            intake.read_csv(b"name,name\nA,B\n")

    def test_duplicate_provider_native_is_nonfatal_per_occurrence_conflict(self):
        first = result()
        second = result(name="CONTRADICTORY Source", code="different")
        lady = result("200", sex="L", race="3", name="LADY Known", code="2000")
        report = self.run_intake([first, second, lady])
        self.assertEqual(report["source_appearance_count"], 3)
        self.assertEqual(report["identity_counts"], {"conflict": 2, "known": 1})
        self.assertEqual(report["canonical_rating"]["eligible_input_rows"], 1)
        store = queue.load_store(self.root / "out/identity_queue.json")
        item = next(
            i for i in store["items"] if i["identity_key"]["native_id"] == "100"
        )
        self.assertEqual(len(item["occurrences"]), 2)
        self.assertTrue(
            all(e["canonical_local_id"] is None for e in report["entrants"][:2])
        )


class DependencyTests(unittest.TestCase):
    def test_mixed_only_couples_when_actual_candidate_contains_mixed(self):
        def event(sex, season="2027"):
            return dict(
                sex=sex,
                season=season,
                withheld_from_rating=False,
                withheld_reason=None,
                canonical_rating_state="ready",
            )

        pending = dict(
            event_key=json.dumps(
                ["JP", "2026-12-20", "M", "2027", "1", "individual", None]
            ),
            identity_complete=False,
            source_context_conflict=False,
        )
        independent = [event("M"), event("L"), event("M", "2026")]
        blocked = intake.quarantine_rating_dependencies(
            independent, [pending], "2026-12-20"
        )
        self.assertEqual(blocked, [["2027", "M"]])
        self.assertFalse(independent[1]["withheld_from_rating"])
        self.assertFalse(independent[2]["withheld_from_rating"])
        mixed = [event("M"), event("L"), event("Mixed")]
        self.assertEqual(
            intake.quarantine_rating_dependencies(mixed, [pending], "2026-12-20"),
            [["2027", "L"], ["2027", "M"]],
        )
        self.assertTrue(all(e["withheld_from_rating"] for e in mixed))

    def test_literal_native_no_normalization_or_whitespace_identity(self):
        with self.assertRaisesRegex(ValueError, "whitespace"):
            queue.identity_key(sector="JP", provider="FIS", sex="M", native_id="   ")
        self.assertEqual(
            queue.identity_key(
                sector="IBU", provider="IBU", sex="M", native_id=" a-b "
            )["native_id"],
            " a-b ",
        )


class NativeCliFixture(unittest.TestCase):
    def setUp(self):
        IntakeTests.setUp(self)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        source = Path(intake.__file__).parents[4]
        # Copy an explicit code-only closure. A normal updater checkout can contain
        # large real histories; a supplied fixture must never copy or inspect them.
        closure = [
            Path(intake.__file__).with_name(n)
            for n in [
                "skijump_results_intake.py",
                "skijump_results_identity.py",
                "skijump_identity_history.py",
                "skijump_results_acquire.py",
                "skijump_results_gap.py",
            ]
        ] + [
            intake.SHARED / n
            for n in [
                "athlete_identity_queue.py",
                "athlete_registry_tools.py",
                "cross_country_athlete_registry.py",
                "cross_country_prediction_sources.py",
            ]
        ]
        for component in closure:
            destination = self.repo / component.relative_to(source)
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(component.read_bytes())
        shutil.copytree(self.inputs, self.repo / "inputs")
        self.inputs = self.repo / "inputs"
        self.men = self.inputs / "all_men_scrape.csv"
        self.ladies = self.inputs / "all_ladies_scrape.csv"
        self.aliases = self.inputs / "aliases.csv"
        self.script = self.repo / "elo/python/skijump/polars/skijump_results_intake.py"
        self.queue_script = (
            self.repo / "elo/python/ski/polars/athlete_identity_queue.py"
        )
        self.results = write(self.inputs / "results.csv", FIELDS, self.rows)
        self.queue_path = self.inputs / "queue.json"
        self.ledger_path = self.inputs / "raw.json"
        from cross_country_athlete_registry import SEED_FIELDS_WITH_LOCAL_ID

        self.catalogue = write(
            self.inputs / "catalogue.csv",
            SEED_FIELDS_WITH_LOCAL_ID,
            [
                dict(
                    dict.fromkeys(SEED_FIELDS_WITH_LOCAL_ID, ""),
                    Name="Pending Bravo",
                    Country="Example",
                    Sex="M",
                    LocalID="43",
                    **{"A-tier": "0", "Aliases": "[]"},
                )
            ],
        )
        self.git("init", "-q")
        self.git("config", "user.name", "Supplied fixture")
        self.git("config", "user.email", "fixture@example.test")
        self.commit()

    def tearDown(self):
        IntakeTests.tearDown(self)

    def git(self, *args):
        env = dict(
            os.environ,
            GIT_NO_LAZY_FETCH="1",
            GIT_NO_REPLACE_OBJECTS="1",
            GIT_ALLOW_PROTOCOL="",
            GIT_TERMINAL_PROMPT="0",
        )
        return subprocess.check_output(
            ["git", "-C", str(self.repo), *args],
            env=env,
            text=True,
            stderr=subprocess.STDOUT,
        ).strip()

    def commit(self):
        self.git("add", ".")
        self.git("commit", "-qm", "Supplied fixture")
        return self.git("rev-parse", "HEAD")

    def cli(self, *args, script=None, expect=0):
        run = subprocess.run(
            [sys.executable, "-B", str(script or self.script), *map(str, args)],
            cwd=self.repo,
            text=True,
            capture_output=True,
        )
        self.assertEqual(run.returncode, expect, run.stdout + run.stderr)
        return run

    def mapped(self, name):
        out = self.root / name
        self.cli(
            "map",
            "--results",
            self.results,
            "--men-history",
            self.men,
            "--ladies-history",
            self.ladies,
            "--aliases",
            self.aliases,
            "--athlete-registry",
            self.catalogue,
            "--queue-input",
            self.queue_path,
            "--raw-ledger-input",
            self.ledger_path,
            "--output-dir",
            out,
            "--as-of",
            "2026-12-20",
            "--accepted-ski-commit",
            self.git("rev-parse", "HEAD"),
        )
        return out, json.loads((out / "report.json").read_bytes())

    def apply(self, out, name="application"):
        return self.cli(
            "apply",
            "--report",
            out / "report.json",
            "--expected-report-sha256",
            queue.digest((out / "report.json").read_bytes()),
            "--queue-target",
            self.queue_path,
            "--ledger-target",
            self.ledger_path,
            "--receipt",
            self.root / (name + ".json"),
        )


class NativeCliTests(NativeCliFixture):
    def _concurrent_review_during_apply(self, *, fail_receipt):
        from unittest.mock import patch

        store, iid, _ = QueueTests().observation()
        self.queue_path.write_bytes(queue.encoded(store))
        self.commit()
        out, _ = self.mapped("race-candidate")
        receipt = self.root / "concurrent-receipt.json"
        if fail_receipt:
            receipt.write_text("existing receipt")
        original = tempfile.NamedTemporaryFile
        writer = None
        review_script = """
import json,sys
import athlete_identity_queue as queue
print('ready', flush=True)
result = queue.atomic_update(sys.argv[1], lambda current: queue.decide(
    current, iid=sys.argv[2], action='reject', reason='concurrent exact review',
    evidence=['fixture://review'], reviewer='supplied-reviewer'))
print(result['store']['decisions'][-1]['decision_id'], flush=True)
"""

        def interleave(*args, **kwargs):
            nonlocal writer
            if writer is None:
                writer = subprocess.Popen(
                    [
                        sys.executable,
                        "-B",
                        "-c",
                        review_script,
                        str(self.queue_path),
                        iid,
                    ],
                    env=dict(os.environ, PYTHONPATH=str(intake.SHARED)),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                self.assertEqual(writer.stdout.readline().strip(), "ready")
                # The separate supported writer must block at the shared lock,
                # even though every intake preimage check has already finished.
                with self.assertRaises(subprocess.TimeoutExpired):
                    writer.communicate(timeout=0.1)
                self.assertEqual(queue.load_store(self.queue_path)["decisions"], [])
            return original(*args, **kwargs)

        try:
            with patch.object(tempfile, "NamedTemporaryFile", interleave):
                arguments = dict(
                    report_path=out / "report.json",
                    expected_report_sha256=queue.digest(
                        (out / "report.json").read_bytes()
                    ),
                    queue_target=self.queue_path,
                    ledger_target=self.ledger_path,
                    receipt_path=receipt,
                )
                if fail_receipt:
                    with self.assertRaisesRegex(ValueError, "new application receipt"):
                        intake.apply_intake(**arguments)
                else:
                    self.assertEqual(
                        intake.apply_intake(**arguments)["status"], "applied"
                    )
            self.assertIsNotNone(writer)
            output, error = writer.communicate(timeout=5)
            self.assertEqual(writer.returncode, 0, error)
            decision = queue.load_store(self.queue_path)["decisions"][-1]
            self.assertIn(decision["decision_id"], output)
            self.assertEqual(decision["action"], "reject")
            if fail_receipt:
                self.assertFalse(self.ledger_path.exists())
                self.assertEqual(receipt.read_text(), "existing receipt")
        finally:
            if writer is not None and writer.poll() is None:
                writer.kill()
                writer.communicate()

    def test_review_waits_for_apply_and_is_preserved(self):
        self._concurrent_review_during_apply(fail_receipt=False)

    def test_review_waits_for_rollback_and_is_preserved(self):
        self._concurrent_review_during_apply(fail_receipt=True)

    def test_genuine_cli_map_apply_approval_and_resumption(self):
        seals = {
            p: p.read_bytes()
            for p in [self.men, self.ladies, self.aliases, self.catalogue, self.results]
        }
        out, r = self.mapped("first")
        self.assertEqual(r["canonical_rating"]["eligible_input_rows"], 1)
        self.apply(out)
        self.commit()
        store = queue.load_store(self.queue_path)
        iid = next(
            i["item_id"]
            for i in store["items"]
            if i["identity_key"]["native_id"] == "101"
        )
        self.cli(
            "decide",
            "--queue",
            self.queue_path,
            "--item-id",
            iid,
            "--action",
            "approve",
            "--registry",
            self.catalogue,
            "--local-id",
            "43",
            "--reason",
            "Supplied native/code evidence",
            "--reviewer",
            "fixture",
            "--evidence",
            "fixture://exact-conjunction",
            "--expected-sha256",
            queue.digest(self.queue_path.read_bytes()),
            script=self.queue_script,
        )
        self.commit()
        resumed, report = self.mapped("resumed")
        self.assertEqual(report["canonical_rating"]["eligible_input_rows"], 4)
        self.assertEqual(
            report["canonical_rating"]["blocked_season_sex_components"], []
        )
        with (resumed / "canonical_rating_results.csv").open() as f:
            resumed_rows = list(csv.DictReader(f))
        self.assertEqual(
            [(r["sex"], r["race"], r["fis_competitor_id"]) for r in resumed_rows],
            [(r["sex"], r["race"], r["fis_competitor_id"]) for r in self.rows],
        )
        self.apply(resumed, "second-application")
        self.commit()
        old = (self.queue_path.read_bytes(), self.ledger_path.read_bytes())
        repeat, _ = self.mapped("repeat")
        self.apply(repeat, "third-application")
        self.assertEqual(
            old, (self.queue_path.read_bytes(), self.ledger_path.read_bytes())
        )
        self.assertEqual(seals, {p: p.read_bytes() for p in seals})

    def test_changed_source_or_input_rejects_before_apply(self):
        out, _ = self.mapped("first")
        self.men.write_text(self.men.read_text() + "\n")
        self.cli(
            "apply",
            "--report",
            out / "report.json",
            "--expected-report-sha256",
            queue.digest((out / "report.json").read_bytes()),
            "--queue-target",
            self.queue_path,
            "--ledger-target",
            self.ledger_path,
            "--receipt",
            self.root / "receipt.json",
            expect=1,
        )
        self.assertFalse(self.queue_path.exists())
        self.assertFalse(self.ledger_path.exists())

    def test_changed_normalized_input_is_rejected_before_raw_application(self):
        out, _ = self.mapped("first")
        self.results.write_bytes(self.results.read_bytes() + b"\n")
        self.cli(
            "apply",
            "--report",
            out / "report.json",
            "--expected-report-sha256",
            queue.digest((out / "report.json").read_bytes()),
            "--queue-target",
            self.queue_path,
            "--ledger-target",
            self.ledger_path,
            "--receipt",
            self.root / "receipt.json",
            expect=1,
        )
        self.assertFalse(self.queue_path.exists())
        self.assertFalse(self.ledger_path.exists())

    def test_receipt_failure_rolls_back_both_intake_products(self):
        out, r = self.mapped("first")
        receipt = self.root / "existing.json"
        receipt.write_text("existing")
        with self.assertRaisesRegex(ValueError, "new application receipt"):
            intake.apply_intake(
                report_path=out / "report.json",
                expected_report_sha256=queue.digest((out / "report.json").read_bytes()),
                queue_target=self.queue_path,
                ledger_target=self.ledger_path,
                receipt_path=receipt,
            )
        self.assertFalse(self.queue_path.exists())
        self.assertFalse(self.ledger_path.exists())
        self.assertEqual(receipt.read_text(), "existing")


class PublicationTests(NativeCliFixture):
    def setUp(self):
        super().setUp()
        write(self.results, FIELDS, self.rows[:2])
        self.accepted = self.repo / "accepted"
        for name in sorted(intake.HISTORY_FILES):
            write(
                self.accepted / name,
                ["Date", "ID", "opaque"],
                [dict(Date="2026-01-01", ID="1", opaque="untouched original state")],
            )
        self.commit()

    def stage_pending(self):
        out = self.root / "pending"
        self.cli(
            "map",
            "--results",
            self.results,
            "--men-history",
            self.men,
            "--ladies-history",
            self.ladies,
            "--aliases",
            self.aliases,
            "--athlete-registry",
            self.catalogue,
            "--queue-input",
            self.queue_path,
            "--raw-ledger-input",
            self.ledger_path,
            "--accepted-dir",
            self.accepted,
            "--output-dir",
            out,
            "--as-of",
            "2026-12-20",
            "--accepted-ski-commit",
            self.git("rev-parse", "HEAD"),
        )
        self.apply(out)
        self.commit()
        return out

    def final(self, out, **extra):
        return intake.finalize_publication(
            report_path=out / "report.json",
            expected_report_sha256=queue.digest((out / "report.json").read_bytes()),
            intake_application_path=self.root / "application.json",
            published_ski_commit=self.git("rev-parse", "HEAD"),
            observed_remote_commit=extra.pop(
                "observed_remote_commit", self.git("rev-parse", "HEAD")
            ),
            accepted_dir=self.accepted,
            output_path=self.root / "published.json",
            **extra,
        )

    def test_actual_git_publication_zero_rated_pending_is_honest_success(self):
        before = {p: p.read_bytes() for p in self.accepted.iterdir()}
        out = self.stage_pending()
        r = self.final(out)
        self.assertEqual(r["status"], "success")
        self.assertEqual(r["publication_state"], "published")
        self.assertEqual(r["canonical_rating"]["rated_accepted_rows"], 0)
        self.assertEqual(r["coverage_state"], "identity_pending")
        self.assertEqual(r["raw_result_context"]["state"], "accepted")
        self.assertTrue(
            all(e["accepted_history_application"] == "withheld" for e in r["events"])
        )
        self.assertIsNone(r["complete_context"])
        self.assertEqual(before, {p: p.read_bytes() for p in before})
        self.assertEqual(len(r["canonical_rating"]["accepted_history_products"]), 5)

    def test_remote_commit_mismatch_never_finalizes(self):
        out = self.stage_pending()
        with self.assertRaisesRegex(ValueError, "remote publication"):
            self.final(out, observed_remote_commit="0" * 40)
        self.assertFalse((self.root / "published.json").exists())

    def test_zero_rated_cannot_hide_unrelated_history_change(self):
        out = self.stage_pending()
        next(self.accepted.iterdir()).write_text("changed")
        self.commit()
        with self.assertRaisesRegex(ValueError, "zero-rated publication changed"):
            self.final(out)

    def test_uncommitted_queue_cannot_claim_publication(self):
        out = self.stage_pending()
        self.queue_path.write_bytes(self.queue_path.read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "uncommitted"):
            self.final(out)

    def normal_application_fixture(self, out, mutate_blocked=False):
        # Supplied opaque products/receipts, never a call to a rating engine. This
        # tests publication authority and component exclusion, not numerical parity.
        path = self.accepted / (
            "men_chrono.csv" if mutate_blocked else "ladies_chrono.csv"
        )
        with path.open("a") as f:
            f.write("2026-12-20,88,supplied state output\n")
        self.commit()
        sha = lambda p: queue.digest(p.read_bytes())
        replay = dict(
            schema_version="nordicnumbers.skijump-elo-replay/v1",
            input_sha256={
                str((out / "canonical_rating_results.csv").resolve()): sha(
                    out / "canonical_rating_results.csv"
                )
            },
            inserted_member_rows=1,
        )
        replay_path = self.root / "supplied-replay.json"
        replay_path.write_bytes(queue.encoded(replay))
        outputs = {
            n: dict(
                file=n, sha256=sha(self.accepted / n), rows=2 if n == path.name else 1
            )
            for n in intake.HISTORY_FILES
        }
        promotion = dict(
            schema_version="nordicnumbers.skijump-results-promotion/v1",
            status="promotion_candidate",
            outputs=outputs,
            source_replay_report=dict(file=str(replay_path), sha256=sha(replay_path)),
        )
        promotion_path = self.root / "supplied-promotion.json"
        promotion_path.write_bytes(queue.encoded(promotion))
        application = dict(
            schema_version="nordicnumbers.skijump-results-application/v1",
            status="passed",
            performed=True,
            promotion_evidence=promotion,
            promotion_report=dict(file=str(promotion_path), sha256=sha(promotion_path)),
            after={n: r["sha256"] for n, r in outputs.items()},
        )
        application_path = self.root / "supplied-normal-application.json"
        application_path.write_bytes(queue.encoded(application))
        return application_path

    def test_independent_product_publication_retains_blocked_state_bytes(self):
        write(self.results, FIELDS, self.rows)
        self.commit()
        out = self.stage_pending()
        receipt = self.normal_application_fixture(out)
        r = self.final(out, rating_application_path=receipt)
        self.assertEqual(r["canonical_rating"]["rated_accepted_rows"], 1)
        self.assertEqual(r["canonical_rating"]["state"], "partial")
        self.assertEqual(
            [e["accepted_history_application"] for e in r["events"]],
            ["withheld", "withheld", "normal_application_receipted"],
        )
        self.assertIsNone(r["complete_context"])

    def test_even_passed_application_cannot_mutate_quarantined_component(self):
        write(self.results, FIELDS, self.rows)
        self.commit()
        out = self.stage_pending()
        receipt = self.normal_application_fixture(out, mutate_blocked=True)
        with self.assertRaisesRegex(ValueError, "quarantined rating component"):
            self.final(out, rating_application_path=receipt)

    def test_eligible_input_requires_actual_normal_receipt(self):
        write(self.results, FIELDS, self.rows)
        self.commit()
        out = self.stage_pending()
        with self.assertRaisesRegex(ValueError, "requires normal rating application"):
            self.final(out)

    def promotion_before_apply(self, out, mutate_blocked=False):
        promotion_dir = self.root / "pre-apply-candidate"
        promotion_dir.mkdir()
        outputs = {}
        for name in sorted(intake.HISTORY_FILES):
            candidate = promotion_dir / name
            candidate.write_bytes((self.accepted / name).read_bytes())
            if name == ("men_chrono.csv" if mutate_blocked else "ladies_chrono.csv"):
                with candidate.open("a") as f:
                    f.write("2026-12-20,88,opaque supplied output\n")
            outputs[name] = dict(
                file=name,
                sha256=queue.digest(candidate.read_bytes()),
                rows=read_count(candidate),
            )
        mapped = (out / "canonical_rating_results.csv").resolve()
        replay = promotion_dir / "replay.json"
        replay.write_bytes(
            queue.encoded(
                dict(
                    schema_version="nordicnumbers.skijump-elo-replay/v1",
                    input_sha256={str(mapped): queue.digest(mapped.read_bytes())},
                )
            )
        )
        report = promotion_dir / "report.json"
        report.write_bytes(
            queue.encoded(
                dict(
                    schema_version="nordicnumbers.skijump-results-promotion/v1",
                    status="promotion_candidate",
                    outputs=outputs,
                    source_replay_report=dict(
                        file=str(replay), sha256=queue.digest(replay.read_bytes())
                    ),
                )
            )
        )
        return report

    def test_real_cli_guard_permits_independent_output_before_any_apply(self):
        write(self.results, FIELDS, self.rows)
        self.commit()
        out = self.stage_pending()
        promotion = self.promotion_before_apply(out)
        before = {p: p.read_bytes() for p in self.accepted.iterdir()}
        result = self.cli(
            "guard-rating",
            "--report",
            out / "report.json",
            "--expected-report-sha256",
            queue.digest((out / "report.json").read_bytes()),
            "--promotion-report",
            promotion,
            "--expected-promotion-sha256",
            queue.digest(promotion.read_bytes()),
            "--accepted-dir",
            self.accepted,
            "--intake-application",
            self.root / "application.json",
        )
        self.assertEqual(json.loads(result.stdout)["status"], "passed")
        self.assertEqual(before, {p: p.read_bytes() for p in before})

    def test_real_guard_rejects_quarantined_candidate_before_accepted_writes(self):
        write(self.results, FIELDS, self.rows)
        self.commit()
        out = self.stage_pending()
        promotion = self.promotion_before_apply(out, mutate_blocked=True)
        before = {p: p.read_bytes() for p in self.accepted.iterdir()}
        with self.assertRaisesRegex(ValueError, "candidate changed; nothing applied"):
            intake.guard_rating_candidate(
                report_path=out / "report.json",
                expected_report_sha256=queue.digest((out / "report.json").read_bytes()),
                promotion_report_path=promotion,
                expected_promotion_sha256=queue.digest(promotion.read_bytes()),
                accepted_dir=self.accepted,
                intake_application_path=self.root / "application.json",
            )
        self.assertEqual(before, {p: p.read_bytes() for p in before})


class AcquisitionPreservationTests(unittest.TestCase):
    def html(self, rows):
        return (
            '<h3>Official Results</h3><div class="table__head">Rank Points</div><div id="events-info-results">'
            + "".join(rows)
            + "</div>"
        ).encode()

    def row(self, native, rank=1, extra="", bib="1", name="Source Name"):
        href = (
            "?competitorid=" + native
            if native is not None
            else "#missing-provider-link"
        )
        cells = [str(rank), bib, "123", name, "1990", "EXA"]
        return (
            '<a class="table-row '
            + extra
            + '" href="'
            + href
            + '"><div class="g-row justify-sb">'
            + "".join("<div>" + v + "</div>" for v in cells)
            + "</div></a>"
        )

    def test_classified_missing_and_opaque_native_are_retained(self):
        from skijump_results_acquire import parse_individual_results

        rows = parse_individual_results(
            self.html(
                [self.row("101", 1), self.row(None, 2), self.row("opaque-native", 3)]
            ),
            allow_identity_conflicts=True,
        )
        self.assertEqual(len(rows), 3)
        self.assertEqual(
            [r["fis_competitor_id"] for r in rows], ["101", "", "opaque-native"]
        )
        self.assertEqual([r["place"] for r in rows], [1, 2, 3])

    def test_duplicate_literal_native_still_source_error(self):
        from skijump_results_acquire import parse_individual_results, AcquisitionError

        with self.assertRaisesRegex(AcquisitionError, "duplicate FIS"):
            parse_individual_results(
                self.html([self.row("101", 1), self.row("101", 2), self.row(None, 3)])
            )

    def test_team_member_without_native_preserves_membership_order(self):
        from skijump_results_acquire import parse_team_results

        rows = []
        for team in [1, 2]:
            rows.append(
                self.row(None, team, "table-row_theme_main", name="Team " + str(team))
            )
            for member in [1, 2]:
                rows.append(
                    self.row(
                        None if team == 1 and member == 2 else str(team * 100 + member),
                        team,
                        "table-row_theme_additional",
                        bib=str(team) + "-" + str(member),
                    )
                )
        actual = parse_team_results(self.html(rows), allow_identity_conflicts=True)
        self.assertEqual(len(actual), 4)
        self.assertEqual([r["member_order"] for r in actual], [1, 2, 1, 2])
        self.assertEqual(actual[1]["fis_competitor_id"], "")

    def test_normal_acquire_queue_flag_reaches_real_source_parser(self):
        from unittest.mock import patch
        from datetime import date
        import skijump_results_acquire as acquire
        from skijump_results_gap import MissingRace

        source = (
            "<title>Example 2026/2027</title><select id='raceid'><option selected value='1'>20.12.2026 - Men's Large Hill | WC</option></select>"
        ).encode() + self.html(
            [self.row("101", 1), self.row("101", 2), self.row(None, 3)]
        )
        gap = MissingRace(
            date="2026-12-20",
            sex="M",
            season=2027,
            race=1,
            event_kind="individual",
            city="Example",
            country="Example",
            hill_size="140",
            race_type="Large",
            championship=False,
            results_url="https://www.fis-ski.com/DB/general/results.html?sectorcode=JP&raceid=1",
            fis_race_id="1",
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            inputs = root / "inputs"
            inputs.mkdir()
            paths = {
                n: inputs / (n + ".csv")
                for n in [
                    "schedule",
                    "men_chrono",
                    "ladies_chrono",
                    "men_team_chrono",
                    "ladies_team_chrono",
                    "mixed_team_chrono",
                ]
            }
            for p in paths.values():
                p.write_text("Date,ID\n")
            fetched = []

            def fetch(url):
                fetched.append(url)
                return source

            with patch.object(acquire, "audit_races", return_value=([gap], [], 1)):
                report = acquire.acquire_results(
                    **paths,
                    as_of=date(2026, 12, 20),
                    output_dir=root / "out",
                    fetcher=fetch,
                    queue_identity_conflicts=True,
                )
            self.assertEqual(len(fetched), 1)
            self.assertEqual(report["acquired_result_rows"], 3)
            self.assertEqual(report["identity_conflict_policy"], "preserve_for_queue")
            self.assertEqual(read_count(root / "out/results.csv"), 3)


class AdditionalQueueTests(unittest.TestCase):
    def test_reapprove_after_rejection_is_effective_and_keeps_audit(self):
        helper = QueueTests()
        store, iid, _ = helper.observation()
        b = dict(
            sector="JP",
            sex="M",
            local_id="42",
            source_role="canonical_local",
            provider_code="1000",
            authority_sha256="b" * 64,
        )
        args = dict(
            iid=iid, reason="source proof", evidence=["retained"], reviewer="fixture"
        )
        store = queue.decide(
            store,
            action="approve",
            binding=b,
            known_targets=[("JP", "M", "42", "canonical_local")],
            **args,
        )
        store = queue.decide(store, action="reject", **args)
        store = queue.decide(
            store,
            action="approve",
            binding=b,
            known_targets=[("JP", "M", "42", "canonical_local")],
            **args,
        )
        self.assertEqual(
            [d["action"] for d in store["decisions"]], ["approve", "reject", "approve"]
        )
        self.assertEqual(
            queue.reviewed_binding(store, store["items"][0]["identity_key"], "1000"), b
        )

    def test_prior_pending_season_withholds_later_priors_only(self):
        old = dict(
            event_key=json.dumps(
                ["JP", "2025-12-20", "M", "2026", "1", "individual", None]
            ),
            identity_complete=False,
            source_context_conflict=False,
        )
        events = [
            dict(
                sex=x,
                season=y,
                withheld_from_rating=False,
                withheld_reason=None,
                canonical_rating_state="ready",
            )
            for x, y in [("M", "2025"), ("M", "2027"), ("L", "2027")]
        ]
        intake.quarantine_rating_dependencies(events, [old], "2026-12-20")
        self.assertEqual(
            [e["withheld_from_rating"] for e in events], [False, True, False]
        )


class HistoricalQueueBindingTests(unittest.TestCase):
    def test_rejection_never_authorizes_silent_reassignment_of_historical_provider(
        self,
    ):
        store, iid, _ = QueueTests().observation()
        target = dict(
            sector="JP",
            sex="M",
            local_id="42",
            source_role="canonical_local",
            provider_code="1000",
            authority_sha256="b" * 64,
        )
        arguments = dict(
            iid=iid,
            reason="source evidence",
            evidence=["fixture://proof"],
            reviewer="fixture",
        )
        store = queue.decide(
            store,
            action="approve",
            binding=target,
            known_targets=[("JP", "M", "42", "canonical_local")],
            **arguments,
        )
        store = queue.decide(store, action="reject", **arguments)
        replacement = dict(target, local_id="43")
        with self.assertRaisesRegex(ValueError, "historical provider binding"):
            queue.decide(
                store,
                action="approve",
                binding=replacement,
                known_targets=[("JP", "M", "43", "canonical_local")],
                **arguments,
            )


def read_count(path):
    with path.open() as f:
        return len(list(csv.DictReader(f)))


if __name__ == "__main__":
    unittest.main()
