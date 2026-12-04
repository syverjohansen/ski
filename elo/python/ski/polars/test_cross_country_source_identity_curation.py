import copy
import csv
import json
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

import cross_country_source_identity_curation as adapter
import test_cross_country_fantasyxc_resolve as support
from cross_country_fantasyxc_resolve import (
    REVIEWED_NAME_ALIASES,
    resolve_feed,
)
from cross_country_fantasyxc_review import FantasyXCReviewError, auto_promote_candidates
from cross_country_results_identity import CanonicalAthlete


class SourceCurationTests(unittest.TestCase):
    def setUp(self):
        self.fixture = support.CrossCountryFantasyXCResolveTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.tearDown)
        f = self.fixture
        f.logical_date = date(2026, 12, 4)
        self.bindings = adapter.bindings()
        self.athletes = {
            (
                b["record"]["source_claim"]["sex_context"]["value"],
                b["identity"]["canonical_athlete_id"],
            ): CanonicalAthlete(
                b["identity"]["canonical_athlete_id"],
                b["canonical_name"],
                b["canonical_nation"],
            )
            for b in self.bindings
        }
        for sex, path, full in [
            ("M", f.men, f.full_men),
            ("L", f.ladies, f.full_ladies),
        ]:
            known = [
                (a.athlete_id, a.name, a.nation)
                for (sx, _), a in self.athletes.items()
                if sx == sex
            ]
            known += [
                (identifier, name, "Synthetic Nation")
                for sx, identifier, name in REVIEWED_NAME_ALIASES.values()
                if sx == sex
            ]
            f._write_history(
                full,
                [x for x in known if x[0] != "3290955"]
                + ([("4506", "Erik Johansson", "Sweden")] if sex == "M" else []),
            )
            f._write_history(
                path, [x for x in known if x[0] not in {"6795", "12337", "3290955"}]
            )
        rows = []
        for rid, sex, dist in [
            ("52092", "L", "10"),
            ("52094", "L", "Sprint"),
            ("52098", "L", "20"),
            ("52093", "M", "10"),
            ("52095", "M", "Sprint"),
            ("52099", "M", "20"),
        ]:
            row = dict.fromkeys(support.WEEKENDS_COLUMNS, "0")
            row.update(
                Date="12/04/2026",
                Race_Date="12/04/2026",
                Startlist="https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid="
                + rid,
                Sex=sex,
                City="Trondheim",
                Country="Norway",
                Distance=dist,
                Technique="C",
                Stage="0",
            )
            rows.append(row)
        with f.schedule.open("w", newline="") as h:
            w = csv.DictWriter(h, fieldnames=support.WEEKENDS_COLUMNS)
            w.writeheader()
            w.writerows(rows)
        self.items = {}
        for b in self.bindings:
            record = b["record"]
            c = record["source_claim"]
            self.items[c["status_id"]] = {
                "status_id": c["status_id"],
                "source_url": c["url"],
                "published_at": c["published_at"],
                "title": "",
                "description_html": c["raw_and_normalized_pointers"][
                    "description_html"
                ],
            }
            for parent in c["raw_and_normalized_pointers"]["parent_context"]:
                self.items[parent["status_id"]] = {
                    k: parent[k]
                    for k in [
                        "status_id",
                        "source_url",
                        "published_at",
                        "description_html",
                    ]
                }
                self.items[parent["status_id"]]["title"] = ""
        retained = (
            Path(__file__).parent
            / "tests/fixtures/xc-source-curation/retained-feed-items.json"
        )
        self.retained_feed = json.loads(retained.read_bytes())
        # Source fixture is metadata only; history/feature inputs remain tiny
        # synthetic tables, not actual career rows.
        self.items = {item["status_id"]: item for item in self.retained_feed["items"]}
        self.write_feed()

    def write_feed(self):
        value = copy.deepcopy(self.retained_feed)
        value["items"] = list(self.items.values())
        self.fixture.feed.write_text(json.dumps(value))

    def resolve(self):
        f = self.fixture
        # These are seven-identity adapter tests with deliberately incomplete
        # national catalogs. National membership closure has its own full-list
        # tests; isolate it here rather than weakening the production guard.
        with patch('cross_country_fantasyxc_resolve.closed_national_selections',return_value=[]):
            resolve_feed(
                feed_items=f.feed,
                men_chrono=f.men,
                ladies_chrono=f.ladies,
                men_identity_history=f.full_men,
                ladies_identity_history=f.full_ladies,
                schedule=f.schedule,
                logical_date=f.logical_date,
                output_path=f.output,
                report_path=f.report,
            )
        return json.loads(f.output.read_bytes())

    def promote(self, ledger=None):
        f = self.fixture
        return auto_promote_candidates(
            candidates_path=f.output,
            logical_date=f.logical_date,
            men_chrono=f.men,
            ladies_chrono=f.ladies,
            men_identity_history=f.full_men,
            ladies_identity_history=f.full_ladies,
            output_path=f.root / "announced.json",
            prediction_ledger=ledger,
        )

    def test_actual_resolver_seven_source_bindings_no_legacy_merge(self):
        c = self.resolve()
        ids = {x["canonical_athlete_id"] for x in c["candidates"]}
        self.assertTrue(
            {"20542", "10867", "1618", "12702", "6795", "12337", "3290955"} <= ids
        )
        self.assertFalse({"4506", "19932"} & ids)
        for row in c["candidates"]:
            if row["canonical_athlete_id"] in {
                "20542",
                "10867",
                "1618",
                "12702",
                "6795",
                "12337",
                "3290955",
            }:
                self.assertIn(
                    row["identity_match_method"],
                    {adapter.METHOD, adapter.CONTEXT_METHOD},
                )
                self.assertFalse(
                    row["source_identity_curation"]["prediction_history_permission"]
                )
        matli = next(
            x for x in c["candidates"] if x["canonical_athlete_id"] == "3290955"
        )
        self.assertFalse(
            matli["source_identity_curation"]["completeness"][
                "global_identity_completeness"
            ]
        )
        self.assertEqual(
            matli["source_identity_curation"]["authority_kind"],
            "contextual_internal_roster_match_not_historical_crosswalk",
        )

    def test_promoter_resolves_identity_without_inventing_missing_readiness(self):
        self.resolve()
        self.promote()
        d = json.loads((self.fixture.root / "announced.json").read_bytes())
        self.assertEqual(
            {
                x["canonical_athlete_id"]
                for x in d["entries"]
                if x.get("source_identity_curation")
            },
            {"20542", "10867", "1618", "12702"},
        )
        held = [x for x in d["unresolved"] if x.get("identity_resolved")]
        self.assertEqual(
            {x["canonical_athlete_id"] for x in held}, {"6795", "12337", "3290955"}
        )
        self.assertTrue(
            all(x["prediction_readiness"].startswith("HOLD_") for x in held)
        )
        for row in d["entries"]:
            if not row.get("source_identity_curation"):
                continue
            proof = row["source_identity_curation"]
            self.assertEqual(row["fis_code"], proof["identity"]["fis_code"])
            self.assertEqual(
                row["prediction_athlete_id"],
                "fis:" + proof["identity"]["fis_competitor_id"],
            )

    def test_native_ledger_join_requires_exact_source_tuple(self):
        self.resolve()
        ledger = self.fixture.root / "ledger.csv"
        fields = [
            "sex",
            "name",
            "prediction_athlete_id",
            "fis_competitor_id",
            "fis_code",
        ]

        def write(code):
            with ledger.open("w", newline="") as h:
                w = csv.DictWriter(h, fieldnames=fields)
                w.writeheader()
                w.writerow(
                    {
                        "sex": "M",
                        "name": "MATLI Gabriele",
                        "prediction_athlete_id": "fis:265468",
                        "fis_competitor_id": "265468",
                        "fis_code": code,
                    }
                )

        write("3290954")
        with self.assertRaises(FantasyXCReviewError):
            self.promote(ledger)
        write("3290955")
        self.promote(ledger)
        output = json.loads((self.fixture.root / "announced.json").read_bytes())
        row = next(
            x for x in output["entries"] if x["canonical_athlete_id"] == "3290955"
        )
        self.assertEqual(row["prediction_athlete_id"], "fis:265468")
        self.assertFalse(
            row["source_identity_curation"]["prediction_history_permission"]
        )
        # This tests identity join only; there are no ledger rating values.

    def test_shared_replay_malformed_rows_fail_with_typed_error(self):
        for value in [None,{}, {'candidates':None},{'candidates':[None]}]:
            with self.subTest(value=value),self.assertRaises(adapter.SourceCurationError):
                adapter.replay_curations(self.bindings,value,{'items':[]},date(2026,12,4))

    def test_changed_ID_same_decision_digest_rejects(self):
        self.resolve()
        c = json.loads(self.fixture.output.read_bytes())
        row = next(x for x in c["candidates"] if x["canonical_athlete_id"] == "20542")
        row["canonical_athlete_id"] = "4506"
        self.fixture.output.write_text(json.dumps(c))
        with self.assertRaises(FantasyXCReviewError):
            self.promote()

    def test_changed_immutable_decision_body_rejects(self):
        original = adapter._load

        def changed(name, expected):
            result = original(name, expected)
            if name == "cross_country_source_identity_decisions.json":
                result["cases"][0]["canonical_id_proposed_for_current_scope"] = "4506"
            return result

        with (
            patch.object(adapter, "_load", changed),
            self.assertRaises(adapter.SourceCurationError),
        ):
            adapter.bindings()

    def test_conflicting_source_parent_sex_and_current_canonical_metadata(self):
        b = next(
            x for x in self.bindings if x["identity"]["canonical_athlete_id"] == "20542"
        )
        c = b["record"]["source_claim"]
        item = self.items[c["status_id"]]
        args = {
            "item": item,
            "by_status": self.items,
            "line": b["record"]["raw_literal"],
            "sex": None,
            "logical_date": date(2026, 12, 4),
            "athletes": self.athletes,
        }
        for field in ["published_at", "description_html", "source_url"]:
            modified = copy.deepcopy(item)
            modified[field] += "x"
            with (
                self.subTest(field=field),
                self.assertRaises(adapter.SourceCurationError),
            ):
                adapter.match_source(self.bindings, **{**args, "item": modified})
        with self.assertRaises(adapter.SourceCurationError):
            adapter.match_source(self.bindings, **{**args, "sex": "L"})
        with self.assertRaises(adapter.SourceCurationError):
            adapter.match_source(
                self.bindings, **{**args, "by_status": {item["status_id"]: item}}
            )
        wrong = {
            **self.athletes,
            ("M", "20542"): CanonicalAthlete("20542", "Other Person", "Sweden"),
        }
        with self.assertRaises(adapter.SourceCurationError):
            adapter.match_source(self.bindings, **{**args, "athletes": wrong})

    def test_different_post_or_weekend_has_no_curated_alias(self):
        b = self.bindings[0]
        item = copy.deepcopy(self.items[b["record"]["source_claim"]["status_id"]])
        item["status_id"] = "1"
        self.assertIsNone(
            adapter.match_source(
                self.bindings,
                item=item,
                by_status=self.items,
                line=b["record"]["raw_literal"],
                sex=None,
                logical_date=date(2026, 12, 4),
                athletes=self.athletes,
            )
        )
        self.assertIsNone(
            adapter.match_source(
                self.bindings,
                item=item,
                by_status=self.items,
                line=b["record"]["raw_literal"],
                sex=None,
                logical_date=date(2026, 12, 11),
                athletes=self.athletes,
            )
        )

    def test_namespace_preserved_in_claim_no_other_profile_or_history_permission(self):
        c = self.resolve()
        m = next(x for x in c["candidates"] if x["canonical_athlete_id"] == "3290955")
        identity = m["source_identity_curation"]["identity"]
        self.assertEqual(identity["canonical_athlete_id"], "3290955")
        self.assertEqual(identity["fis_competitor_id"], "265468")
        changed = copy.deepcopy(m)
        changed["source_identity_curation"]["identity"]["fis_competitor_id"] = "19932"
        with self.assertRaises(adapter.SourceCurationError):
            adapter.check_claim(self.bindings, changed)
        changed = copy.deepcopy(m)
        changed["source_identity_curation"]["prediction_history_permission"] = True
        with self.assertRaises(adapter.SourceCurationError):
            adapter.check_claim(self.bindings, changed)


if __name__ == "__main__":
    unittest.main()
