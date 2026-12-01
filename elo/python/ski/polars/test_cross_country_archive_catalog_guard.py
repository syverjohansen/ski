"""Catalog regressions through isolated actual startlist caller declarations.

Acquisition/score helpers are synthetic; success stops after the real resolver.
No network or full startlist pipeline is run.
"""
import ast
import contextlib
import io
import json
import typing
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import startlist_common as common
import test_cross_country_archive_identity as fixtures
from cross_country_archive_identity import REQUIRED_ARCHIVES, prediction_archive, prediction_identity
from cross_country_results_identity import IdentityError

HERE = Path(__file__).resolve().parent
CALLERS = (
    ("startlist-scrape-races.py", "create_race_startlist"),
    ("startlist-scrape-tds.py", "create_tds_startlist"),
    ("startlist-scrape-weekend.py", "create_weekend_startlist"),
)

# Malformed dates reject even when they look future-dated. Real future-only and
# header-only catalogs remain valid and distinct from unknown evidence.
SEMANTIC_INVALID = {
    "duplicate_ID": "ID,ID,Skier,Date,Nation\n77,78,Previously Unseen,2026-03-01,AIN\n",
    "padded_ID_header": "ID,ID ,Skier,Date,Nation\n77,78,Previously Unseen,2026-03-01,AIN\n",
    "duplicate_Date": "ID,Skier,Date,Date,Nation\n77,Previously Unseen,2026-03-01,2027-01-01,AIN\n",
    "duplicate_Skier": "ID,Skier,Skier,Date,Nation\n77,Previously Unseen,Other Person,2026-03-01,AIN\n",
    "duplicate_Nation": "ID,Skier,Date,Nation,Nation\n77,Previously Unseen,2026-03-01,AIN,NOR\n",
    "missing_date": "ID,Skier,Date,Nation\n77,Previously Unseen,,AIN\n",
    "unparseable_date": "ID,Skier,Date,Nation\n77,Previously Unseen,not-a-date,AIN\n",
    "impossible_date": "ID,Skier,Date,Nation\n77,Previously Unseen,2025-99-99,AIN\n",
    "nonleap_date": "ID,Skier,Date,Nation\n77,Previously Unseen,2025-02-29,AIN\n",
    "invalid_future_date": "ID,Skier,Date,Nation\n77,Previously Unseen,2027-02-29,AIN\n",
    "ambiguous_format": "ID,Skier,Date,Nation\n77,Previously Unseen,20260301,AIN\n",
    "date_with_junk": "ID,Skier,Date,Nation\n77,Previously Unseen,2026-03-01junk,AIN\n",
    "future_blank_identity": "ID,Skier,Date,Nation\n,Previously Unseen,2027-01-01,AIN\n",
}


class Athlete(tuple):
    fis_code = "3999000"
    fis_competitor_id = "900"


class AfterResolver(IdentityError):
    """Stop success before unrelated downstream work."""


class ArchiveCatalogGuardTests(unittest.TestCase):
    def setUp(self):
        self.case = fixtures.ArchiveIdentityTests()
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.addCleanup(prediction_archive.cache_clear)
        self.original = {name: (self.case.data / name).read_bytes() for name in REQUIRED_ARCHIVES}
        self.athlete = Athlete(("UNSEEN Previously", "AIN"))
        self.scores = pd.read_csv(self.case.men)

    def catalog(self, mode):
        prediction_archive.cache_clear()
        for name, data in self.original.items():
            (self.case.data / name).write_bytes(data)
        for path in self.case.data.glob("all_*_scrape.csv"):
            path.unlink()
        if mode in {"missing_all", "supplemental_only"}:
            if mode == "supplemental_only":
                (self.case.data / "all_men_scrape.csv").write_bytes(self.original["combined_men_scrape.csv"])
            for name in REQUIRED_ARCHIVES:
                (self.case.data / name).unlink()
        elif mode == "partial":
            (self.case.data / "russia_ladies_scrape.csv").unlink()
        elif mode == "wrong_sex_only":
            for name in REQUIRED_ARCHIVES:
                if "_men_" in name:
                    (self.case.data / name).unlink()
        elif mode == "invalid_header":
            self.case.archive.write_text("Wrong,Header\n")
        elif mode == "invalid_row":
            fixtures.write(self.case.archive, [dict(ID="", Skier="Broken", Date="2026-03-01", Nation="NOR")])
        elif mode == "malformed_row":
            self.case.archive.write_text("ID,Skier,Date,Nation\n77\n")
        elif mode == "malformed_csv":
            self.case.archive.write_text('ID,Skier,Date,Nation\n77,"unterminated\n')
        elif mode in SEMANTIC_INVALID:
            self.case.archive.write_text(SEMANTIC_INVALID[mode])
        elif mode == "complete_leap_day":
            fixtures.write(self.case.archive, [dict(ID="77", Skier="Previously Unseen", Date="2024-02-29", Nation="NOR")])
        elif mode == "complete_cutoff_day":
            fixtures.write(self.case.archive, [dict(ID="77", Skier="Previously Unseen", Date="2026-11-29", Nation="NOR")])
        elif mode == "complete_empty":
            fixtures.write(self.case.archive, [], ["ID", "Skier", "Date", "Nation"])
        elif mode == "complete_future_only":
            fixtures.write(self.case.archive, [dict(ID="77", Skier="Previously Unseen", Date="2027-01-01", Nation="NOR")])
        elif mode != "complete":
            raise AssertionError(mode)

    def resolve(self):
        return prediction_identity(self.athlete, self.scores, "men", self.case.data, "2026-11-29")

    def actual_caller(self, filename, function, expected_id=None):
        node = next(x for x in ast.parse((HERE / filename).read_text()).body
                    if isinstance(x, ast.FunctionDef) and x.name == function)

        def resolve(*args, **kwargs):
            row = prediction_identity(*args, **kwargs)
            if expected_id is not None:
                self.assertEqual(row["ID"], expected_id)
                self.assertEqual(row["Elo"], 1300)
            raise AfterResolver("resolved")

        namespace = {
            **common.__dict__, **vars(typing), "pd": pd, "Path": Path,
            "datetime": datetime, "prediction_identity": resolve,
            "IdentityError": IdentityError,
            "get_additional_skiers": lambda *_: {},
            "get_fis_startlist": lambda *_: [self.athlete],
            "get_fantasy_prices": lambda: {},
            "get_latest_elo_scores": lambda *_: self.scores.copy(),
            "get_nation_quota": lambda *_: 20,
        }
        exec(compile(ast.Module(body=[node], type_ignores=[]), str(HERE / filename), "exec"), namespace)
        args = ("https://example.invalid", str(self.case.men))
        with contextlib.redirect_stdout(io.StringIO()):
            if function == "create_race_startlist":
                race = pd.Series(dict(City="Ruka", Country="Finland", Distance="20", Technique="F", Date="2026-11-29"))
                namespace[function](*args, race, "men", "Prob")
            else:
                namespace[function](*args, "men", "Finland", "Prob")
        self.fail("caller swallowed the identity error or resolver sentinel")

    def test_invalid_catalogs_cannot_create_prediction_or_direct_result_ids(self):
        for mode in ("missing_all", "partial", "wrong_sex_only", "supplemental_only", "invalid_header", "invalid_row", "malformed_row", "malformed_csv"):
            with self.subTest(mode=mode):
                self.catalog(mode)
                with self.assertRaisesRegex(IdentityError, "archive"):
                    self.resolve()
                output = "blocked-" + mode
                with self.assertRaisesRegex(IdentityError, "archive"):
                    self.case.map([self.case.raw], output)
                self.assertFalse((self.case.root / output / "mapped_results.csv").exists())
                self.assertFalse((self.case.root / output / "fis_identity_registry.csv").exists())
                report = json.loads((self.case.root / output / "report.json").read_text())
                self.assertEqual(report["status"], "blocked")
                self.assertIn("archive", report["review_required"][0]["reason"])

    def test_all_three_actual_callers_propagate_catalog_errors(self):
        for mode in ("missing_all", "partial", "wrong_sex_only", "invalid_header", "invalid_row", "malformed_row", "malformed_csv"):
            for filename, function in CALLERS:
                with self.subTest(mode=mode, caller=function):
                    self.catalog(mode)
                    with self.assertRaisesRegex(IdentityError, "archive") as error:
                        self.actual_caller(filename, function)
                    self.assertNotIsInstance(error.exception, AfterResolver)

    def test_complete_catalog_preserves_archive_and_genuine_newcomer_semantics(self):
        for mode, expected, method in (
            ("complete", 77, "archive_unique_name"),
            ("complete_empty", 3999000, "newcomer_fis_identity"),
            ("complete_future_only", 3999000, "newcomer_fis_identity"),
        ):
            with self.subTest(mode=mode):
                self.catalog(mode)
                row = self.resolve()
                self.assertEqual(row["ID"], expected)
                self.assertEqual(row["Elo"], 1300)
                report = self.case.map([self.case.raw], mode)
                self.assertEqual(report["match_methods"], {method: 1})
                self.assertEqual(len(report["archive_sources_sha256"]), 4)
                for filename, function in CALLERS:
                    with self.assertRaises(AfterResolver):
                        self.actual_caller(filename, function, expected)

    def test_known_reviewed_binding_does_not_need_newcomer_catalog(self):
        self.catalog("missing_all")
        fixtures.write(self.case.aliases, [dict(
            sex="M", fis_competitor_id="900", fis_code="3999000",
            fis_name="UNSEEN Previously", canonical_id="10", canonical_name="Existing Racer",
        )])
        self.assertEqual(self.resolve()["ID"], 10)
        self.assertEqual(self.resolve()["Elo"], 1500)
        report = self.case.map([self.case.raw], "known")
        self.assertEqual(report["match_methods"], {"reviewed_alias": 1})

    def test_cached_archive_cannot_hide_removed_or_invalid_catalog(self):
        self.assertEqual(self.resolve()["ID"], 77)
        self.case.archive.unlink()
        with self.assertRaisesRegex(IdentityError, "incomplete"):
            self.resolve()
        self.case.archive.write_bytes(self.original["combined_men_scrape.csv"])
        self.assertEqual(self.resolve()["ID"], 77)
        fixtures.write(self.case.archive, [dict(ID="", Skier="Broken", Date="2026-03-01", Nation="NOR")])
        with self.assertRaisesRegex(IdentityError, "Blank archive identity"):
            self.resolve()

    def test_results_update_uses_same_catalog_guard_before_acquisition(self):
        from cross_country_results_update import build_results_update, ResultsUpdateError
        from test_cross_country_results_update import audit, missing_race
        from datetime import date

        for mode in ("missing_all", "partial", "wrong_sex_only", "invalid_header", "duplicate_ID", "duplicate_Date", "complete"):
            with self.subTest(mode=mode):
                self.catalog(mode)
                with patch("cross_country_results_update.audit_results", return_value=audit(missing_race())), patch("cross_country_results_update.acquire_backfill", side_effect=RuntimeError("acquisition sentinel")) as acquire:
                    expected = RuntimeError if mode == "complete" else ResultsUpdateError
                    message = "acquisition sentinel" if mode == "complete" else "archive"
                    with self.assertRaisesRegex(expected, message):
                        build_results_update(
                            schedule=self.case.data / "races.csv", men_chrono=self.case.men,
                            ladies_chrono=self.case.ladies, aliases=self.case.aliases,
                            as_of=date(2026, 11, 29), archive_root=self.case.data,
                            output_root=self.case.root / ("update-" + mode),
                        )
                    if mode == "complete":
                        acquire.assert_called_once()
                    else:
                        acquire.assert_not_called()

    def test_persisted_binding_does_not_need_newcomer_catalog(self):
        self.catalog("missing_all")
        fixtures.write(self.case.data / "fis_identity_registry.csv", [dict(
            sex="M", fis_competitor_id="900", fis_code="3999000",
            canonical_athlete_id="10",
        )])
        self.assertEqual(self.resolve()["ID"], 10)
        self.assertEqual(self.resolve()["Elo"], 1500)
        report = self.case.map([self.case.raw], "persisted")
        self.assertEqual(report["match_methods"], {"persisted_fis_binding": 1})

    def test_semantic_catalog_errors_reject_prediction_mapping_and_all_callers(self):
        for mode in SEMANTIC_INVALID:
            with self.subTest(mode=mode):
                self.catalog(mode)
                with self.assertRaisesRegex(IdentityError, "archive"):
                    self.resolve()
                with self.assertRaisesRegex(IdentityError, "archive"):
                    self.case.map([self.case.raw], mode)
                self.assertFalse((self.case.root / mode / "mapped_results.csv").exists())
                self.assertFalse((self.case.root / mode / "fis_identity_registry.csv").exists())
                for filename, function in CALLERS:
                    with self.assertRaisesRegex(IdentityError, "archive") as error:
                        self.actual_caller(filename, function)
                    self.assertNotIsInstance(error.exception, AfterResolver)

    def test_real_leap_day_and_exact_cutoff_controls(self):
        for mode, expected in (("complete_leap_day", 77), ("complete_cutoff_day", 3999000)):
            with self.subTest(mode=mode):
                self.catalog(mode)
                self.assertEqual(self.resolve()["ID"], expected)
                self.case.map([self.case.raw], mode)
                for filename, function in CALLERS:
                    # Race caller has explicit Nov29 cutoff; weekend/TDS use
                    # today's date and therefore need a genuinely future row.
                    if mode == "complete_cutoff_day" and function != "create_race_startlist":
                        continue
                    with self.assertRaises(AfterResolver):
                        self.actual_caller(filename, function, expected)

    def test_actual_caller_namespace_is_independent_of_other_test_imports(self):
        self.catalog("missing_all")
        # Full discovery includes tests that replace startlist_common globals.
        # Bind the declaration's exception dependency explicitly in our harness.
        with patch.dict(common.__dict__, {"IdentityError": None}):
            for filename, function in CALLERS:
                with self.assertRaisesRegex(IdentityError, "archive"):
                    self.actual_caller(filename, function)
