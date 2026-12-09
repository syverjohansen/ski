import csv
import shutil
import tempfile
import unittest
from pathlib import Path
import pandas as pd
from cross_country_archive_identity import REGISTRY, REQUIRED_ARCHIVES, prediction_identity
from cross_country_results_identity import IdentityError, map_identities
from cross_country_results_elo_replay import STREAMS, PREVIOUS_COLUMNS, replay_results
from cross_country_results_promote import promote_results


def write(path, rows, fields=None):
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fields or list(rows[0]))
        w.writeheader()
        w.writerows(rows)


class ArchiveIdentityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.data = self.root / "data"
        self.data.mkdir()
        self.men = self.data / "men_chrono.csv"
        self.ladies = self.data / "ladies_chrono.csv"
        base = dict(
            Date="2026-05-01",
            City="Summer",
            Country="Break",
            Sex="M",
            Distance="0",
            Event="Offseason",
            MS="0",
            Technique="",
            Place="0",
            Skier="Existing Racer",
            Nation="Norway",
            ID="10",
            Season="2026",
            Race="0",
            Birthday="2000-02-03",
            Age="26",
            Exp="10",
            **{c: "1500" for c in [*STREAMS, *PREVIOUS_COLUMNS.values()]},
        )
        write(self.men, [base])
        write(self.ladies, [], list(base))
        self.aliases = self.data / "fis_identity_aliases.csv"
        write(
            self.aliases,
            [],
            [
                "sex",
                "fis_competitor_id",
                "fis_code",
                "fis_name",
                "canonical_id",
                "canonical_name",
            ],
        )
        self.archive = self.data / "combined_men_scrape.csv"
        write(
            self.archive,
            [
                dict(
                    ID="77",
                    Skier="Previously Unseen",
                    Nation="Russia",
                    Date="2026-03-01",
                    Birthday="2001-05-02",
                )
            ],
        )
        for name in REQUIRED_ARCHIVES:
            path = self.data / name
            if not path.exists():
                write(path, [], ["ID", "Skier", "Date", "Nation", "Birthday"])
        self.raw = dict(
            date="2026-11-29",
            sex="M",
            fis_competitor_id="900",
            fis_code="3999000",
            name="UNSEEN Previously",
            nation="AIN",
            season="2027",
            race="1",
            city="Ruka",
            country="Finland",
            distance="20",
            technique="F",
            mass_start="1",
            championship="0",
            place="1",
        )

    def map(self, rows, name="identity"):
        path = self.data / f"{name}-raw.csv"
        write(path, rows)
        return map_identities(
            results=path,
            men_chrono=self.men,
            ladies_chrono=self.ladies,
            aliases_path=self.aliases,
            archive_root=self.data,
            output_dir=self.root / name,
        )

    def test_unseen_archive_identity_replays_and_persists_across_name_change(self):
        report = self.map([self.raw, dict(self.raw, date="2026-11-30", race="2")])
        self.assertEqual(report["match_methods"], {"archive_unique_name": 2})
        mapped = self.root / "identity/mapped_results.csv"
        before = self.men.read_bytes()
        replay_results(
            mapped_results=mapped,
            men_chrono=self.men,
            ladies_chrono=self.ladies,
            output_dir=self.root / "replay",
        )
        promote_results(
            men_chrono=self.men,
            ladies_chrono=self.ladies,
            men_rows=self.root / "replay/men_elo_rows.csv",
            ladies_rows=self.root / "replay/ladies_elo_rows.csv",
            expected_season=2027,
            mapped_results=mapped,
            output_dir=self.root / "promotion",
        )
        self.assertEqual(self.men.read_bytes(), before)
        with (self.root / "promotion/men_chrono.csv").open() as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(rows[-1]["ID"], "77")
        self.assertEqual(rows[-1]["Birthday"], "2001-05-02")
        self.assertEqual(rows[-1]["Nation"], "AIN")
        self.assertEqual(float(rows[-2]["Pelo"]), 1300)
        shutil.copyfile(self.root / "promotion/men_chrono.csv", self.men)
        shutil.copyfile(self.root / "identity" / REGISTRY, self.data / REGISTRY)
        report = self.map(
            [dict(self.raw, date="2026-12-01", race="3", name="CHANGED Completely")],
            "return",
        )
        self.assertEqual(report["match_methods"], {"persisted_fis_binding": 1})
        with (self.root / "return" / REGISTRY).open() as f:
            binding = next(csv.DictReader(f))
        self.assertEqual(binding["binding_method"], "archive_unique_name")
        self.assertIn("combined_men_scrape.csv", binding["binding_evidence"])

        class Athlete(tuple):
            pass

        athlete = Athlete(("CHANGED Completely", "AIN"))
        athlete.fis_code = "3999000"
        athlete.fis_competitor_id = "900"
        result = prediction_identity(
            athlete,
            pd.read_csv(self.men).drop_duplicates("ID", keep="last"),
            "men",
            self.data,
            "2026-12-01",
        )
        self.assertEqual(int(result["ID"]), 77)

    def test_ambiguous_archive_blocks_and_does_not_emit_registry(self):
        with self.archive.open() as f:
            row = next(csv.DictReader(f))
        write(self.archive, [row, dict(row, ID="78")])
        with self.assertRaisesRegex(IdentityError, "ambiguous"):
            self.map([self.raw])
        self.assertFalse((self.root / "identity" / REGISTRY).exists())
        self.assertFalse((self.root / "identity/mapped_results.csv").exists())

    def test_future_archive_rows_cannot_match_and_newcomer_keeps_fis_code(self):
        with self.archive.open() as f:
            row = next(csv.DictReader(f))
        write(self.archive, [dict(row, Date="2027-01-01")])
        report = self.map([self.raw])
        self.assertEqual(report["match_methods"], {"newcomer_fis_identity": 1})
        with (self.root / "identity/mapped_results.csv").open() as f:
            row = next(csv.DictReader(f))
        self.assertEqual(row["canonical_athlete_id"], "3999000")

    def test_russian_only_archive_and_nation_change_are_searched(self):
        shutil.copyfile(self.archive, self.data / "russia_men_scrape.csv")
        write(self.archive, [], ["ID", "Skier", "Date", "Nation", "Birthday"])
        report = self.map([self.raw])
        self.assertEqual(report["match_methods"], {"archive_unique_name": 1})

    def test_prediction_retains_archive_id_without_world_cup_rating_history(self):
        row = prediction_identity(
            ("UNSEEN Previously", "AIN"),
            pd.read_csv(self.men),
            "men",
            self.data,
            "2026-11-29",
        )
        self.assertEqual(row["ID"], 77)
        self.assertEqual(row["Elo"], 1300)

    def test_likely_spelling_duplicate_is_quarantined_instead_of_new_id(self):
        with self.assertRaisesRegex(IdentityError, "Possible archive duplicate"):
            self.map([dict(self.raw, name="UNSEEN Previousli")])
        self.assertFalse((self.root / "identity/mapped_results.csv").exists())

    def test_persisted_fis_page_cannot_switch_codes(self):
        self.map([self.raw])
        shutil.copyfile(self.root / "identity" / REGISTRY, self.data / REGISTRY)
        with self.assertRaisesRegex(IdentityError, "changed code"):
            self.map([dict(self.raw, fis_code="3999001")], "conflict")

    def test_archive_identity_preserves_id_but_recorded_debut_starts_at_1300(self):
        self.map([self.raw])
        ledger = self.data / "ledger.csv"
        write(
            ledger,
            [
                dict(
                    date="2026-11-28",
                    season="2027",
                    sex="M",
                    prediction_athlete_id="fis:900",
                    fis_competitor_id="900",
                    fis_code="3999000",
                    **{c: "1440" for c in STREAMS},
                )
            ],
        )
        ledger_before = ledger.read_bytes()
        replay_results(
            mapped_results=self.root / "identity/mapped_results.csv",
            men_chrono=self.men,
            ladies_chrono=self.ladies,
            prediction_ledger=ledger,
            output_dir=self.root / "replay",
        )
        with (self.root / "replay/men_elo_rows.csv").open() as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(rows[0]["ID"], "77")
        for previous in PREVIOUS_COLUMNS.values():
            self.assertEqual(float(rows[0][previous]), 1300)
        self.assertEqual(ledger.read_bytes(), ledger_before)

    def test_fis_startlist_retains_source_ids_for_the_shared_resolver(self):
        from unittest.mock import patch, Mock
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "xc_archive_startlist_parser",
            Path(__file__).with_name("startlist_common.py"),
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        html = '<a class="table-row" href="athlete-biography.html?competitorid=900"><div class="athlete-name">UNSEEN Previously</div><div class="country country_flag"><span class="country__name-short">AIN</span></div><div class="justify-right gray pr-1">3999000</div></a>'
        with patch.object(module.requests, "get", return_value=Mock(text=html)):
            athlete = module.get_fis_startlist("https://example.test/startlist")[0]
        self.assertEqual(tuple(athlete), ("UNSEEN Previously", "AIN"))
        self.assertEqual(athlete.fis_competitor_id, "900")
        self.assertEqual(athlete.fis_code, "3999000")

    def test_conflicting_birthdate_blocks_mapping(self):
        with self.assertRaisesRegex(IdentityError, "birthdate conflict"):
            self.map([dict(self.raw, birthday="2002-05-02")])
