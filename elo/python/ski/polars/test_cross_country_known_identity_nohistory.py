"""Known identity is independent of optional prediction history; no real data."""
import csv
import tempfile
import unittest
from pathlib import Path

import pandas as pd
from cross_country_archive_identity import prediction_identity, PredictionIdentityHold
from cross_country_athlete_registry import SEED_FIELDS_WITH_LOCAL_ID
from cross_country_results_identity import IdentityError


class OfficialAthlete(tuple):
    def __new__(cls, page="900001", code="900002"):
        value = super().__new__(cls, ("PROVIDER Fixture", "NOR"))
        value.fis_competitor_id, value.fis_code = page, code
        return value


class KnownIdentityNoHistoryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        row = dict.fromkeys(SEED_FIELDS_WITH_LOCAL_ID, "")
        row.update(Name="Accepted Fixture", Country="Norway", Sex="M", LocalID="42",
                   FIScompetitorID="900001", FIScode="900002", Aliases="[]", **{"A-tier": "0"})
        self.seed = row
        self.write_registry()
        (self.root / "fis_identity_aliases.csv").write_text(
            "sex,fis_competitor_id,fis_code,fis_name,canonical_id,canonical_name,canonical_nation\n")
        self.scores = pd.DataFrame([dict(ID=77, Skier="Other Fixture", Nation="Norway", Elo=1550)])

    def write_registry(self):
        with (self.root / "athlete_registry.csv").open("w", newline="") as handle:
            writer = csv.DictWriter(handle, SEED_FIELDS_WITH_LOCAL_ID)
            writer.writeheader()
            writer.writerow(self.seed)

    def resolve(self, **kwargs):
        return prediction_identity(OfficialAthlete(), self.scores, "men", self.root, "2026-12-20", **kwargs)

    def test_reviewed_local_keeps_identity_and_existing_unrated_features(self):
        original = (self.root / "athlete_registry.csv").read_bytes()
        result = self.resolve()
        self.assertEqual((result["ID"], result["Skier"], result["Nation"]), (42, "Accepted Fixture", "Norway"))
        self.assertEqual(result["identity_match_method"], "persisted_fis_binding_no_history")
        ratings = {k: v for k, v in result.items() if k == "Elo" or k.endswith("_Elo")}
        self.assertEqual(len(ratings), 9)
        self.assertEqual(set(ratings.values()), {1300.0})
        self.assertNotIn("Exp", result)
        self.assertNotIn("Birthday", result)
        self.assertEqual((self.root / "athlete_registry.csv").read_bytes(), original)
        self.assertEqual(len(self.scores), 1)

    def test_existing_accepted_state_is_unchanged(self):
        row = dict(ID=42, Skier="Accepted history name", Nation="Norway", Date="2026-12-01",
                   Season=2027, Race=1, Elo=1555.75)
        self.scores = pd.DataFrame([row])
        self.assertEqual(self.resolve(), row)

    def test_strict_no_unrated_flag_reports_known_missing_history(self):
        with self.assertRaisesRegex(PredictionIdentityHold, "Known prediction identity has no accepted rating history: M/42"):
            self.resolve(allow_unrated=False)

    def test_wrong_native_with_right_code_remains_conflict(self):
        with self.assertRaisesRegex(IdentityError, "Prediction FIS page changed"):
            prediction_identity(OfficialAthlete(page="900099"), self.scores, "men", self.root, "2026-12-20")

    def test_wrong_code_with_right_native_remains_conflict(self):
        with self.assertRaises(IdentityError):
            prediction_identity(OfficialAthlete(code="900099"), self.scores, "men", self.root, "2026-12-20")

    def test_wrong_sex_and_unmapped_native_are_not_known_newcomers(self):
        with self.assertRaises((IdentityError, PredictionIdentityHold)):
            prediction_identity(OfficialAthlete(), self.scores, "ladies", self.root, "2026-12-20", allow_unrated=False)
        with self.assertRaises((IdentityError, PredictionIdentityHold)):
            prediction_identity(OfficialAthlete(page="900098", code="900097"), self.scores, "men", self.root, "2026-12-20", allow_unrated=False)

    def test_provider_only_record_is_not_a_local_actor(self):
        self.seed["LocalID"] = ""
        self.write_registry()
        with self.assertRaises((IdentityError, PredictionIdentityHold)):
            self.resolve(allow_unrated=False)

    def test_missing_metadata_stays_actionable(self):
        self.seed["Country"] = ""
        self.write_registry()
        with self.assertRaises((IdentityError, ValueError)):
            self.resolve()


if __name__ == "__main__":
    unittest.main()
