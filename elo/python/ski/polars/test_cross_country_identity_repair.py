from pathlib import Path
import tempfile
import unittest

from cross_country_identity_repair import repair, read, write
from cross_country_results_elo_replay import STREAMS, PREVIOUS_COLUMNS, EloReplayError


class IdentityRepairTests(unittest.TestCase):
    def test_replays_duplicate_from_history_and_preserves_real_debut_seed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "sources"
            source.mkdir()
            base = dict(
                Date="2026-05-01",
                City="Ruka",
                Country="Finland",
                Sex="M",
                Distance="10",
                Event="Offseason",
                MS="0",
                Technique="C",
                Place="1",
                Skier="Historical Athlete",
                Nation="Norway",
                ID="100",
                Season="2026",
                Race="0",
                Birthday="1990-01-01",
                Age="36",
                Exp="20",
                **{field: "1600" for field in [*STREAMS, *PREVIOUS_COLUMNS.values()]},
            )
            duplicate = dict(
                base,
                Date="2026-11-27",
                Event="World Cup",
                Season="2027",
                Race="1",
                ID="3999999",
                Skier="Renamed Athlete",
                Exp="1",
                **{field: "1300" for field in [*STREAMS, *PREVIOUS_COLUMNS.values()]},
            )
            debut = dict(
                duplicate,
                ID="3888888",
                Skier="Real Debut",
                Place="2",
                **{field: "1440" for field in [*STREAMS, *PREVIOUS_COLUMNS.values()]},
            )
            men, ladies, aliases = [
                source / name for name in ["men.csv", "ladies.csv", "aliases.csv"]
            ]
            write(men, list(base), [base, duplicate, debut])
            write(ladies, list(base), [])
            alias = dict(
                sex="M",
                fis_competitor_id="999",
                fis_code="3999999",
                fis_name="Renamed Athlete",
                canonical_id="100",
                canonical_name="Historical Athlete",
            )
            write(aliases, list(alias), [alias])
            original = men.read_bytes()
            report = repair(
                men=men,
                ladies=ladies,
                aliases=aliases,
                season=2027,
                output=root / "output",
            )
            _, rows = read(root / "output/men_chrono.csv")
            self.assertEqual(rows[0], base)
            by_id = {r["ID"]: r for r in rows if r["Season"] == "2027"}
            self.assertEqual(set(by_id), {"100", "3888888"})
            self.assertAlmostEqual(float(by_id["100"]["Pelo"]), 1555)
            self.assertAlmostEqual(float(by_id["3888888"]["Pelo"]), 1440)
            self.assertEqual(by_id["100"]["Exp"], "21")
            self.assertEqual(men.read_bytes(), original)
            self.assertTrue(report["prior_seasons_preserved"])
            accepted = root / "output/men_chrono.csv"
            accepted_ladies = root / "output/ladies_chrono.csv"
            replacement = [
                dict(
                    date="2026-11-27",
                    city="Ruka",
                    country="Finland",
                    sex="M",
                    season="2027",
                    race="1",
                    distance="10",
                    technique="C",
                    mass_start="0",
                    championship="0",
                    place=str(3 - int(row["Place"])),
                    canonical_athlete_id=row["ID"],
                    canonical_name=row["Skier"],
                    canonical_nation=row["Nation"],
                    source_url="https://example.test/final",
                )
                for row in by_id.values()
            ]
            replacement_path = root / "replacement.csv"
            write(replacement_path, list(replacement[0]), replacement)
            original_accepted = accepted.read_bytes()
            corrected_report = repair(
                men=accepted,
                ladies=accepted_ladies,
                aliases=aliases,
                season=2027,
                output=root / "corrected",
                replacement_results=replacement_path,
            )
            _, corrected = read(root / "corrected/men_chrono.csv")
            corrected_by_id = {r["ID"]: r for r in corrected if r["Season"] == "2027"}
            self.assertEqual(corrected[0], base)
            self.assertEqual(corrected_by_id["100"]["Place"], "2")
            self.assertEqual(corrected_by_id["3888888"]["Place"], "1")
            self.assertEqual(
                corrected_by_id["3888888"]["Pelo"], by_id["3888888"]["Pelo"]
            )
            self.assertLess(
                float(corrected_by_id["100"]["Elo"]), float(by_id["100"]["Elo"])
            )
            self.assertEqual(accepted.read_bytes(), original_accepted)
            self.assertEqual(corrected_report["replaced_races"], [["M", 1]])
            self.assertEqual(corrected_report["repaired_identities"], [])
            for field, bad in (
                ("canonical_athlete_id", "999999"),
                ("race", "2"),
                ("date", "2026-11-28"),
                ("championship", "1"),
            ):
                invalid = [dict(row, **{field: bad}) for row in replacement]
                write(replacement_path, list(invalid[0]), invalid)
                with self.assertRaises((ValueError, EloReplayError)):
                    repair(
                        men=accepted,
                        ladies=accepted_ladies,
                        aliases=aliases,
                        season=2027,
                        output=root / f"invalid-{field}",
                        replacement_results=replacement_path,
                    )
