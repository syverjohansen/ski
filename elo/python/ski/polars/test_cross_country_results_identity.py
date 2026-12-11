import csv
import json
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from cross_country_results_identity import (
    IdentityError,
    load_aliases,
    load_history,
    map_identities,
    normalized_name,
)

HERE = Path(__file__).resolve().parent


def write_csv(path: Path, fields: list[str], rows: list[dict[str, object]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


class CrossCountryResultsIdentityTests(unittest.TestCase):
    def test_normalization_handles_name_order_and_nordic_transliteration(self) -> None:
        canonical = normalized_name("Johannes Høsflot Klæbo")
        self.assertEqual(canonical, normalized_name("KLAEBO Johannes Hoesflot"))
        self.assertEqual(normalized_name("Frida Karlsson"), ("frida", "karlsson"))

    def test_real_histories_load_as_canonical_identity_sources(self) -> None:
        data = HERE / "excel365"
        athletes, name_index, _ = load_history(
            data / "men_chrono.csv", data / "ladies_chrono.csv"
        )
        self.assertGreater(len(athletes), 8_000)
        self.assertEqual(
            name_index[("M", normalized_name("KLAEBO Johannes Hoesflot"))],
            {"5164"},
        )

    def test_reviewed_fis_aliases_resolve_to_real_history(self) -> None:
        data = HERE / "excel365"
        athletes, _, names_by_id = load_history(
            data / "men_chrono.csv", data / "ladies_chrono.csv"
        )
        aliases = load_aliases(
            data / "fis_identity_aliases.csv", athletes, names_by_id
        )
        self.assertGreaterEqual(len(aliases), 7)
        self.assertEqual(aliases[("L", "3515321")].canonical_id, "6639")
        self.assertEqual(aliases[("L", "3045109")].canonical_id, "10268")
        self.assertEqual(aliases[("L", "3486010")].canonical_id, "571")
        self.assertEqual(aliases[("L", "3105214")].canonical_id, "1676")
        self.assertEqual(aliases[("M", "3270010")].canonical_id, "5553")
        self.assertEqual(aliases[("L", "3426626")].canonical_id, "3207")

    def test_maps_unique_name_and_reviewed_alias(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"
            sources.mkdir()
            men = sources / "men.csv"
            ladies = sources / "ladies.csv"
            results = sources / "results.csv"
            aliases = sources / "aliases.csv"
            history_fields = ["Date", "ID", "Skier", "Nation"]
            write_csv(
                men,
                history_fields,
                [
                    {
                        "Date": "2026-05-01",
                        "ID": 5164,
                        "Skier": "Johannes Høsflot Klæbo",
                        "Nation": "Norway",
                    },
                    {
                        "Date": "2026-05-01",
                        "ID": 1470,
                        "Skier": "Iivo Niskanen",
                        "Nation": "Finland",
                    },
                ],
            )
            write_csv(ladies, history_fields, [])
            result_fields = [
                "date",
                "sex",
                "fis_competitor_id",
                "fis_code",
                "name",
                "nation",
            ]
            write_csv(
                results,
                result_fields,
                [
                    {
                        "date": "2026-11-27",
                        "sex": "M",
                        "fis_competitor_id": 1002,
                        "fis_code": 3420011,
                        "name": "KLAEBO Johannes Hoesflot",
                        "nation": "NOR",
                    },
                    {
                        "date": "2026-11-27",
                        "sex": "M",
                        "fis_competitor_id": 9001,
                        "fis_code": 3100010,
                        "name": "NISKANEN Iivo CURRENT",
                        "nation": "FIN",
                    },
                ],
            )
            alias_fields = [
                "sex",
                "fis_competitor_id",
                "fis_code",
                "fis_name",
                "canonical_id",
                "canonical_name",
            ]
            write_csv(
                aliases,
                alias_fields,
                [
                    {
                        "sex": "M",
                        "fis_competitor_id": 1001,
                        "fis_code": 3100010,
                        "fis_name": "NISKANEN Iivo M",
                        "canonical_id": 1470,
                        "canonical_name": "Iivo Niskanen",
                    }
                ],
            )

            report = map_identities(
                results=results,
                men_chrono=men,
                ladies_chrono=ladies,
                aliases_path=aliases,
                output_dir=root / "output",
            )

            self.assertEqual(report["result_rows"], 2)
            self.assertEqual(
                report["match_methods"],
                {"reviewed_alias": 1, "unique_normalized_name": 1},
            )
            with (root / "output" / "mapped_results.csv").open(
                newline="", encoding="utf-8"
            ) as handle:
                mapped = list(csv.DictReader(handle))
            self.assertEqual(
                [row["canonical_athlete_id"] for row in mapped], ["5164", "1470"]
            )

    def test_reference_history_bridges_first_individual_start(self) -> None:
        data = HERE / "excel365"
        relay = HERE / "relay/excel365"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"
            sources.mkdir()
            results = sources / "results.csv"
            write_csv(
                results,
                ["date", "sex", "fis_competitor_id", "fis_code", "name", "nation"],
                [{
                    "date": "2026-11-27",
                    "sex": "L",
                    "fis_competitor_id": "225533",
                    "fis_code": "3695095",
                    "name": "KOVALOVA Daryna",
                    "nation": "UKR",
                }],
            )
            # Exercise the reference-history fallback independently of the
            # unified registry, which may already contain this reviewed athlete.
            with patch("cross_country_results_identity.read_registry", return_value=[]):
                report = map_identities(
                    results=results,
                    men_chrono=data / "men_chrono.csv",
                    ladies_chrono=data / "ladies_chrono.csv",
                    aliases_path=data / "fis_identity_aliases.csv",
                    men_reference_history=relay / "men_chrono.csv",
                    ladies_reference_history=relay / "ladies_chrono.csv",
                    output_dir=root / "output",
                )

            self.assertEqual(report["match_methods"], {"unique_normalized_name": 1})
            with (root / "output/mapped_results.csv").open(
                newline="", encoding="utf-8"
            ) as handle:
                mapped = next(csv.DictReader(handle))
            self.assertEqual(mapped["canonical_athlete_id"], "6304")
            self.assertEqual(mapped["canonical_name"], "Daryna Kovalova")

    def test_newcomer_gets_stable_fis_identity_but_ambiguity_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"
            sources.mkdir()
            fields = ["Date", "ID", "Skier", "Nation"]
            write_csv(
                sources / "men.csv",
                fields,
                [
                    {"Date": "2026-01-01", "ID": 1, "Skier": "Same Name", "Nation": "A"},
                    {"Date": "2026-01-01", "ID": 2, "Skier": "Same Name", "Nation": "B"},
                ],
            )
            write_csv(sources / "ladies.csv", fields, [])
            result_fields = [
                "sex",
                "fis_competitor_id",
                "fis_code",
                "name",
                "nation",
            ]
            alias_fields = [
                "sex",
                "fis_competitor_id",
                "fis_code",
                "fis_name",
                "canonical_id",
                "canonical_name",
            ]
            write_csv(sources / "aliases.csv", alias_fields, [])
            write_csv(
                sources / "results.csv",
                result_fields,
                [{
                    "sex": "M", "fis_competitor_id": 9,
                    "fis_code": 3999999, "name": "Unknown Athlete", "nation": "NOR",
                }],
            )
            report = map_identities(
                results=sources / "results.csv",
                men_chrono=sources / "men.csv",
                ladies_chrono=sources / "ladies.csv",
                aliases_path=sources / "aliases.csv",
                output_dir=root / "output-newcomer",
            )
            self.assertEqual(report["match_methods"], {"newcomer_fis_identity": 1})
            self.assertEqual(report["review_required"][0]["fis_code"], "3999999")
            self.assertEqual(report["review_required"][0]["status"], "provisional_newcomer")
            with (root / "output-newcomer/mapped_results.csv").open(
                newline="", encoding="utf-8"
            ) as handle:
                newcomer = next(csv.DictReader(handle))
            self.assertEqual(newcomer["canonical_athlete_id"], "3999999")
            self.assertEqual(newcomer["canonical_nation"], "Norway")

            write_csv(
                sources / "results.csv",
                result_fields,
                [{
                    "sex": "M", "fis_competitor_id": 9,
                    "fis_code": 3999999, "name": "Same Name", "nation": "NOR",
                }],
            )
            with self.assertRaisesRegex(IdentityError, "ambiguous identity"):
                map_identities(
                    results=sources / "results.csv",
                    men_chrono=sources / "men.csv",
                    ladies_chrono=sources / "ladies.csv",
                    aliases_path=sources / "aliases.csv",
                    output_dir=root / "output-ambiguous",
                )

            evidence = json.loads((root / "output-ambiguous/report.json").read_text())
            self.assertEqual(evidence["unresolved_rows"], 1)
            self.assertEqual(evidence["review_required"][0]["fis_name"], "Same Name")
            self.assertFalse((root / "output-ambiguous/mapped_results.csv").exists())

    def test_newcomer_nation_code_uses_accepted_history_name(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"
            sources.mkdir()
            write_csv(sources / "men.csv", ["Date", "ID", "Skier", "Nation"], [])
            write_csv(sources / "ladies.csv", ["Date", "ID", "Skier", "Nation"], [])
            write_csv(
                sources / "results.csv",
                ["sex", "fis_competitor_id", "fis_code", "name", "nation"],
                [{
                    "sex": "M", "fis_competitor_id": 3270010,
                    "fis_code": 3270010, "name": "Irish Newcomer", "nation": "IRL",
                }],
            )
            write_csv(
                sources / "aliases.csv",
                ["sex", "fis_competitor_id", "fis_code", "fis_name", "canonical_id", "canonical_name"],
                [],
            )
            map_identities(
                results=sources / "results.csv",
                men_chrono=sources / "men.csv",
                ladies_chrono=sources / "ladies.csv",
                aliases_path=sources / "aliases.csv",
                output_dir=root / "output",
            )
            with (root / "output/mapped_results.csv").open(
                newline="", encoding="utf-8"
            ) as handle:
                newcomer = next(csv.DictReader(handle))
            self.assertEqual(newcomer["canonical_nation"], "Ireland")

    def test_prediction_ledger_resolves_newcomer_by_fis_id_not_name(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"
            sources.mkdir()
            fields = ["Date", "ID", "Skier", "Nation"]
            write_csv(sources / "men.csv", fields, [])
            write_csv(sources / "ladies.csv", fields, [])
            write_csv(
                sources / "results.csv",
                ["date", "sex", "fis_competitor_id", "fis_code", "name", "nation"],
                [{
                    "date": "2026-11-27", "sex": "L", "fis_competitor_id": 888,
                    "fis_code": 3550888, "name": "NEW SURNAME Athlete", "nation": "SWE",
                }],
            )
            write_csv(
                sources / "ledger.csv",
                ["sex", "prediction_athlete_id", "fis_competitor_id", "fis_code"],
                [{
                    "sex": "L", "prediction_athlete_id": "fis:888",
                    "fis_competitor_id": 888, "fis_code": 3550888,
                }],
            )
            write_csv(
                sources / "aliases.csv",
                ["sex", "fis_competitor_id", "fis_code", "fis_name", "canonical_id", "canonical_name"],
                [],
            )
            report = map_identities(
                results=sources / "results.csv",
                men_chrono=sources / "men.csv",
                ladies_chrono=sources / "ladies.csv",
                aliases_path=sources / "aliases.csv",
                prediction_ledger=sources / "ledger.csv",
                output_dir=root / "output",
            )
            self.assertEqual(
                report["match_methods"], {"prediction_ledger_fis_identity": 1}
            )


if __name__ == "__main__":
    unittest.main()
