import csv
import tempfile
import unittest
from pathlib import Path

from alpine_results_elo_replay import PREVIOUS_COLUMNS, STREAMS
from alpine_results_promote import PromotionError, build_promoted_history


def write_csv(path: Path, fields: list[str], rows: list[dict[str, object]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


class AlpineResultsPromoteTest(unittest.TestCase):
    def setUp(self) -> None:
        self.fields = [
            *STREAMS,
            "Date",
            "City",
            "Country",
            "Sex",
            "Distance",
            "Event",
            "MS",
            "Technique",
            "Place",
            "Skier",
            "Nation",
            "ID",
            "Season",
            "Race",
            "Birthday",
            "Age",
            "Exp",
            *PREVIOUS_COLUMNS.values(),
        ]

    def row(self, **overrides: object) -> dict[str, object]:
        row: dict[str, object] = {
            "Date": "2026-05-01",
            "City": "Summer",
            "Country": "Break",
            "Sex": "L",
            "Distance": "0",
            "Event": "Offseason",
            "MS": 0,
            "Technique": "",
            "Place": 0,
            "Skier": "One Athlete",
            "Nation": "Norway",
            "ID": 1,
            "Season": 2026,
            "Race": 0,
            "Birthday": "2000-01-01T00:00:00",
            "Age": 26,
            "Exp": 10,
        }
        row.update({column: 1400 for column in [*STREAMS, *PREVIOUS_COLUMNS.values()]})
        row.update(overrides)
        return row

    def test_canonical_event_cannot_be_duplicated_by_date_label_or_name(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            existing = self.row(
                Date="2026-11-14",
                City="Levi",
                Distance="Slalom",
                Season=2027,
                Race=2,
                Event="World Cup",
                Place=1,
            )
            write_csv(root / "source.csv", self.fields, [self.row(), existing])
            for changes in (
                {"Date": "2026-11-15"},
                {"Event": "Olympic Games"},
                {"Skier": "ATHLETE One"},
                {"Date": "2026-11-15", "Event": "Olympic Winter Games"},
            ):
                write_csv(root / "rows.csv", self.fields, [dict(existing, **changes)])
                with (
                    self.subTest(changes=changes),
                    self.assertRaisesRegex(PromotionError, "duplicate promoted result"),
                ):
                    build_promoted_history(
                        source=root / "source.csv",
                        increments=root / "rows.csv",
                        output=root / "candidate.csv",
                        sex="L",
                        expected_season=2027,
                    )
                self.assertFalse((root / "candidate.csv").exists())
            # The same invariant applies to two incoming rows, even when their
            # dates and Event wording disagree.
            write_csv(root / "source.csv", self.fields, [self.row()])
            write_csv(
                root / "rows.csv",
                self.fields,
                [existing, dict(existing, Date="2026-11-15")],
            )
            with self.assertRaisesRegex(PromotionError, "duplicate promoted result"):
                build_promoted_history(
                    source=root / "source.csv",
                    increments=root / "rows.csv",
                    output=root / "candidate.csv",
                    sex="L",
                    expected_season=2027,
                )

    def test_new_athlete_must_match_accepted_event_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            existing = self.row(
                Date="2026-11-14", City="Levi", Country="Finland",
                Distance="Slalom", Season=2027, Race=2,
                Event="World Cup", Place=1,
            )
            write_csv(root / "source.csv", self.fields, [self.row(), existing])
            original = (root / "source.csv").read_bytes()
            for changes in (
                {"Date": "2026-11-15"}, {"City": "Wrong venue"},
                {"Country": "Wrong country"}, {"Distance": "Downhill"},
            ):
                write_csv(root / "rows.csv", self.fields, [dict(existing, ID=999, **changes)])
                with self.subTest(changes=changes), self.assertRaisesRegex(
                    PromotionError, "inconsistent promoted event metadata"
                ):
                    build_promoted_history(
                        source=root / "source.csv", increments=root / "rows.csv",
                        output=root / "candidate.csv", sex="L", expected_season=2027,
                    )
                self.assertFalse((root / "candidate.csv").exists())
            # A different athlete with matching metadata is a legitimate append.
            write_csv(root / "rows.csv", self.fields, [dict(existing, ID=999)])
            result = build_promoted_history(
                source=root / "source.csv", increments=root / "rows.csv",
                output=root / "candidate.csv", sex="L", expected_season=2027,
            )
            self.assertEqual(result["appended_rows"], 1)
            self.assertEqual((root / "source.csv").read_bytes(), original)

    def test_unrelated_accepted_olympic_aliases_survive_and_tied_new_athletes_are_allowed(
        self,
    ):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            old = self.row(
                Date="2026-02-08",
                City="Cortina d'Ampezzo",
                Distance="Downhill",
                Race=26,
                Event="Olympic Games",
                Place=1,
            )
            write_csv(
                root / "source.csv",
                self.fields,
                [old, dict(old, Event="Olympic Winter Games"), self.row()],
            )
            original = (root / "source.csv").read_bytes()
            new = self.row(
                Date="2026-11-14",
                City="Levi",
                Distance="Slalom",
                Season=2027,
                Race=2,
                Event="World Cup",
                Place=1,
            )
            write_csv(
                root / "rows.csv",
                self.fields,
                [new, dict(new, ID=2, Skier="Another Athlete")],
            )
            report = build_promoted_history(
                source=root / "source.csv",
                increments=root / "rows.csv",
                output=root / "candidate.csv",
                sex="L",
                expected_season=2027,
            )
            self.assertEqual(report["appended_rows"], 2)
            self.assertEqual((root / "source.csv").read_bytes(), original)
            # Neither historical duplicate is dropped or rewritten.
            self.assertEqual(
                (root / "candidate.csv").read_bytes().splitlines()[1:3],
                original.splitlines()[1:3],
            )

    def test_candidate_race_has_one_metadata_shape_but_distinct_races_can_share_a_day(
        self,
    ):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_csv(root / "source.csv", self.fields, [self.row()])
            new = self.row(
                Date="2026-11-14",
                City="Levi",
                Distance="Slalom",
                Season=2027,
                Race=2,
                Event="World Cup",
                Place=1,
            )
            write_csv(
                root / "rows.csv",
                self.fields,
                [new, dict(new, ID=2, Date="2026-11-15")],
            )
            with self.assertRaisesRegex(PromotionError, "inconsistent promoted event"):
                build_promoted_history(
                    source=root / "source.csv",
                    increments=root / "rows.csv",
                    output=root / "candidate.csv",
                    sex="L",
                    expected_season=2027,
                )
            # A date/venue/discipline key would incorrectly reject doubleheaders.
            write_csv(root / "rows.csv", self.fields, [new, dict(new, Race=3)])
            report = build_promoted_history(
                source=root / "source.csv",
                increments=root / "rows.csv",
                output=root / "candidate.csv",
                sex="L",
                expected_season=2027,
            )
            self.assertEqual(report["appended_rows"], 2)

    def test_rolls_over_and_appends_without_rewriting_unchanged_line(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.csv"
            increments = root / "increments.csv"
            output = root / "candidate.csv"
            regular = self.row(
                Date="2026-03-01", Event="World Cup", Distance="Slalom", Race=40
            )
            offseason = self.row()
            incoming = self.row(
                Date="2026-10-24",
                City="Soelden",
                Country="Austria",
                Distance="Giant Slalom",
                Event="World Cup",
                Place=1,
                Season=2027,
                Race=1,
                Elo=1387.5,
                Pelo=1385.0,
            )
            write_csv(source, self.fields, [regular, offseason])
            original_regular_line = source.read_text(encoding="utf-8").splitlines(True)[
                1
            ]
            write_csv(increments, self.fields, [incoming])
            report = build_promoted_history(
                source=source,
                increments=increments,
                output=output,
                sex="L",
                expected_season=2027,
            )
            lines = output.read_text(encoding="utf-8").splitlines(True)
            self.assertEqual(lines[1], original_regular_line)
            with output.open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 3)
            self.assertAlmostEqual(float(rows[1]["Elo"]), 1385.0)
            self.assertEqual(rows[2]["Season"], "2027")
            self.assertEqual(report["appended_rows"], 1)
            self.assertEqual(report["rollover_rows"], 1)

    def test_rejects_duplicate_result(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.csv"
            increments = root / "increments.csv"
            offseason = self.row()
            existing = self.row(
                Date="2026-10-24",
                Event="World Cup",
                Distance="Giant Slalom",
                Season=2027,
                Race=1,
                Place=1,
            )
            write_csv(source, self.fields, [offseason, existing])
            write_csv(increments, self.fields, [existing])
            with self.assertRaisesRegex(PromotionError, "duplicate promoted result"):
                build_promoted_history(
                    source=source,
                    increments=increments,
                    output=root / "candidate.csv",
                    sex="L",
                    expected_season=2027,
                )

    def test_empty_other_sex_increment_preserves_history_byte_for_byte(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.csv"
            increments = root / "increments.csv"
            output = root / "candidate.csv"
            write_csv(source, self.fields, [self.row(Sex="M")])
            write_csv(increments, self.fields, [])

            report = build_promoted_history(
                source=source,
                increments=increments,
                output=output,
                sex="M",
                expected_season=2027,
            )

            self.assertEqual(output.read_bytes(), source.read_bytes())
            self.assertEqual(report["appended_rows"], 0)
            self.assertEqual(report["rollover_rows"], 0)
            self.assertEqual(report["rollover_values"], 0)
            self.assertEqual(report["output_sha256"], report["source_sha256"])


if __name__ == "__main__":
    unittest.main()
