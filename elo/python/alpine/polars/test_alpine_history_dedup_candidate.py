import csv
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from alpine_history_dedup_candidate import RepairError, build_candidate


class CandidateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.fields = [
            "Sex",
            "Season",
            "Race",
            "Date",
            "City",
            "Country",
            "Distance",
            "ID",
            "Event",
            "Skier",
            "Place",
            "Elo",
            "Pelo",
            "Slalom_Elo",
            "Birthday",
            "Age",
            "Exp",
        ]
        self.row = dict(
            zip(
                self.fields,
                [
                    "M",
                    "2026",
                    "29",
                    "2026-02-07",
                    "Bormio",
                    "Italy",
                    "Downhill",
                    "1",
                    "Olympic Winter Games",
                    "A Racer",
                    "1",
                    "1400",
                    "1300",
                    "",
                    "2000-01-01",
                    "26",
                    "3",
                ],
            )
        )

        # Exercise every actual chronology rating column, including empty values.
        for stream in [
            "Elo",
            "Downhill_Elo",
            "Super G_Elo",
            "Giant Slalom_Elo",
            "Slalom_Elo",
            "Combined_Elo",
            "Tech_Elo",
            "Speed_Elo",
        ]:
            for column in (
                stream,
                "Pelo" if stream == "Elo" else stream.replace("_Elo", "_Pelo"),
            ):
                if column not in self.fields:
                    self.fields.append(column)
                    self.row[column] = "1400" if column.endswith("Elo") else "1300"

    def run_candidate(self, rows, name="candidate", pairs=1, name_equivalences=None):
        path = self.root / "source.csv"
        with path.open("w", newline="") as handle:
            w = csv.DictWriter(handle, self.fields)
            w.writeheader()
            w.writerows(rows)
        mapping = {
            "source_revision": "test",
            "source_sha256": {"M": hashlib.sha256(path.read_bytes()).hexdigest()},
            "event_aliases": ["Olympic Games", "Olympic Winter Games"],
            "canonical_event": "Olympic Winter Games",
            "expected_total_removals": pairs,
            "events": [
                {
                    "fields": {
                        k: self.row[k]
                        for k in [
                            "Sex",
                            "Season",
                            "Race",
                            "Date",
                            "City",
                            "Country",
                            "Distance",
                        ]
                    },
                    "official_fis_race_id": "123",
                    "source_url": "https://example.invalid/123",
                    "expected_pairs": pairs,
                }
            ],
        }
        if name_equivalences is not None:
            mapping["events"][0]["exact_name_equivalences"] = name_equivalences
        mp = self.root / "map.json"
        mp.write_text(json.dumps(mapping))
        original = path.read_bytes()
        result = build_candidate({"M": path}, mp, self.root / name)
        self.assertEqual(path.read_bytes(), original)
        return result

    def test_alias_pair_is_deletion_only_and_canonical_label_selects_row(self):
        for index, rows in enumerate(
            (
                [self.row, dict(self.row, Event="Olympic Games")],
                [dict(self.row, Event="Olympic Games"), self.row],
            )
        ):
            receipt = self.run_candidate(rows, str(index))
            self.assertEqual(receipt["removed_records"], 1)
            self.assertEqual(receipt["histories"][0]["rating_cell_edits"], 0)
            with (self.root / str(index) / "M_chrono.csv").open() as f:
                self.assertEqual(list(csv.DictReader(f)), [self.row])

    def test_place_rating_metadata_and_undeclared_names_conflicts_abort_all_output(
        self,
    ):
        for field, value in [
            ("Place", "2"),
            ("Elo", "1401"),
            ("Slalom_Elo", "1500"),
            ("Birthday", "1999-01-01"),
            ("Skier", "A Similar Racer"),
        ]:
            with self.subTest(field=field), self.assertRaises(RepairError):
                self.run_candidate(
                    [self.row, dict(self.row, Event="Olympic Games", **{field: value})],
                    field,
                )
            self.assertFalse((self.root / field).exists())

    def test_explicit_5674_spelling_allowance_selects_canonical_event_in_either_order(
        self,
    ):
        canonical = dict(self.row, ID="5674", Skier="Franjo Von Allmen")
        alias = dict(canonical, Event="Olympic Games", Skier="Franjo von Allmen")
        permitted = {"5674": ["Franjo Von Allmen", "Franjo von Allmen"]}
        for name, pair in [
            ("canonical_first", [canonical, alias]),
            ("alias_first", [alias, canonical]),
        ]:
            self.run_candidate(pair, name, name_equivalences=permitted)
            with (self.root / name / "M_chrono.csv").open() as handle:
                self.assertEqual(list(csv.DictReader(handle)), [canonical])
            decision = json.loads((self.root / name / "M_decisions.json").read_text())[
                0
            ]
            self.assertEqual(
                set(decision["permitted_differing_fields"]), {"Event", "Skier"}
            )
        # The whitelist is bound to the exact stable ID and exact two names.
        for name, bad in [
            ("wrong_id", dict(alias, ID="2")),
            ("wrong_name", dict(alias, Skier="Franjo Similar Allmen")),
        ]:
            with self.subTest(name=name), self.assertRaises(RepairError):
                self.run_candidate([canonical, bad], name, name_equivalences=permitted)
            self.assertFalse((self.root / name).exists())

    def test_every_rating_column_conflict_blocks_the_whole_candidate(self):
        columns = [
            name
            for name in self.fields
            if name in {"Elo", "Pelo"} or name.endswith(("_Elo", "_Pelo"))
        ]
        self.assertEqual(len(columns), 16)
        for column in columns:
            with (
                self.subTest(column=column),
                self.assertRaisesRegex(RepairError, "conflicting"),
            ):
                self.run_candidate(
                    [
                        self.row,
                        dict(self.row, Event="Olympic Games", **{column: "1999"}),
                    ],
                    column,
                )
            self.assertFalse((self.root / column).exists())

    def test_third_observation_or_two_canonical_labels_are_not_collapsed(self):
        alias = dict(self.row, Event="Olympic Games")
        for name, pair in [
            ("third", [self.row, alias, dict(alias)]),
            ("two_canonical", [self.row, dict(self.row)]),
        ]:
            with self.subTest(name=name), self.assertRaises(RepairError):
                self.run_candidate(pair, name)
            self.assertFalse((self.root / name).exists())

    def test_doubleheader_and_unmapped_observations_remain_byte_identical(self):
        other = dict(self.row, Race="30", Event="World Cup")
        result = self.run_candidate(
            [self.row, dict(self.row, Event="Olympic Games"), other]
        )
        self.assertEqual(result["histories"][0]["candidate_records"], 2)
        with (self.root / "candidate/M_chrono.csv").open() as f:
            self.assertEqual(list(csv.DictReader(f)), [self.row, other])

    def test_unrelated_event_label_is_not_normalized_or_collapsed(self):
        with self.assertRaisesRegex(RepairError, "undeclared Event"):
            self.run_candidate([self.row, dict(self.row, Event="World Championship")])

    def test_rerun_has_identical_candidates_decisions_and_receipt(self):
        rows = [self.row, dict(self.row, Event="Olympic Games")]
        self.run_candidate(rows, "one")
        self.run_candidate(rows, "two")
        for p in (self.root / "one").iterdir():
            self.assertEqual(p.read_bytes(), (self.root / "two" / p.name).read_bytes())

    def test_changed_source_hash_and_reuse_of_output_are_rejected(self):
        self.run_candidate([self.row, dict(self.row, Event="Olympic Games")])
        source = self.root / "source.csv"
        mp = self.root / "map.json"
        with self.assertRaises(RepairError):
            build_candidate({"M": source}, mp, self.root / "candidate")
        source.write_bytes(source.read_bytes() + b"\n")
        with self.assertRaisesRegex(RepairError, "hash mismatch"):
            build_candidate({"M": source}, mp, self.root / "changed")


if __name__ == "__main__":
    unittest.main()
