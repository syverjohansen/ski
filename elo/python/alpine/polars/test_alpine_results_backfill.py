import csv
import tempfile
import unittest
from dataclasses import replace
from datetime import date
from pathlib import Path

from alpine_results_backfill import (
    BackfillError,
    acquire_backfill,
    parse_classified_results,
    validate_output_dir,
    validate_page_identity,
    validate_results_url,
)
from alpine_results_gap import MissingRace
from bs4 import BeautifulSoup

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / "tests" / "fixtures" / "131579-final.html"


def write_csv(path: Path, fields: list[str], rows: list[dict[str, object]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


class AlpineResultsBackfillTest(unittest.TestCase):
    def gap(self, **changes):
        base = MissingRace(
            "2026-11-14",
            "L",
            2027,
            2,
            "Levi",
            "Finland",
            "Slalom",
            "https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=131579",
        )
        return replace(base, **changes)

    def test_captured_final_event_identity_and_single_run_final(self):
        validate_page_identity(FIXTURE.read_bytes(), self.gap())
        full_page_context = FIXTURE.read_bytes().replace(
            b"<section>", b"<h3>1st Run</h3><h3>2nd Run</h3><section>"
        )
        self.assertEqual(len(parse_classified_results(full_page_context)), 3)
        for race_id, day, season, city, distance in [
            ("127340", "2025-12-04", 2026, "Beaver Creek", "Downhill"),
            ("127341", "2025-12-05", 2026, "Beaver Creek", "Super G"),
            ("131698", "2026-11-29", 2027, "Copper Mountain, CO", "Giant Slalom"),
        ]:
            with self.subTest(race_id=race_id):
                final = (FIXTURE.parent / f"{race_id}-final.html").read_bytes()
                validate_page_identity(
                    final,
                    self.gap(
                        date=day,
                        sex="M",
                        season=season,
                        city=city,
                        country="USA",
                        distance=distance,
                        results_url=f"https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid={race_id}",
                    ),
                )
                self.assertEqual(len(parse_classified_results(final)), 3)

    def test_date_sex_discipline_and_selected_competition_must_match(self):
        for changes in (
            {"date": "2026-11-15"},
            {"sex": "M"},
            {"distance": "Giant Slalom"},
            {"results_url": self.gap().results_url.replace("131579", "131580")},
        ):
            with self.subTest(changes=changes), self.assertRaises(BackfillError):
                validate_page_identity(FIXTURE.read_bytes(), self.gap(**changes))
        for selector, attribute, value in [
            ("select#raceid option[selected]", "value", "131580"),
            (".event-header__date [data-date]", "data-date", "2026-11-15"),
        ]:
            soup = BeautifulSoup(FIXTURE.read_bytes(), "html.parser")
            soup.select_one(selector)[attribute] = value
            with self.subTest(selector=selector), self.assertRaises(BackfillError):
                validate_page_identity(soup.encode(), self.gap())
        soup = BeautifulSoup(FIXTURE.read_bytes(), "html.parser")
        soup.select_one(".event-header__kind").string = "Men's Slalom"
        with self.assertRaises(BackfillError):
            validate_page_identity(soup.encode(), self.gap())

    def test_nonfinal_labels_and_first_run_table_cannot_supply_results(self):
        for label in (
            "Start List",
            "Qualification",
            "Training",
            "Provisional results",
            "Unofficial results",
            "1st Run",
            "First Run",
            "Run 1",
        ):
            for selector in ("h3", "title", ".event-header__kind"):
                soup = BeautifulSoup(FIXTURE.read_bytes(), "html.parser")
                soup.select_one(selector).string = label
                with (
                    self.subTest(label=label, selector=selector),
                    self.assertRaises(BackfillError),
                ):
                    parse_classified_results(soup.encode())
        soup = BeautifulSoup(FIXTURE.read_bytes(), "html.parser")
        # Even an 'official results' label cannot turn a first-run-only schema
        # into a completed two-run final.
        for cell in soup.select(".table__head .g-row.justify-sb > div"):
            if cell.get_text(strip=True) == "Run 2":
                cell.decompose()
        with self.assertRaisesRegex(BackfillError, "both runs and total time"):
            parse_classified_results(soup.encode())

    def test_first_run_only_or_unfinished_times_fail_even_with_final_headers(self):
        for race_id, incomplete_column in [("131579", 7), ("131579", 8), ("127340", 6)]:
            soup = BeautifulSoup(
                (FIXTURE.parent / f"{race_id}-final.html").read_bytes(), "html.parser"
            )
            cells = soup.select_one(
                "#events-info-results a.table-row .g-row.justify-sb"
            ).find_all("div", recursive=False)
            cells[incomplete_column].clear()
            with (
                self.subTest(race_id=race_id, column=incomplete_column),
                self.assertRaisesRegex(BackfillError, "completed final times"),
            ):
                parse_classified_results(soup.encode())

    def test_unproven_fixture_or_unscoped_heading_is_rejected(self):
        with self.assertRaises(BackfillError):
            parse_classified_results((FIXTURE.parent / "131579.html").read_bytes())
        for selector in ("h3", ".table__head", "#events-info-results"):
            soup = BeautifulSoup(FIXTURE.read_bytes(), "html.parser")
            soup.select_one(selector).decompose()
            with self.subTest(selector=selector), self.assertRaises(BackfillError):
                parse_classified_results(soup.encode())
        soup = BeautifulSoup(FIXTURE.read_bytes(), "html.parser")
        soup.body.insert(0, soup.select_one("h3").extract())
        with self.assertRaises(BackfillError):
            parse_classified_results(soup.encode())

    def test_ties_are_classified_and_nonclassified_rows_with_numeric_bibs_are_excluded(
        self,
    ):
        soup = BeautifulSoup(FIXTURE.read_bytes(), "html.parser")
        rows = soup.select("#events-info-results a.table-row")
        rows[1].select_one(".justify-right.pr-1.bold").string = "1"
        for index, status in enumerate(("DNF", "DNS", "DSQ", "DNQ", "")):
            row = BeautifulSoup(str(rows[2]), "html.parser").a
            row["href"] = row["href"].replace("175818", str(900000 + index))
            row.select_one(".justify-right.pr-1.bold").string = status
            soup.select_one("#events-info-results .tbody").append(row)
        parsed = parse_classified_results(soup.encode())
        self.assertEqual([row["place"] for row in parsed], [1, 1, 3])
        self.assertEqual(len({row["fis_competitor_id"] for row in parsed}), 3)

    def test_rank_header_and_unique_source_competitors_are_required(self):
        soup = BeautifulSoup(FIXTURE.read_bytes(), "html.parser")
        soup.select_one(".table__head .g-row.justify-sb > div").string = "Bib"
        with self.assertRaisesRegex(BackfillError, "Rank"):
            parse_classified_results(soup.encode())
        soup = BeautifulSoup(FIXTURE.read_bytes(), "html.parser")
        row = soup.select_one("#events-info-results a.table-row")
        soup.select_one("#events-info-results .tbody").append(
            BeautifulSoup(str(row), "html.parser").a
        )
        with self.assertRaisesRegex(BackfillError, "duplicate FIS competitor"):
            parse_classified_results(soup.encode())

    def test_parses_classified_fis_results(self) -> None:
        results = parse_classified_results(FIXTURE.read_bytes())
        self.assertEqual(len(results), 3)
        self.assertEqual(results[0]["place"], 1)
        self.assertEqual(results[0]["fis_competitor_id"], "237841")
        self.assertEqual(results[0]["name"], "AICHER Emma")
        self.assertEqual(results[0]["nation"], "GER")

    def test_rejects_unapproved_source_url(self) -> None:
        with self.assertRaisesRegex(BackfillError, "unsupported FIS"):
            validate_results_url("https://example.com/results?raceid=131579")
        with self.assertRaises(BackfillError):
            validate_results_url(
                "https://www.fis-ski.com/DB/general/results.html?sectorcode=JP&raceid=131579"
            )
        for suffix in ("&nationcode=SUI", "&r=1", "&birthyear=2000"):
            with self.subTest(suffix=suffix), self.assertRaises(BackfillError):
                validate_results_url(self.gap().results_url + suffix)

    def test_rejects_output_beside_accepted_sources(self) -> None:
        source = HERE / "excel365" / "races.csv"
        with self.assertRaisesRegex(BackfillError, "accepted source"):
            validate_output_dir(HERE / "excel365" / "candidate", [source])

    def test_acquires_fixture_without_mutating_sources(self) -> None:
        fixture = FIXTURE.read_bytes()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"
            sources.mkdir()
            schedule = sources / "races.csv"
            men = sources / "men.csv"
            ladies = sources / "ladies.csv"
            write_csv(
                schedule,
                ["Date", "Startlist", "Sex", "City", "Country", "Distance", "Race"],
                [
                    {
                        "Date": "11/14/2026",
                        "Startlist": "https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=131579",
                        "Sex": "L",
                        "City": "Levi",
                        "Country": "Finland",
                        "Distance": "Slalom",
                        "Race": 2,
                    }
                ],
            )
            write_csv(men, ["Date", "Season", "Race"], [])
            write_csv(ladies, ["Date", "Season", "Race"], [])
            source_mtimes = {
                path: path.stat().st_mtime_ns for path in (schedule, men, ladies)
            }
            output = root / "candidate"
            report = acquire_backfill(
                schedule=schedule,
                men_chrono=men,
                ladies_chrono=ladies,
                as_of=date(2026, 11, 14),
                output_dir=output,
                fetcher=lambda _url: fixture,
            )
            self.assertEqual(report["acquired_race_count"], 1)
            self.assertEqual(report["acquired_result_rows"], 3)
            self.assertEqual(report["identity_status"], "unmapped")
            invalid = fixture.replace(b"World Cup Results", b"World Cup Start List")
            with self.assertRaisesRegex(BackfillError, "non-final"):
                acquire_backfill(
                    schedule=schedule,
                    men_chrono=men,
                    ladies_chrono=ladies,
                    as_of=date(2026, 11, 14),
                    output_dir=root / "nonfinal",
                    fetcher=lambda _: invalid,
                )
            self.assertFalse((root / "nonfinal/results.csv").exists())
            with (output / "results.csv").open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 3)
            self.assertEqual(rows[0]["city"], "Levi")
            self.assertEqual(rows[0]["sex"], "L")
            self.assertEqual(
                source_mtimes,
                {path: path.stat().st_mtime_ns for path in source_mtimes},
            )
            with schedule.open(newline="") as handle:
                schedule_rows = list(csv.DictReader(handle))
            write_csv(
                schedule,
                list(schedule_rows[0]),
                [schedule_rows[0], dict(schedule_rows[0], Race="3")],
            )
            with self.assertRaisesRegex(BackfillError, "duplicate scheduled FIS"):
                acquire_backfill(
                    schedule=schedule,
                    men_chrono=men,
                    ladies_chrono=ladies,
                    as_of=date(2026, 11, 14),
                    output_dir=root / "duplicate-source",
                    fetcher=lambda _: fixture,
                )
            self.assertFalse((root / "duplicate-source/results.csv").exists())
            # The original source is still reserved when its first local race
            # has already been accepted; only Race 3 is now a results gap.
            write_csv(
                ladies,
                ["Date", "Season", "Race"],
                [{"Date": "2026-11-14", "Season": 2027, "Race": 2}],
            )
            fetched = []
            with self.assertRaisesRegex(BackfillError, "duplicate scheduled FIS"):
                acquire_backfill(
                    schedule=schedule,
                    men_chrono=men,
                    ladies_chrono=ladies,
                    as_of=date(2026, 11, 14),
                    output_dir=root / "accepted-duplicate-source",
                    fetcher=lambda url: fetched.append(url) or fixture,
                )
            self.assertEqual(fetched, [])
            self.assertFalse((root / "accepted-duplicate-source").exists())


if __name__ == "__main__":
    unittest.main()
