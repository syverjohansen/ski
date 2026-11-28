import csv
import tempfile
import unittest
from datetime import date
from pathlib import Path

from cross_country_results_backfill import (
    BackfillError,
    acquire_backfill,
    parse_classified_results,
    validate_output_dir,
    validate_results_url,
    sprint_final_url,
    validate_official_classification,
)

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / "tests" / "fixtures" / "cc-results.html"


def write_csv(path: Path, fields: list[str], rows: list[dict[str, object]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


class CrossCountryResultsBackfillTests(unittest.TestCase):
    def test_parses_classified_fis_results(self) -> None:
        results = parse_classified_results(FIXTURE.read_bytes())
        self.assertEqual(len(results), 3)
        self.assertEqual(results[0]["place"], 1)
        self.assertEqual(results[0]["fis_competitor_id"], "1001")
        self.assertEqual(results[0]["fis_code"], "3100010")
        self.assertEqual(results[0]["name"], "NISKANEN Iivo")
        self.assertEqual(results[0]["nation"], "FIN")

    def test_parses_current_fis_result_name_markup(self) -> None:
        rows = []
        for place, competitor_id, fis_code, name, nation in (
            (1, "192828", "3560145", "CRV Vili", "SLO"),
            (2, "178100", "3482131", "GONTAR Valeriy", "SLO"),
            (3, "236272", "3560188", "MOCNIK Martin", "SLO"),
        ):
            rows.append(
                f"""
                <a class="table-row" href="https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=cc&amp;competitorid={competitor_id}">
                  <div class="g-lg-1 justify-right pr-1 bold">{place}</div>
                  <div class="pr-1 g-lg-2 justify-right gray">{fis_code}</div>
                  <div class="g-lg-{12 if place == 1 else 13} g-md-12 g-sm-11 g-xs-8 justify-left bold">{name}</div>
                  <span class="country__name-short">{nation}</span>
                </a>
                """
            )
        results = parse_classified_results("".join(rows).encode())
        self.assertEqual(len(results), 3)
        self.assertEqual(results[0]["name"], "CRV Vili")
        self.assertEqual(results[0]["fis_code"], "3560145")

    def test_allows_two_finishers_only_when_requested(self) -> None:
        rows = []
        for place in range(1, 3):
            rows.append(
                f"""
                <a class="table-row" href="https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=cc&amp;competitorid={place}">
                  <div class="justify-right pr-1 bold">{place}</div>
                  <div class="justify-right gray pr-1">{3500000 + place}</div>
                  <div class="justify-left bold">Athlete {place}</div>
                  <span class="country__name-short">NOR</span>
                </a>
                """
            )
        html = "".join(rows).encode()
        with self.assertRaisesRegex(BackfillError, "only 2 classified"):
            parse_classified_results(html)
        self.assertEqual(
            len(parse_classified_results(html, minimum_results=2)),
            2,
        )

    def test_sprint_qualifier_resolves_only_same_day_and_sex_final(self):
        qualifier = b"""<select>
        <option value="52087" selected>28.11.2026 - Men's 1.2km Sprint Qualification Classic | SPWQ</option>
        <option value="52088">28.11.2026 - Women's 1.2km Sprint Final Classic | WC</option>
        <option value="52089">28.11.2026 - Men's 1.2km Sprint Final Classic | WC</option>
        </select>"""
        url = (
            "https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=52087"
        )
        self.assertTrue(sprint_final_url(qualifier, url).endswith("raceid=52089"))
        # The selection works for future venues, dates, techniques and race IDs.
        future = qualifier.replace(b"28.11.2026", b"05.12.2026").replace(
            b"Classic", b"Free"
        )
        future = (
            future.replace(b"52087", b"99101")
            .replace(b"52088", b"99102")
            .replace(b"52089", b"99103")
        )
        self.assertTrue(
            sprint_final_url(future, url.replace("52087", "99101")).endswith(
                "raceid=99103"
            )
        )
        women = (
            future.replace(b"Men's", b"TEMP")
            .replace(b"Women's", b"Men's")
            .replace(b"TEMP", b"Women's")
        )
        self.assertTrue(
            sprint_final_url(women, url.replace("52087", "99101")).endswith(
                "raceid=99103"
            )
        )
        with self.assertRaisesRegex(BackfillError, "expected one matching"):
            sprint_final_url(
                qualifier.replace(b' value="52089"', b' value="invalid"'), url
            )

    def test_startlist_bib_numbers_cannot_become_finishing_places(self):
        html = FIXTURE.read_bytes().replace(b"official results", b"Start List")
        with self.assertRaisesRegex(BackfillError, "startlist"):
            parse_classified_results(html)

    def test_sprint_acceptance_requires_official_completed_final(self):
        from types import SimpleNamespace

        gap = SimpleNamespace(date="2026-11-28", sex="M", distance="Sprint")
        label = b"28.11.2026 - Men's 1.2km Sprint Final Classic | WC"
        html = (
            FIXTURE.read_bytes()
            + b'<option value="52089" selected>'
            + label
            + b"</option>"
        )
        with self.assertRaisesRegex(BackfillError, "not available"):
            validate_official_classification(html, gap)
        html += b"<div>Final - Heat 1</div>"
        validate_official_classification(html, gap)
        for invalid in (
            html.replace(b"Sprint Final", b"Sprint Qualification"),
            html.replace(b"official results", b"Start List"),
            html.replace(b"28.11.2026", b"27.11.2026"),
            html.replace(b"Men's", b"Women's"),
            html.replace(b'bold">1<', b'bold">31<'),
        ):
            with self.assertRaises(BackfillError):
                validate_official_classification(invalid, gap)

    def test_recorded_ruka_finals_include_heat_and_qualification_finishers(self):
        for sex, count, winner in (
            ("men", 75, "VIKE Oskar Opstad"),
            ("ladies", 69, "SVAHN Linn"),
        ):
            html = (
                HERE / "tests/fixtures" / f"cc-ruka-2026-sprint-{sex}-final.html"
            ).read_bytes()
            rows = parse_classified_results(html)
            self.assertEqual(len(rows), count)
            self.assertEqual(rows[0]["name"], winner)
            self.assertEqual(rows[0]["place"], 1)
            self.assertEqual(max(r["place"] for r in rows), count)
            self.assertTrue(any(r["place"] > 30 for r in rows))

    def test_accepts_only_fis_cross_country_results_urls(self) -> None:
        url = (
            "https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=52085"
        )
        self.assertEqual(validate_results_url(url), "52085")
        with self.assertRaisesRegex(BackfillError, "cross-country"):
            validate_results_url(url.replace("sectorcode=CC", "sectorcode=AL"))
        with self.assertRaisesRegex(BackfillError, "cross-country"):
            validate_results_url(
                "https://example.com/results?sectorcode=CC&raceid=52085"
            )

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
            schedule_fields = [
                "Date",
                "Startlist",
                "Sex",
                "City",
                "Country",
                "Distance",
                "Technique",
                "MS",
                "Period",
                "Pursuit",
                "Stage",
                "Final_Climb",
                "Elevation",
                "Race",
                "Championship",
            ]
            write_csv(
                schedule,
                schedule_fields,
                [
                    {
                        "Date": "11/27/2026",
                        "Startlist": (
                            "https://www.fis-ski.com/DB/general/results.html?"
                            "sectorcode=CC&raceid=52085"
                        ),
                        "Sex": "M",
                        "City": "Ruka",
                        "Country": "Finland",
                        "Distance": "10",
                        "Technique": "C",
                        "MS": "0",
                        "Period": "1",
                        "Pursuit": "0",
                        "Stage": "0",
                        "Final_Climb": "0",
                        "Elevation": "337",
                        "Race": "1",
                        "Championship": "0",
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
                as_of=date(2026, 11, 27),
                output_dir=output,
                fetcher=lambda _url: fixture,
            )

            self.assertEqual(report["acquired_race_count"], 1)
            self.assertEqual(report["acquired_result_rows"], 3)
            self.assertEqual(report["identity_status"], "unmapped")
            with (output / "results.csv").open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 3)
            self.assertEqual(rows[0]["technique"], "C")
            self.assertEqual(rows[0]["elevation"], "337")
            self.assertEqual(rows[0]["fis_competitor_id"], "1001")
            self.assertTrue((output / "races" / "M-2027-001.csv").is_file())
            self.assertEqual(
                source_mtimes,
                {path: path.stat().st_mtime_ns for path in source_mtimes},
            )
            # The accepted schedule keeps the qualification URL for startlists.
            with schedule.open(newline="") as handle:
                sprint = next(csv.DictReader(handle))
            sprint.update(
                Date="11/28/2026",
                Distance="Sprint",
                Race="2",
                Startlist=sprint["Startlist"].replace("52085", "52087"),
            )
            write_csv(schedule, schedule_fields, [sprint])
            qualifier = b"""<select>
                <option value="52087" selected>28.11.2026 - Men's 1.2km Sprint Qualification Classic | SPWQ</option>
                <option value="52089">28.11.2026 - Men's 1.2km Sprint Final Classic | WC</option>
                </select>"""
            qualifier = fixture + qualifier
            final = (
                HERE / "tests/fixtures/cc-ruka-2026-sprint-men-final.html"
            ).read_bytes()
            fetched = []

            def fetch(url):
                fetched.append(url)
                return qualifier if url.endswith("52087") else final

            report = acquire_backfill(
                schedule=schedule,
                men_chrono=men,
                ladies_chrono=ladies,
                as_of=date(2026, 11, 28),
                output_dir=root / "sprint",
                fetcher=fetch,
            )
            self.assertEqual(
                [url.rsplit("=", 1)[-1] for url in fetched], ["52087", "52089"]
            )
            self.assertEqual(report["acquired_result_rows"], 75)
            with (root / "sprint/results.csv").open() as handle:
                winner = next(csv.DictReader(handle))
            self.assertEqual(winner["name"], "VIKE Oskar Opstad")
            self.assertTrue(winner["source_url"].endswith("52089"))
            self.assertEqual(
                (root / "sprint/sources/M-2027-002.html").read_bytes(), final
            )
            self.assertIn("52087", schedule.read_text())

    def test_preseason_schedule_does_not_fetch_future_races(self) -> None:
        data = HERE / "excel365"
        fetched: list[str] = []
        with (
            tempfile.TemporaryDirectory() as directory,
            self.assertRaisesRegex(BackfillError, "no completed"),
        ):
            acquire_backfill(
                schedule=data / "races.csv",
                men_chrono=data / "men_chrono.csv",
                ladies_chrono=data / "ladies_chrono.csv",
                as_of=date(2026, 11, 17),
                output_dir=Path(directory) / "candidate",
                fetcher=lambda url: fetched.append(url) or b"",
            )
        self.assertEqual(fetched, [])


if __name__ == "__main__":
    unittest.main()
