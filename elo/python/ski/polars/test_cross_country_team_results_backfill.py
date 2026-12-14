import csv
import tempfile
import unittest
from datetime import date
from pathlib import Path

from cross_country_results_backfill import BackfillError
from cross_country_team_results_backfill import (
    acquire_team_backfill,
    parse_team_results,
    validate_team_page_identity,
    team_sprint_final_url,
)
from cross_country_team_event_audit import TeamScheduleEvent

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / "tests" / "fixtures" / "cc-team-results.html"
TEAM_SPRINT_FIXTURE = HERE / "tests" / "fixtures" / "cc-team-sprint-results.html"


def write_csv(path: Path, fields: list[str], rows: list[dict[str, object]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


class CrossCountryTeamResultsBackfillTests(unittest.TestCase):
    def test_parses_relay_teams_and_ordered_members(self) -> None:
        teams = parse_team_results(FIXTURE.read_bytes(), distance="Rel")
        self.assertEqual(len(teams), 3)
        self.assertEqual(teams[0].place, 1)
        self.assertEqual(teams[0].team_name, "NORWAY")
        self.assertEqual(teams[0].nation, "NOR")
        self.assertEqual(teams[0].bib, "2")
        self.assertEqual([member.order for member in teams[0].members], [1, 2, 3, 4])
        self.assertEqual(teams[0].members[0].fis_competitor_id, "1001")
        self.assertEqual(teams[0].members[0].fis_code, "3420001")

    def test_team_sprint_uses_final_only(self) -> None:
        teams = parse_team_results(TEAM_SPRINT_FIXTURE.read_bytes(), distance="Ts")
        self.assertEqual(len(teams), 3)
        self.assertEqual([member.name for member in teams[0].members], ["SKIER Alpha", "SKIER Beta"])
        self.assertNotIn("EXCLUDED", {team.team_name for team in teams})

    def qualification_event(self):
        return TeamScheduleEvent(
            date="2026-02-18", sex="L", season=2026, race=10,
            city="Testville", country="Norway", distance="Ts", technique="F",
            championship="1",
            results_url="https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=49733")

    def qualification_html(self):
        return b"""<select>
        <option value="49733" selected>18.02.2026 - Women's Team Sprint Qualification Free | TSPQ</option>
        <option value="49734">18.02.2026 - Women's Team Sprint Free | WC</option>
        </select>"""

    def test_resolves_only_matching_source_listed_team_final(self):
        event = self.qualification_event()
        resolved = team_sprint_final_url(self.qualification_html(), event)
        self.assertEqual(resolved.rsplit("=", 1)[-1], "49734")
        # Qualification rankings still cannot pass the final identity boundary.
        with self.assertRaisesRegex(BackfillError, "identity mismatch"):
            validate_team_page_identity(self.qualification_html(), event)
        self.assertEqual(team_sprint_final_url(TEAM_SPRINT_FIXTURE.read_bytes(), event), event.results_url)

    def test_team_final_resolution_rejects_wrong_or_ambiguous_source(self):
        raw = self.qualification_html()
        for changed in (
            raw.replace(b"Women's Team Sprint Free", b"Men's Team Sprint Free"),
            raw.replace(b'49733" selected', b'99999" selected'),
            raw.replace(b'18.02.2026', b'19.02.2026'),
            raw.replace(b'</select>', b'<option value="88888">18.02.2026 - Women&#39;s Team Sprint Free | WC</option></select>'),
        ):
            with self.subTest(changed=changed), self.assertRaises(BackfillError):
                team_sprint_final_url(changed, self.qualification_event())

    def test_acquisition_uses_final_url_and_hash_not_qualification_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"
            sources.mkdir()
            schedule = sources / "races.csv"
            event = self.qualification_event()
            write_csv(schedule, ["Date", "Startlist", "Sex", "City", "Country", "Distance", "Technique", "Race", "Championship"],
                      [{"Date": "02/18/2026", "Startlist": event.results_url, "Sex": "L", "City": "Testville", "Country": "Norway", "Distance": "Ts", "Technique": "F", "Race": "10", "Championship": "1"}])
            histories = [sources / n for n in ("men.csv", "ladies.csv", "team.csv")]
            for path in histories:
                write_csv(path, ["Date", "Season", "Race", "Sex", "Distance"], [])
            before = {path: path.read_bytes() for path in [schedule, *histories]}
            final_url = event.results_url.replace("49733", "49734")
            calls = []
            def fetch(url):
                calls.append(url)
                return {event.results_url: self.qualification_html(), final_url: TEAM_SPRINT_FIXTURE.read_bytes()}[url]
            report = acquire_team_backfill(schedule=schedule, men_relay_chrono=histories[0],
                ladies_relay_chrono=histories[1], team_sprint_chrono=histories[2], as_of=date(2026, 2, 18),
                output_dir=root / "output", fetcher=fetch)
            self.assertEqual(calls, [event.results_url, final_url])
            self.assertEqual(report["events"][0]["source_url"], final_url)
            import hashlib
            digest = hashlib.sha256(TEAM_SPRINT_FIXTURE.read_bytes()).hexdigest()
            self.assertEqual(report["events"][0]["source_sha256"], digest)
            with (root / "output" / "team_results.csv").open() as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 6)
            self.assertEqual({row["source_url"] for row in rows}, {final_url})
            self.assertEqual({row["source_sha256"] for row in rows}, {digest})
            self.assertEqual(before, {path: path.read_bytes() for path in before})

    def test_rejects_incomplete_team(self) -> None:
        html = FIXTURE.read_text(encoding="utf-8").replace(
            '<a class="table-row table-row_theme_additional" href="?competitorid=1004"><span class="bib">2-4</span><div class="hidden-xs justify-right gray pr-1">3420004</div><div class="justify-left bold">SKIER Delta</div></a>',
            "",
        )
        with self.assertRaisesRegex(BackfillError, "3 members"):
            parse_team_results(html.encode(), distance="Rel")

    def test_rejects_wrong_team_page_identity(self) -> None:
        event = TeamScheduleEvent(
            date="2026-02-15",
            sex="L",
            season=2026,
            race=10,
            city="Testville",
            country="Norway",
            distance="Rel",
            technique="N/A",
            championship="1",
            results_url="https://www.fis-ski.com/DB/general/results.html?raceid=49731&sectorcode=CC",
        )
        with self.assertRaisesRegex(BackfillError, "identity mismatch"):
            validate_team_page_identity(FIXTURE.read_bytes(), event)

    def test_acquires_missing_team_event_without_mutating_histories(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = root / "sources"
            sources.mkdir()
            schedule = sources / "races.csv"
            men_relay = sources / "men_relay.csv"
            ladies_relay = sources / "ladies_relay.csv"
            team_sprint = sources / "team_sprint.csv"
            write_csv(
                schedule,
                ["Date", "Startlist", "Sex", "City", "Country", "Distance", "Technique", "Race", "Championship"],
                [{
                    "Date": "02/15/2026",
                    "Startlist": "https://www.fis-ski.com/DB/general/results.html?raceid=49731&sectorcode=CC",
                    "Sex": "M",
                    "City": "Testville",
                    "Country": "Norway",
                    "Distance": "Rel",
                    "Technique": "N/A",
                    "Race": 10,
                    "Championship": 1,
                }],
            )
            fields = ["Date", "Season", "Race", "Sex", "Distance"]
            for path in (men_relay, ladies_relay, team_sprint):
                write_csv(path, fields, [])
            mtimes = {path: path.stat().st_mtime_ns for path in (schedule, men_relay, ladies_relay, team_sprint)}

            output = root / "candidate"
            report = acquire_team_backfill(
                schedule=schedule,
                men_relay_chrono=men_relay,
                ladies_relay_chrono=ladies_relay,
                team_sprint_chrono=team_sprint,
                as_of=date(2026, 2, 15),
                output_dir=output,
                fetcher=lambda _url: FIXTURE.read_bytes(),
            )

            self.assertEqual(report["acquired_team_event_count"], 1)
            self.assertEqual(report["acquired_classified_teams"], 3)
            self.assertEqual(report["acquired_member_rows"], 12)
            self.assertFalse(report["accepted_histories_mutated"])
            with (output / "team_results.csv").open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 12)
            self.assertEqual(rows[0]["fis_competitor_id"], "1001")
            self.assertEqual(rows[0]["distance"], "Rel")
            self.assertTrue((output / "races" / "M-2026-010-Rel.csv").is_file())
            self.assertEqual(mtimes, {path: path.stat().st_mtime_ns for path in mtimes})


if __name__ == "__main__":
    unittest.main()
