import copy
from decimal import Decimal
from pathlib import Path
import unittest
from unittest.mock import patch
from datetime import date
from types import SimpleNamespace
from bs4 import BeautifulSoup
from alpine_results_backfill import BackfillError, parse_classified_results
from alpine_results_gap import MissingRace
from alpine_two_run_results import (
    parse_two_run_results,
    MissingRun1Time,
    seconds,
    run1_document_link,
    update_ordered_ratings,
)

FIX = Path(__file__).parent / "tests/fixtures"
LEVI = MissingRace(
    "2026-11-14",
    "L",
    2027,
    2,
    "Levi",
    "Finland",
    "Slalom",
    "https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=131579",
)
GURGL = MissingRace(
    "2026-11-22",
    "M",
    2027,
    3,
    "Gurgl",
    "Austria",
    "Slalom",
    "https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=131582",
)


def source(gap=LEVI):
    return (
        FIX
        / ("131579-participation.html" if gap is LEVI else "131582-participation.html")
    ).read_bytes()


def soup():
    return BeautifulSoup(source(), "html.parser")


def cells(row):
    return row.select_one(".g-row.justify-sb").find_all("div", recursive=False)


def group_rows(s, label):
    return [
        r
        for r in s.select("a.table-row")
        if "competitorid=" in r.get("href", "")
        and r.find_previous(class_="table__head").get_text(" ", strip=True) == label
    ]


class TwoRunResultsTests(unittest.TestCase):
    def test_real_levi_counts_performance_parity_and_time_order(self):
        x = parse_two_run_results(source(), LEVI)
        self.assertEqual(
            x["status_counts"], {"FINISHED": 27, "DNF2": 3, "DNQ": 34, "DNF1": 25}
        )
        self.assertEqual(len(x["observations"]), 89)
        self.assertEqual(len(x["rating_inputs"]), 89)
        self.assertEqual(
            x["classified_performance"], parse_classified_results(source())
        )
        self.assertFalse(x["publication_ready"])
        for status in ("DNF2", "DNQ"):
            rows = [r for r in x["rating_inputs"] if r["result_status"] == status]
            self.assertEqual(
                [seconds(r["run1_time"]) for r in rows],
                sorted(seconds(r["run1_time"]) for r in rows),
            )
            self.assertTrue(
                all(
                    r["official_place"] == "" and not r["placing_points_eligible"]
                    for r in rows
                )
            )

    def test_real_dns_excluded_and_dnf_dsq1_one_bottom_tie(self):
        x = parse_two_run_results(source(GURGL), GURGL)
        self.assertEqual(len(x["observations"]), 68)
        self.assertEqual(len(x["rating_inputs"]), 67)
        dns = [r for r in x["observations"] if r["result_status"] == "DNS1"]
        self.assertEqual(len(dns), 1)
        self.assertEqual(dns[0]["elo_order"], "")
        bottom = [
            r for r in x["rating_inputs"] if r["result_status"] in ("DNF1", "DSQ1")
        ]
        self.assertEqual(len({r["elo_order"] for r in bottom}), 1)
        self.assertEqual(
            bottom[0]["elo_order"], max(r["elo_order"] for r in x["rating_inputs"])
        )

    def test_run2_dns_dsq_ties_use_run1_not_bibs(self):
        for label in ("Did not start 2nd run", "Disqualified 2nd run"):
            s = soup()
            rows = group_rows(s, "Did not finish 2nd run")
            for row in rows:
                cells(row)[6].string = "57.00"
            rows[0].find_previous(class_="table__head").select_one(
                ".g-xs-24.bold"
            ).string = label
            x = parse_two_run_results(str(s).encode(), LEVI)
            stage = [r for r in x["rating_inputs"] if r["elo_group"] == 2]
            self.assertEqual(len({r["elo_order"] for r in stage}), 1)
            self.assertGreater(stage[0]["elo_order"], 27)
            self.assertLess(
                stage[0]["elo_order"],
                min(r["elo_order"] for r in x["rating_inputs"] if r["elo_group"] == 3),
            )

    def test_official_finisher_ties_and_dnq_time_ties_preserved(self):
        s = soup()
        rows = group_rows(s, "Did not qualify")
        for row in rows[:2]:
            cells(row)[6].string = "58.99"
        finished = s.select_one("#events-info-results").select("a.table-row")
        cells(finished[1])[0].string = "1"
        for i in (6, 7, 8):
            cells(finished[1])[i].string = cells(finished[0])[i].get_text(strip=True)
        x = parse_two_run_results(str(s).encode(), LEVI)
        self.assertEqual([r["elo_order"] for r in x["rating_inputs"][:2]], [1, 1])
        tied = [
            r
            for r in x["rating_inputs"]
            if r["result_status"] == "DNQ" and r["run1_time"] == "58.99"
        ]
        self.assertGreaterEqual(len(tied), 2)
        self.assertEqual(len({r["elo_order"] for r in tied}), 1)

    def test_missing_run1_rejects_and_real_pdf_fills_only_with_bound_source(self):
        s = soup()
        cells(group_rows(s, "Did not finish 2nd run")[0])[6].string = ""
        b = str(s).encode()
        with self.assertRaises(MissingRun1Time):
            parse_two_run_results(b, LEVI)
        url = run1_document_link(b, LEVI)["url"]
        x = parse_two_run_results(
            b,
            LEVI,
            run1_pdf=(FIX / "131579-run1.pdf").read_bytes(),
            run1_source_url=url,
        )
        self.assertEqual(
            sum(
                r["run1_time_source"] == "linked_official_run1"
                for r in x["observations"]
            ),
            1,
        )
        self.assertEqual(len(x["rating_inputs"]), 89)

    def test_conflicting_run1_and_wrong_link_or_stage_reject(self):
        s = soup()
        cells(group_rows(s, "Did not finish 2nd run")[0])[6].string = "57.00"
        b = str(s).encode()
        url = run1_document_link(b, LEVI)["url"]
        pdf = (FIX / "131579-run1.pdf").read_bytes()
        with self.assertRaisesRegex(BackfillError, "conflicting"):
            parse_two_run_results(b, LEVI, run1_pdf=pdf, run1_source_url=url)
        with self.assertRaisesRegex(BackfillError, "linked document"):
            parse_two_run_results(
                source(),
                LEVI,
                run1_pdf=pdf,
                run1_source_url="https://example.invalid/run1.pdf",
            )
        with patch(
            "pypdf.PdfReader",
            return_value=SimpleNamespace(
                pages=[SimpleNamespace(extract_text=lambda **kw: "START LIST RUN 1")]
            ),
        ):
            with self.assertRaisesRegex(BackfillError, "stage mismatch"):
                parse_two_run_results(source(), LEVI, run1_pdf=pdf, run1_source_url=url)

    def test_unknown_status_duplicate_athlete_and_stage_conflicts_reject(self):
        s = soup()
        row = group_rows(s, "Did not finish 1st run")[0]
        row.find_previous(class_="table__head").select_one(
            ".g-xs-24.bold"
        ).string = "Unknown stage"
        with self.assertRaisesRegex(BackfillError, "unknown"):
            parse_two_run_results(str(s).encode(), LEVI)
        s = soup()
        row = group_rows(s, "Did not qualify")[0]
        row.parent.append(copy.copy(row))
        with self.assertRaisesRegex(BackfillError, "duplicate"):
            parse_two_run_results(str(s).encode(), LEVI)
        for label, index in [("Did not finish 1st run", 6), ("Did not qualify", 7)]:
            s = soup()
            cells(group_rows(s, label)[0])[index].string = "59.00"
            with self.assertRaisesRegex(BackfillError, "conflicts"):
                parse_two_run_results(str(s).encode(), LEVI)

    def test_final_provenance_is_still_strict(self):
        for b in (
            source().replace(b"official results", b"provisional results"),
            source().replace(b"official results", b"start list"),
            source().replace(b'value="131579"', b'value="999999"'),
            source().replace(b"Women's Slalom", b"Women's Slalom 1st Run"),
        ):
            with self.assertRaises(BackfillError):
                parse_two_run_results(b, LEVI)

    def test_explicit_rating_consumer_requires_canonical_and_excludes_dns(self):
        rows = parse_two_run_results(source(GURGL), GURGL)["observations"]
        with self.assertRaisesRegex(BackfillError, "canonical"):
            update_ordered_ratings({}, rows, 1)
        for r in rows:
            r["canonical_athlete_id"] = "canonical:" + r["fis_competitor_id"]
        prior = {r["canonical_athlete_id"]: 1300.0 for r in rows}
        result = update_ordered_ratings(prior, rows, 1)
        self.assertEqual(len(result), 67)
        self.assertAlmostEqual(sum(result.values()), 67 * 1300.0)
        self.assertEqual(
            len(
                set(
                    result[r["canonical_athlete_id"]]
                    for r in rows
                    if r["result_status"] in ("DNF1", "DSQ1")
                )
            ),
            1,
        )
        for r in rows:
            if r["result_status"] == "DNS1":
                self.assertNotIn(r["canonical_athlete_id"], result)
        self.assertTrue(all(v == 1300 for v in prior.values()))

    def test_expanded_acquisition_blocks_before_identity_or_replay(self):
        from alpine_results_update import build_results_update, ResultsUpdateError
        import tempfile

        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            with (
                patch(
                    "alpine_results_update.find_missing_races", return_value=([LEVI], 1)
                ),
                patch(
                    "alpine_results_update.acquire_backfill",
                    return_value={"requires_rating_performance_view_migration": True},
                ),
                patch("alpine_results_update.map_identities") as identity,
                patch("alpine_results_update.replay_results") as replay,
            ):
                with self.assertRaisesRegex(ResultsUpdateError, "migration"):
                    build_results_update(
                        schedule=root / "schedule.csv",
                        men_chrono=root / "men.csv",
                        ladies_chrono=root / "ladies.csv",
                        aliases=root / "aliases.csv",
                        as_of=date(2026, 11, 30),
                        output_root=root / "out",
                    )
                identity.assert_not_called()
                replay.assert_not_called()

    def test_time_contract(self):
        for value in ("", "DNF", "57", "1:99.00", "0.00", "-1.00"):
            with self.assertRaises(BackfillError):
                seconds(value)
        self.assertEqual(seconds("1:00.04"), Decimal("60.04"))

    def test_acquisition_retains_separate_views_and_source_without_promoting(self):
        import tempfile, csv, json, hashlib
        from alpine_results_backfill import acquire_backfill

        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            inputs = root / "inputs"
            inputs.mkdir()
            out = root / "out"
            with (
                patch(
                    "alpine_results_backfill.find_missing_races",
                    return_value=([LEVI], 1),
                ),
                patch(
                    "alpine_results_backfill.load_schedule", return_value=[(None, LEVI)]
                ),
            ):
                report = acquire_backfill(
                    schedule=inputs / "schedule.csv",
                    men_chrono=inputs / "men.csv",
                    ladies_chrono=inputs / "ladies.csv",
                    as_of=date(2026, 11, 30),
                    output_dir=out,
                    fetcher=lambda _: source(),
                )
            self.assertTrue(report["requires_rating_performance_view_migration"])
            self.assertFalse(report["rating_publication_ready"])
            with (out / "results.csv").open() as f:
                classified = list(csv.DictReader(f))
            self.assertEqual(len(classified), 27)
            self.assertTrue(all(int(r["place"]) > 0 for r in classified))
            self.assertFalse(any("elo_order" in r for r in classified))
            view = json.loads(
                (out / report["two_run_observation_views"][0]["file"]).read_text()
            )
            self.assertEqual(len(view["observations"]), 89)
            self.assertEqual(
                (out / report["races"][0]["source_file"]).read_bytes(), source()
            )
            self.assertEqual(
                report["races"][0]["source_sha256"],
                hashlib.sha256(source()).hexdigest(),
            )


class ScopedIdentityCompletenessTests(unittest.TestCase):
    # Each row is selected from a real official status section, never fabricated.
    GROUPS = (
        (LEVI, None),
        (LEVI, "Did not finish 1st run"),
        (LEVI, "Did not finish 2nd run"),
        (LEVI, "Did not qualify"),
        (GURGL, "Did not start 1st run"),
        (GURGL, "Disqualified 1st run"),
    )
    MUTATIONS = (
        "missing",
        "empty",
        "non_numeric",
        "numeric_suffix",
        "duplicate_id",
        "wrong_host",
        "wrong_sector",
        "changed_tag",
    )

    @staticmethod
    def mutated(gap, label, mutation):
        s = BeautifulSoup(source(gap), "html.parser")
        row = (
            group_rows(s, label)[0]
            if label
            else s.select_one("#events-info-results").select_one("a.table-row")
        )
        if mutation == "missing":
            del row["href"]
        elif mutation == "changed_tag":
            row.name = "div"
        else:
            base = "https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid="
            row["href"] = {
                "empty": base,
                "non_numeric": base + "unknown",
                "numeric_suffix": base + "123garbage",
                "duplicate_id": base + "123&competitorid=456",
                "wrong_host": base.replace("www.fis-ski.com", "example.org") + "123",
                "wrong_sector": base.replace("sectorcode=AL", "sectorcode=CC") + "123",
            }[mutation]
        return str(s).encode()

    def test_all_scoped_groups_reject_before_classified_projection(self):
        for gap, label in self.GROUPS:
            for mutation in self.MUTATIONS:
                with self.subTest(
                    event=gap.results_url, group=label, mutation=mutation
                ):
                    body = self.mutated(gap, label, mutation)
                    with patch(
                        "alpine_two_run_results.parse_classified_results"
                    ) as projection:
                        with self.assertRaisesRegex(BackfillError, "identity link"):
                            parse_two_run_results(body, gap)
                        projection.assert_not_called()

    def test_actual_acquisition_rejects_without_partial_views_or_results(self):
        import tempfile, json, hashlib
        from alpine_results_backfill import acquire_backfill

        for gap, label in self.GROUPS:
            for mutation in self.MUTATIONS:
                with (
                    self.subTest(group=label, mutation=mutation),
                    tempfile.TemporaryDirectory() as d,
                ):
                    root = Path(d)
                    inputs = root / "inputs"
                    inputs.mkdir()
                    out = root / "out"
                    body = self.mutated(gap, label, mutation)
                    with (
                        patch(
                            "alpine_results_backfill.find_missing_races",
                            return_value=([gap], 1),
                        ),
                        patch(
                            "alpine_results_backfill.load_schedule",
                            return_value=[(None, gap)],
                        ),
                    ):
                        with self.assertRaisesRegex(BackfillError, "identity link"):
                            acquire_backfill(
                                schedule=inputs / "schedule.csv",
                                men_chrono=inputs / "men.csv",
                                ladies_chrono=inputs / "ladies.csv",
                                as_of=date(2026, 11, 30),
                                output_dir=out,
                                fetcher=lambda _: body,
                            )
                    self.assertFalse((out / "results.csv").exists())
                    self.assertEqual(list((out / "races").glob("*.csv")), [])
                    self.assertEqual(list((out / "two-run").glob("*.json")), [])
                    report = json.loads((out / "report.json").read_text())
                    self.assertEqual(report["status"], "blocked_source_observation")
                    self.assertFalse(report["rating_publication_ready"])
                    self.assertEqual(report["identity_status"], "not_started")
                    self.assertEqual(
                        report["source_sha256"], hashlib.sha256(body).hexdigest()
                    )
                    self.assertEqual((out / report["source_file"]).read_bytes(), body)

    def test_separate_real_sanction_is_not_a_result_but_cannot_hide_a_result(self):
        s = BeautifulSoup(source(GURGL), "html.parser")
        sanction = s.select_one("div.table-row")
        self.assertEqual(len(cells(sanction)), 5)
        self.assertEqual(
            len(parse_two_run_results(str(s).encode(), GURGL)["observations"]), 68
        )
        # Changing a result row tag cannot make it a sanction; changing the
        # sanctions schema also fails rather than accepting an unknown skip.
        cells(sanction)[0].decompose()
        with self.assertRaisesRegex(BackfillError, "sanctions record"):
            parse_two_run_results(str(s).encode(), GURGL)
