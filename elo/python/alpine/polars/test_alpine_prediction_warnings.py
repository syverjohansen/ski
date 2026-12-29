"""Prediction-only omission boundaries; no real source/history/model calls."""

import json
import tempfile
import subprocess
import sys
import unittest
from pathlib import Path

import pandas as pd

from alpine_startlist_replay import build_replay_atomic, ReplayError


def source(names):
    rows = []
    for i, name in enumerate(names, 1):
        rows.append(f"""<a class="table-row" href="https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&amp;competitorid={100 + i}">
<div class="g-lg-1 g-md-1 g-sm-1 g-xs-2 justify-right pr-1 bold">{i}</div>
<div class="g-lg-2 g-md-2 g-sm-2 hidden-xs justify-right gray pr-1">{1000 + i}</div>
<div class="athlete-name">{name}</div><div class="country__name-short">NOR</div></a>""")
    return (
        '<select id="raceid"><option selected value="999">14.11.2026 Ladies\' Slalom</option></select><section><div id="events-info-results">'
        + "".join(rows)
        + "</div></section>"
    )


def inputs(root, names=None):
    names = names or ["Alpha One", "Bravo Two", "Charlie Three", "Delta Four"]
    inp = root / "in"
    inp.mkdir()
    races = inp / "races.csv"
    m = inp / "men.csv"
    l = inp / "ladies.csv"
    pd.DataFrame(
        [
            dict(
                Date="11/14/2026",
                Startlist="https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=999",
                Sex="L",
                City="Test",
                Country="Norway",
                Distance="Slalom",
                Period="1",
                Championship="0",
                Race="1",
            )
        ]
    ).to_csv(races, index=False)
    df = pd.DataFrame(
        [
            dict(
                ID=str(i),
                Skier=n,
                Nation="NOR",
                Date="2026-11-13",
                Season=2027,
                Elo=1500,
                Slalom_Elo=1500,
                Tech_Elo=1500,
            )
            for i, n in enumerate(names, 1)
        ]
    )
    df.to_csv(m, index=False)
    df.to_csv(l, index=False)
    return dict(
        logical_date="2026-11-14",
        races_path=races,
        men_history_path=m,
        ladies_history_path=l,
        output_dir=root / "out",
        omit_unresolved=True,
        allow_network=True,
    )


class Warnings(unittest.TestCase):
    def test_missing_proceeds_at_original_point_eight_and_no_synthetic_id(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            args = inputs(root)
            report = build_replay_atomic(
                **args,
                fetch_fn=lambda _: source(
                    [
                        "Alpha One",
                        "Bravo Two",
                        "Charlie Three",
                        "Delta Four",
                        "Unknown Five",
                    ]
                ),
            )
            event = report["races"][0]
            self.assertEqual(
                (5, 4, 1, 0.8),
                (
                    event["athletes"],
                    event["modeled_athletes"],
                    event["omitted_athletes"],
                    event["history_match_rate"],
                ),
            )
            rows = pd.read_csv(root / "out/startlist_races_ladies.csv")
            self.assertEqual({1, 2, 3, 4}, set(rows.ID))
            self.assertNotIn("fis-", rows.to_csv())
            self.assertEqual(
                "warning",
                json.loads(
                    (root / "out/reports/prediction-identity-report.json").read_text()
                )["status"],
            )

    def test_production_wrapper_explicit_opt_in_reaches_real_acquisition_boundary(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            args = inputs(root)
            fixtures = root / "fixtures"
            fixtures.mkdir()
            (fixtures / "999.html").write_text(
                source(
                    [
                        "Alpha One",
                        "Bravo Two",
                        "Charlie Three",
                        "Delta Four",
                        "Unknown Five",
                    ]
                )
            )
            aliases = root / "in/aliases.csv"
            aliases.write_text(
                "sex,fis_competitor_id,fis_code,fis_name,canonical_id,canonical_name\n"
            )
            result = subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).with_name("startlist-scrape-races.py")),
                    "shadow",
                    "--logical-date",
                    args["logical_date"],
                    "--races",
                    str(args["races_path"]),
                    "--men-history",
                    str(args["men_history_path"]),
                    "--ladies-history",
                    str(args["ladies_history_path"]),
                    "--identity-aliases",
                    str(aliases),
                    "--output-dir",
                    str(args["output_dir"]),
                    "--fixture-dir",
                    str(fixtures),
                    "--omit-unresolved-identities",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(0, result.returncode, result.stdout + result.stderr)
            self.assertEqual(
                "warning",
                json.loads(
                    (root / "out/reports/prediction-identity-report.json").read_text()
                )["status"],
            )

    def test_actual_producer_requires_exact_single_discipline(self):
        cases = [('Slalom','Slalom',True),('Giant Slalom','Giant Slalom',True),
                 ('Super G','Super G',True),('Downhill','Downhill',True),
                 ('Slalom','Giant Slalom',False),('Giant Slalom','Slalom',False),
                 ('Unknown','Unknown',False),('Slalom','Parallel Slalom',False),
                 ('Slalom','Slalom / Giant Slalom',False)]
        for expected, label, valid in cases:
            with self.subTest(expected=expected, label=label), tempfile.TemporaryDirectory() as t:
                root=Path(t); args=inputs(root)
                schedule=pd.read_csv(args['races_path']);schedule['Distance']=expected
                schedule.to_csv(args['races_path'],index=False)
                html=source(['Alpha One','Bravo Two','Charlie Three','Delta Four','Unknown Five']).replace("Ladies' Slalom",f"Ladies' {label}")
                if valid:
                    report=build_replay_atomic(**args,fetch_fn=lambda _:html)
                    self.assertEqual(4, report['races'][0]['modeled_athletes'])
                else:
                    with self.assertRaisesRegex(ReplayError, 'date/sex/discipline'):
                        build_replay_atomic(**args,fetch_fn=lambda _:html)

    def test_ambiguous_is_omitted_not_guessed(self):
        with tempfile.TemporaryDirectory() as t:
            args = inputs(
                Path(t),
                [
                    "Alpha One",
                    "Bravo Two",
                    "Charlie Three",
                    "Delta Four",
                    "Same Person",
                    "Same Person",
                ],
            )
            report = build_replay_atomic(
                **args,
                fetch_fn=lambda _: source(
                    [
                        "Alpha One",
                        "Bravo Two",
                        "Charlie Three",
                        "Delta Four",
                        "Same Person",
                    ]
                ),
            )
            omitted = report["races"][0]["omitted_identities"][0]
            self.assertEqual("ambiguous", omitted["reason"])
            self.assertEqual(["5", "6"], omitted["candidate_identities"])

    def test_missing_corrupt_wrong_event_and_duplicate_sources_block_without_fallback(
        self,
    ):
        for html in (
            "",
            "<html>broken</html>",
            source(["Alpha One"]).replace('value="999"', 'value="998"'),
            source(["Alpha One", "Bravo Two"]).replace(
                "competitorid=102", "competitorid=101"
            ),
        ):
            with self.subTest(html=html[:30]), tempfile.TemporaryDirectory() as t:
                root = Path(t)
                args = inputs(root)
                with self.assertRaises(ReplayError):
                    build_replay_atomic(**args, fetch_fn=lambda _: html)
                self.assertFalse((root / "out/startlist_races_ladies.csv").exists())
                self.assertEqual(
                    "blocked",
                    json.loads(
                        (
                            root / "out/reports/prediction-identity-report.json"
                        ).read_text()
                    )["status"],
                )

    def test_below_threshold_nonempty_pool_proceeds_with_original_denominator(self):
        for names in (["Alpha One", "Unknown Two"], ["Alpha One"]+[f"Unknown {i}" for i in range(2,101)]):
            with self.subTest(total=len(names)), tempfile.TemporaryDirectory() as t:
                root=Path(t);args=inputs(root)
                report=build_replay_atomic(**args,fetch_fn=lambda _:source(names))
                event=report['races'][0]
                self.assertEqual((event['athletes'],event['modeled_athletes'],event['omitted_athletes']),(len(names),1,len(names)-1))
                self.assertEqual(event['history_match_rate'],1/len(names))
                rows=pd.read_csv(root/'out/startlist_races_ladies.csv')
                self.assertEqual(rows.ID.tolist(),[1]);self.assertNotIn('fis-',rows.to_csv())
                proof=json.loads((root/'out/reports/prediction-identity-report.json').read_text())
                self.assertEqual(proof['status'],'warning');self.assertTrue(proof['prediction_eligible'])
                self.assertEqual(len(proof['events'][0]['omitted_identities']),len(names)-1)
                self.assertEqual(len(pd.read_csv(root/'out/reports/unresolved_identities.csv')),len(names)-1)

    def test_empty_pool_is_unavailable_with_original_queue_and_no_values(self):
        with tempfile.TemporaryDirectory() as t:
            root=Path(t);args=inputs(root)
            build_replay_atomic(**args,fetch_fn=lambda _:source(['Unknown One']))
            self.assertIn('Unknown',(root/'out/reports/unresolved_identities.csv').read_text())
            proof=json.loads((root/'out/reports/prediction-identity-report.json').read_text())
            self.assertEqual('unavailable',proof['status'])
            self.assertFalse(proof['prediction_eligible'])
            self.assertEqual(0,len(pd.read_csv(root/'out/startlist_races_ladies.csv')))
            self.assertEqual(1,proof['events'][0]['athletes'])

class LegacyThreshold(unittest.TestCase):
    def test_non_omission_mode_retains_explicit_threshold(self):
        with tempfile.TemporaryDirectory() as t:
            args=inputs(Path(t));args['omit_unresolved']=False
            with self.assertRaisesRegex(ReplayError,'below required'):
                build_replay_atomic(**args,fetch_fn=lambda _:source(['Alpha One','Unknown Two']))


if __name__ == "__main__":
    unittest.main()
