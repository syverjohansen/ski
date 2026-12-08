import csv
import json
import tempfile
import unittest
from pathlib import Path

from cross_country_prediction_elo_shadow import (
    PredictionEloShadowError,
    enrich_prediction_elo_shadow,
)
from cross_country_results_elo_replay import STREAMS
from cross_country_weekend_inputs import STARTLIST_FIELDS
from cross_country_world_cup_quotas import QUOTA_FIELDS


def write_csv(path: Path, fields, rows) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def startlist_row(athlete_id: str, competitor_id: str, fis_code: str, name: str):
    return {
        "group_date": "2026-11-27",
        "race_date": "2026-11-28",
        "race_id": "52085",
        "sex": "M",
        "city": "Ruka",
        "country": "Finland",
        "distance": "10",
        "technique": "C",
        "canonical_athlete_id": athlete_id,
        "canonical_name": name,
        "canonical_nation": "Norway",
        "fis_competitor_id": competitor_id,
        "fis_code": fis_code,
        "identity_match_method": (
            "prediction_only_fis_identity"
            if athlete_id.startswith("fis:")
            else "reviewed_alias"
        ),
        "selection_status": "confirmed",
        "source_mode": "official_fis_startlist",
        "source_url": "https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=52085",
        "source_sha256": "a" * 64,
    }


def rating_values(value: float):
    return {stream: str(value + index) for index, stream in enumerate(STREAMS)}


class PredictionEloShadowTests(unittest.TestCase):
    def make_fixture(self, root: Path):
        startlist = root / "inputs" / "men_startlist.csv"
        men = root / "accepted" / "men_chrono.csv"
        ladies = root / "accepted" / "ladies_chrono.csv"
        ledger = root / "private" / "fis-prediction-ledger.csv"
        policy = root / "policy" / "policy.json"
        history_fields = ["Date", "Race", "ID", *STREAMS]
        write_csv(
            men,
            history_fields,
            [
                {
                    "Date": "2026-03-01 00:00:00",
                    "Race": "4",
                    "ID": "11",
                    **rating_values(1600),
                },
                {
                    "Date": "2026-05-01 00:00:00",
                    "Race": "0",
                    "ID": "11",
                    **{
                        **rating_values(1650),
                        "Sprint_C_Elo": "",
                    },
                },
                {"Date": "2026-12-01", "Race": "5", "ID": "11", **rating_values(1900)},
            ],
        )
        write_csv(ladies, history_fields, [])
        ledger_fields = [
            "fis_race_id",
            "date",
            "prediction_athlete_id",
            "fis_competitor_id",
            "fis_code",
            "k_factor",
            *STREAMS,
        ]
        write_csv(
            ledger,
            ledger_fields,
            [
                {
                    "fis_race_id": "1",
                    "date": "2026-10-01",
                    "prediction_athlete_id": "fis:999",
                    "fis_competitor_id": "999",
                    "fis_code": "3999999",
                    "k_factor": "4.0",
                    **rating_values(1410),
                },
                {
                    "fis_race_id": "2",
                    "date": "2026-12-01",
                    "prediction_athlete_id": "fis:999",
                    "fis_competitor_id": "999",
                    "fis_code": "3999999",
                    "k_factor": "4.0",
                    **rating_values(1700),
                },
            ],
        )
        policy.parent.mkdir(parents=True)
        policy.write_text(
            json.dumps(
                {"prediction_elo": {"selected_k_factor": 4.0, "prior_is_private": True}}
            ),
            encoding="utf-8",
        )
        return startlist, men, ladies, ledger, policy

    def test_selects_official_private_and_newcomer_ratings_as_of_race(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            startlist, men, ladies, ledger, policy = self.make_fixture(root)
            write_csv(
                startlist,
                STARTLIST_FIELDS,
                [
                    startlist_row("11", "111", "3111111", "Verified Athlete"),
                    startlist_row("fis:999", "999", "3999999", "Predicted Athlete"),
                    startlist_row("fis:888", "888", "3888888", "New Athlete"),
                ],
            )
            mtimes = {
                path: path.stat().st_mtime_ns
                for path in (startlist, men, ladies, ledger, policy)
            }
            report = enrich_prediction_elo_shadow(
                startlist=startlist,
                men_chrono=men,
                ladies_chrono=ladies,
                prediction_ledger=ledger,
                policy_path=policy,
                output_dir=root / "output",
            )
            with (root / "output" / "startlist_prediction_elo_shadow.csv").open(
                newline="", encoding="utf-8"
            ) as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(
                [row["rating_source"] for row in rows],
                [
                    "accepted_official_elo",
                    "fixed_anchor_prediction_elo",
                    "newcomer_prior",
                ],
            )
            self.assertEqual(float(rows[0]["Elo"]), 1650.0)
            self.assertEqual(float(rows[0]["Sprint_C_Elo"]), 1605.0)
            self.assertEqual(float(rows[1]["Elo"]), 1410.0)
            self.assertEqual(rows[1]["rating_as_of_date"], "2026-10-01")
            self.assertEqual(float(rows[2]["Elo"]), 1300.0)
            self.assertEqual(report["publication"]["status"], "disabled")
            self.assertEqual(report["selected_k_factor"], 4.0)
            self.assertEqual(mtimes, {path: path.stat().st_mtime_ns for path in mtimes})

    def test_rejects_fis_code_change(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            startlist, men, ladies, ledger, policy = self.make_fixture(root)
            write_csv(
                startlist,
                STARTLIST_FIELDS,
                [startlist_row("fis:999", "999", "WRONG", "Predicted Athlete")],
            )
            with self.assertRaisesRegex(PredictionEloShadowError, "FIS code changed"):
                enrich_prediction_elo_shadow(
                    startlist=startlist,
                    men_chrono=men,
                    ladies_chrono=ladies,
                    prediction_ledger=ledger,
                    policy_path=policy,
                    output_dir=root / "output",
                )

    def test_local_identity_can_use_explicit_private_prediction_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            startlist, men, ladies, ledger, policy = self.make_fixture(root)
            write_csv(
                startlist,
                STARTLIST_FIELDS,
                [startlist_row("6320", "999", "3999999", "Ida Lien")],
            )
            report = enrich_prediction_elo_shadow(
                startlist=startlist,
                men_chrono=men,
                ladies_chrono=ladies,
                prediction_ledger=ledger,
                policy_path=policy,
                output_dir=root / "output",
            )
            with (root / "output" / "startlist_prediction_elo_shadow.csv").open(
                newline="", encoding="utf-8"
            ) as handle:
                row = next(csv.DictReader(handle))
            self.assertEqual("6320", row["canonical_athlete_id"])
            self.assertEqual("fixed_anchor_prediction_elo", row["rating_source"])
            self.assertEqual(1410.0, float(row["Elo"]))
            self.assertEqual(1, report["rating_sources"]["fixed_anchor_prediction_elo"])

    def test_candidate_pool_uses_accepted_official_rating(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            startlist, men, ladies, ledger, policy = self.make_fixture(root)
            row = startlist_row("11", "", "", "Verified Candidate")
            row["selection_status"] = "candidate_pool"
            row["source_mode"] = "latest_season_fallback"
            write_csv(startlist, STARTLIST_FIELDS, [row])
            enrich_prediction_elo_shadow(
                startlist=startlist,
                men_chrono=men,
                ladies_chrono=ladies,
                prediction_ledger=ledger,
                policy_path=policy,
                output_dir=root / "output",
            )
            with (root / "output" / "startlist_prediction_elo_shadow.csv").open(
                newline="", encoding="utf-8"
            ) as handle:
                selected = next(csv.DictReader(handle))
            self.assertEqual("accepted_official_elo", selected["rating_source"])

    def test_preserves_audited_quota_extension(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            startlist, men, ladies, ledger, policy = self.make_fixture(root)
            row = startlist_row("11", "111", "3111111", "Verified Athlete")
            row.update(
                {
                    "quota_contract_version": "2027-v1",
                    "base_nation_quota": "6",
                    "shared_event_quota": "6",
                    "personal_quota": "0",
                    "personal_start_right": "false",
                    "is_host_nation": "false",
                    "team_event_weekend_exception": "false",
                    "max_nation_starters": "6",
                }
            )
            write_csv(startlist, (*STARTLIST_FIELDS, *QUOTA_FIELDS), [row])

            enrich_prediction_elo_shadow(
                startlist=startlist,
                men_chrono=men,
                ladies_chrono=ladies,
                prediction_ledger=ledger,
                policy_path=policy,
                output_dir=root / "output",
            )

            with (root / "output" / "startlist_prediction_elo_shadow.csv").open(
                newline="", encoding="utf-8"
            ) as handle:
                reader = csv.DictReader(handle)
                selected = next(reader)
                self.assertEqual(
                    (*STARTLIST_FIELDS, *QUOTA_FIELDS),
                    tuple(reader.fieldnames[: len(STARTLIST_FIELDS) + len(QUOTA_FIELDS)]),
                )
            self.assertEqual("2027-v1", selected["quota_contract_version"])
            self.assertEqual("6", selected["max_nation_starters"])
            self.assertEqual("accepted_official_elo", selected["rating_source"])

    def test_rejects_non_calibrated_ledger(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            startlist, men, ladies, ledger, policy = self.make_fixture(root)
            text = ledger.read_text(encoding="utf-8").replace(",4.0,", ",5.0,")
            ledger.write_text(text, encoding="utf-8")
            write_csv(
                startlist,
                STARTLIST_FIELDS,
                [startlist_row("fis:999", "999", "3999999", "Predicted Athlete")],
            )
            with self.assertRaisesRegex(PredictionEloShadowError, "ledger K"):
                enrich_prediction_elo_shadow(
                    startlist=startlist,
                    men_chrono=men,
                    ladies_chrono=ladies,
                    prediction_ledger=ledger,
                    policy_path=policy,
                    output_dir=root / "output",
                )


class RecordedBaselineOnlyTests(unittest.TestCase):
    make_fixture = PredictionEloShadowTests.make_fixture
    def test_no_ledger_strict_prior_history_and_debut_prior(self):
        import hashlib
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);startlist,men,ladies,ledger,policy=self.make_fixture(root)
            ledger.unlink()
            rows=[startlist_row("11","111","3111111","Known"),
                  startlist_row("fis:999","999","3999999","Debut")]
            write_csv(startlist,STARTLIST_FIELDS,rows)
            with men.open() as handle:history=list(csv.DictReader(handle))
            history.append(dict(Date="2026-11-28",Race="1",ID="fis:999",**rating_values(1700)))
            write_csv(men,["Date","Race","ID",*STREAMS],history)
            files=(startlist,men,ladies,policy)
            before={p:hashlib.sha256(p.read_bytes()).hexdigest() for p in files}
            with patch("cross_country_prediction_elo_shadow._prediction_index",side_effect=AssertionError("ledger must not be read")):
                report=enrich_prediction_elo_shadow(startlist=startlist,men_chrono=men,ladies_chrono=ladies,
                    recorded_baseline_only=True,policy_path=policy,output_dir=root/"out")
            with (root/"out/startlist_prediction_elo_shadow.csv").open() as handle:out=list(csv.DictReader(handle))
            self.assertEqual(out[0]["rating_source"],"accepted_official_elo")
            self.assertEqual(float(out[0]["Elo"]),1650)
            self.assertEqual(out[1]["rating_source"],"newcomer_prior")
            self.assertTrue(all(float(out[1][s])==1300 for s in STREAMS))
            self.assertEqual(before,{p:hashlib.sha256(p.read_bytes()).hexdigest() for p in files})
            self.assertTrue(report["recorded_baseline_only"])
            self.assertNotIn(ledger.name,report["input_sha256"])

    def test_mode_is_explicit_mutually_exclusive_and_default_bytes_unchanged(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);startlist,men,ladies,ledger,policy=self.make_fixture(root)
            write_csv(startlist,STARTLIST_FIELDS,[startlist_row("fis:999","999","3999999","Fictional")])
            kw=dict(startlist=startlist,men_chrono=men,ladies_chrono=ladies,policy_path=policy)
            a=enrich_prediction_elo_shadow(**kw,prediction_ledger=ledger,output_dir=root/"a")
            b=enrich_prediction_elo_shadow(**kw,prediction_ledger=ledger,recorded_baseline_only=False,output_dir=root/"b")
            self.assertEqual(a,b)
            self.assertEqual((root/"a/startlist_prediction_elo_shadow.csv").read_bytes(),(root/"b/startlist_prediction_elo_shadow.csv").read_bytes())
            for args in ({},{"prediction_ledger":ledger,"recorded_baseline_only":True}):
                with self.assertRaises(PredictionEloShadowError):enrich_prediction_elo_shadow(**kw,**args,output_dir=root/"rejected")
                self.assertFalse((root/"rejected").exists())

    def test_cli_recorded_baseline_requires_no_ledger(self):
        import subprocess,sys
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);startlist,men,ladies,ledger,policy=self.make_fixture(root)
            ledger.unlink();write_csv(startlist,STARTLIST_FIELDS,[startlist_row("fis:999","999","3999999","Fictional")])
            cmd=[sys.executable,"-B",str(Path(__file__).with_name("cross_country_prediction_elo_shadow.py")),
                 "--startlist",str(startlist),"--men-chrono",str(men),"--ladies-chrono",str(ladies),
                 "--policy",str(policy),"--output-dir",str(root/"out"),"--recorded-baseline-only"]
            result=subprocess.run(cmd,capture_output=True,text=True)
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertEqual(json.loads(result.stdout)["rating_sources"]["newcomer_prior"],1)
            bad=subprocess.run(cmd+["--prediction-ledger",str(ledger)],capture_output=True,text=True)
            self.assertNotEqual(bad.returncode,0)


if __name__ == "__main__":
    unittest.main()
