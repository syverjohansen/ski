"""Daily-only source boundary controls, all data/services synthetic."""
import csv
import hashlib
import io
import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from cross_country_daily_startlists import build_daily_fields, parse_field, DailyFieldError
from cross_country_archive_identity import prediction_identity, PredictionIdentityHold, REQUIRED_ARCHIVES

DAY=date(2026,12,5)
FIELDS=("Date","Sex","City","Country","Distance","Technique","Race","Startlist")


def schedule(sexes=("M",)):
    out=io.StringIO(newline=""); writer=csv.DictWriter(out,fieldnames=FIELDS); writer.writeheader()
    for i,sex in enumerate(sexes,1): writer.writerow(dict(Date=DAY.isoformat(),Sex=sex,City="Trondheim",Country="NOR",Distance="10",Technique="F",Race=str(i),Startlist=f"https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid={i}"))
    return out.getvalue().encode()


def html(names=(("1","Known"),("2","Unknown"))):
    return ("<html>"+"".join(f'<a class="table-row" href="https://www.fis-ski.com/DB/general/biographies.html?sectorcode=CC&amp;competitorid={native}"><div class="athlete-name">{name}</div><span class="country__name-short">NOR</span><div class="justify-right gray pr-1">{10000+int(native)}</div></a>' for native,name in names)+"</html>").encode()


def row(source,accepted,race):
    return dict(ID=accepted["ID"],Skier=accepted["Skier"],Nation=accepted["Nation"],FIS_Name=source["fis_name"],In_FIS_List=True,Price=10,Race_Elo=1500,Race_Date=race["Date"])


class DailyStartlistTests(unittest.TestCase):
    def setUp(self):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup);self.root=Path(temporary.name)
        self.data=self.root/"data";self.data.mkdir()
    def build(self,*,fetch=None,resolve=None,sexes=("M",)):
        def accepted(athlete,sex,cutoff):
            if athlete.fis_competitor_id=="2":raise PredictionIdentityHold("No accepted identity")
            return dict(ID=10,Skier="Known",Nation="NOR")
        return build_daily_fields(schedule_bytes=schedule(sexes),logical_date=DAY,output_root=self.root/"proof",data_root=self.data,
                                  fetch=fetch or (lambda url:html()),resolve=resolve or accepted,make_row=row)
    def test_one_unknown_is_warning_not_out_zero_or_new_id(self):
        report=self.build()
        self.assertTrue(report["prediction_eligible"]);self.assertEqual(report["status"],"ready_with_warnings")
        self.assertEqual((report["events"][0]["official_rows"],report["events"][0]["modeled_rows"]),(2,1))
        self.assertEqual(report["events"][0]["omitted_identities"][0]["prediction_status"],"unknown")
        with (self.data/"startlist_races_men.csv").open() as handle:rows=list(csv.DictReader(handle))
        self.assertEqual([r["ID"] for r in rows],["10"]);self.assertEqual(rows[0]["Race1_Prob"],"1.0")
        self.assertNotIn("_accepted",json.dumps(report));self.assertFalse((self.data/"fis_identity_registry.csv").exists())
    def test_empty_accepted_pool_is_failure_with_review_evidence(self):
        def hold(*args):raise PredictionIdentityHold("Unresolved")
        with self.assertRaisesRegex(DailyFieldError,"no usable"):self.build(resolve=hold)
        report=json.loads((self.root/"proof/report.json").read_text())
        self.assertEqual(report["status"],"blocked");self.assertFalse(report["prediction_eligible"])
        self.assertTrue((self.root/"proof/unresolved_identities.csv").exists())
    def test_corrupt_source_and_http_failure_are_not_fallbacks(self):
        for body in (b"<html>no official rows</html>",html().replace(b"competitorid=2",b"badid=2")):
            with self.subTest(body=body),self.assertRaises(DailyFieldError):parse_field(body)
        def failure(url):raise OSError("synthetic acquisition failure")
        with self.assertRaises(OSError):self.build(fetch=failure)
        self.assertFalse((self.data/"startlist_races_men.csv").exists())
    def test_other_event_usable_and_global_native_quarantine(self):
        def resolve(athlete,sex,cutoff):
            if sex=="L":raise PredictionIdentityHold("No accepted identity")
            return dict(ID=int(athlete.fis_competitor_id),Skier=athlete[0],Nation="NOR")
        report=self.build(resolve=resolve,sexes=("M","L"))
        self.assertEqual([e["model_sheet"] for e in report["events"]],["Men Race 1",None])
        self.assertEqual(len(list(csv.DictReader(io.StringIO((self.data/"races.csv").read_text())))),1)
    def test_invalid_accepted_id_is_not_a_generated_placeholder(self):
        def invalid(*args):return dict(ID=None,Skier="Known",Nation="NOR")
        with self.assertRaisesRegex(DailyFieldError,"invalid ID"):self.build(resolve=invalid)
        self.assertFalse((self.data/"startlist_races_men.csv").exists())
    def test_unexpected_resolver_code_error_remains_failure(self):
        def broken(*args):raise TypeError("not an identity hold")
        with self.assertRaises(TypeError):self.build(resolve=broken)
        self.assertEqual(json.loads((self.root/"proof/report.json").read_text())["status"],"failed")


class StrictAcceptedResolverTests(unittest.TestCase):
    def test_known_retained_unknown_omitted_without_changing_legacy_default(self):
        class Scores:
            def to_dict(self,*args):return [dict(ID=10,Skier="Known",Nation="NOR",Elo=1500)]
        class Athlete(tuple):
            def __new__(cls,name,native,code):
                obj=super().__new__(cls,(name,"NOR"));obj.fis_competitor_id=native;obj.fis_code=code;return obj
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            (root/"fis_identity_aliases.csv").write_text("sex,fis_competitor_id,fis_code,fis_name,canonical_id,canonical_name\n")
            known=prediction_identity(Athlete("Known","1","10001"),Scores(),"men",root,DAY.isoformat(),allow_unrated=False)
            self.assertEqual(known["ID"],10)
            with self.assertRaises(PredictionIdentityHold):prediction_identity(Athlete("Unknown","2","10002"),Scores(),"men",root,DAY.isoformat(),allow_unrated=False)
            for name in REQUIRED_ARCHIVES:(root/name).write_text("ID,Skier,Date,Nation\n")
            with self.assertRaises(PredictionIdentityHold):prediction_identity(Athlete("Unknown","2","10002"),Scores(),"men",root,DAY.isoformat(),allow_unrated=False)
            legacy=prediction_identity(Athlete("Unknown","2","10002"),Scores(),"men",root,DAY.isoformat())
            self.assertEqual(legacy["identity_match_method"],"newcomer_fis_identity")
            self.assertFalse((root/"fis_identity_registry.csv").exists())


class StrictAcceptedInputLoaderTests(unittest.TestCase):
    def test_actual_loader_keeps_numeric_behavior_but_refuses_generated_ids(self):
        # Extract the exact one function, avoiding unrelated HTTP/team imports.
        import ast,traceback
        import pandas as pd
        from datetime import datetime
        source=Path(__file__).with_name("startlist_common.py").read_text()
        function=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef) and n.name=="get_latest_elo_scores")
        namespace={"pd":pd,"datetime":datetime,"traceback":traceback,"print":lambda *a,**k:None}
        exec(compile(ast.Module(body=[function],type_ignores=[]),"<actual scores loader AST>","exec"),namespace)
        loader=namespace["get_latest_elo_scores"]
        from cross_country_daily_startlists import ELO_FIELDS
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/"accepted-fixture.csv"
            record=dict(ID=10,Skier="Known",Nation="NOR",Date="2020-01-01",**{field:1500 for field in ELO_FIELDS})
            def put(row):
                with path.open("w",newline="") as handle:
                    writer=csv.DictWriter(handle,fieldnames=list(row));writer.writeheader();writer.writerow(row)
            put(record)
            self.assertEqual(loader(str(path),strict=True).to_dict("records"),loader(str(path)).to_dict("records"))
            record.pop("ID");put(record)
            with self.assertRaisesRegex(ValueError,"no generated IDs"):loader(str(path),strict=True)
            self.assertEqual(loader(str(path)).iloc[0]["ID"],1)
