"""Actual cached normal CLI: additive aliases resume one held component once.

All event, actor, history and rating values are supplied synthetic fixtures.
HTTP uses the normal hash-bound acquisition cache. No real approval, provider
request, accepted state or external publication is involved.
"""
from pathlib import Path
import json
import csv
import io
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

import alpine_registry_queue as queue

SCENARIO = r'''"""Fictional three-alias source acceptance -> actual normal CLI resume/noop E2E.
All actor labels, histories, numeric priors and event contexts are synthetic.
No persistent queue approval or actual identity adoption is performed.
"""
from pathlib import Path
from datetime import date
import csv,hashlib,json,os,subprocess,sys
import alpine_registry_queue as q
import alpine_results_participation as part
from test_alpine_participation_integration import NormalParticipationIntegrationTest, source_html, write_csv
from cross_country_athlete_registry import SEED_FIELDS_WITH_LOCAL_ID

work=Path(sys.argv[1]).resolve();repo=Path(sys.argv[2]).resolve();accepted=repo/'elo/python/alpine/polars/excel365';accepted.mkdir()
require=lambda flag,msg: None if flag else (_ for _ in ()).throw(AssertionError(msg))
f=NormalParticipationIntegrationTest();(work/'seed').mkdir();seed=f.fixture(work/'seed')
def schedule(second=False):
 rows=f.schedule(accepted,second)
 for r in rows:
  if r['Sex']=='L':r['Distance']='Slalom'
 write_csv(accepted/'races.csv',list(rows[0]),rows)
 return rows
for p in seed.glob('*.csv'):(accepted/p.name).write_bytes(p.read_bytes())
def git(*args):return q.git(repo,*args)
def commit():
 git('add','.')
 if git('status','--porcelain'):git('commit','-qm','fictional accepted E2E products')
git('init','-q');git('config','user.name','Fixture');git('config','user.email','fixture@example.invalid');commit()
logs=work/'cli';logs.mkdir();step=[]
def cache(label,rows):
 out=work/label;(out/'raw').mkdir(parents=True);records=[]
 for row in rows:
  native=row['Startlist'].split('raceid=')[1];day=date(2026,12,int(row['Date'].split('/')[1])).isoformat();b=source_html(native,row['Sex'],day,row['Distance'],day=='2026-12-13')
  if row['Sex']=='L' and day=='2026-12-13':
   for i,label in [(1,b'Source One'),(2,b'Source Two'),(4,b'Source Four')]:b=b.replace(('Actor'+str(i)).encode(),label)
  path='raw/'+native+'-final.html';(out/path).write_bytes(b);records.append(dict(source_url=row['Startlist'],source_file=path,source_sha256=hashlib.sha256(b).hexdigest()))
 (out/'report.json').write_bytes(q.enc({'races':records}));return out,q.snapshot_report(out/'report.json')
def cli(label,cache_pair,extra=(),success=True):
 out=work/label;cmd=[sys.executable,'-B',str(repo/'elo/python/alpine/polars/alpine_results_update.py'),'--schedule',str(accepted/'races.csv'),'--men-chrono',str(accepted/'men_chrono.csv'),'--ladies-chrono',str(accepted/'ladies_chrono.csv'),'--aliases',str(accepted/'fis_identity_aliases.csv'),'--as-of','2026-12-13','--output-root',str(out),'--acquisition-cache',str(cache_pair[0]),'--acquisition-cache-sha256',cache_pair[1],*map(str,extra)]
 p=subprocess.run(cmd,cwd=repo,capture_output=True,timeout=35);(logs/(label+'.stdout')).write_bytes(p.stdout);(logs/(label+'.stderr')).write_bytes(p.stderr);(logs/(label+'.argv.json')).write_bytes(q.enc(cmd));require((p.returncode==0)==success,label+' CLI unexpected exit '+str(p.returncode)+' '+p.stderr.decode()[-3000:]);report=q.read(out/'report.json');step.append(dict(step=label,exit=p.returncode,status=report['status']));return report,out

a=schedule();boot=f.bootstrap(work,accepted,a);initial_cache=cache('cache-initial',a);first,initial=cli('initial',initial_cache,['--participation-bootstrap',boot[0],'--participation-bootstrap-sha256',boot[1]]);part.apply_candidate(promotion=initial/'participation/promotion',accepted=accepted,expected_report_sha256=first['participation_promotion_sha256']);commit()
fields=['sex','fis_competitor_id','fis_code','fis_name','canonical_id','canonical_name'];aliases=[]
for sex,prefix in [('M',1000),('L',2000)]:
 for i in range(1,5):
  if sex=='L' and i in (1,2,4):continue
  aliases.append(dict(sex=sex,fis_competitor_id=str(prefix+i),fis_code=str(prefix+i),fis_name='Actor'+str(i),canonical_id=str(i),canonical_name='Actor'+str(i)))
write_csv(accepted/'fis_identity_aliases.csv',fields,aliases)
row=dict.fromkeys(SEED_FIELDS_WITH_LOCAL_ID,'');row.update(Name='Actor4',Country='USA',Sex='M',LocalID='4',Aliases='[]');row['A-tier']='0';write_csv(accepted/'athlete_registry.csv',SEED_FIELDS_WITH_LOCAL_ID,[row])
rows=schedule(True);second_cache=cache('cache-second',rows);all_rows=list(rows);control_rows=[r for r in rows if not(r['Sex']=='L' and r['Date']=='12/13/2026')];write_csv(accepted/'races.csv',list(rows[0]),control_rows);commit()
control,control_out=cli('control-M',second_cache);control_men=(control_out/'participation/promotion/men_chrono.csv').read_bytes()
write_csv(accepted/'races.csv',list(rows[0]),all_rows);commit();before={n:(accepted/n).read_bytes() for n in part.PRODUCTS}
legacy,legacy_out=cli('legacy',second_cache,success=False);require('IdentityError' in legacy['error'] and 'Source ' in legacy['error'],'legacy must retain identityfailure');require(before=={n:(accepted/n).read_bytes() for n in part.PRODUCTS},'legacy changed accepted state')
queue=repo/q.QUEUE_TARGET
pending,pending_out=cli('pending',second_cache,['--registry-queue',queue]);require(pending['status']=='candidate','partial candidate status');acq=q.read(pending_out/'acquisition/report.json');require(acq['requires_rating_performance_view_migration'] is True,'expected expanded native performance warning')
source=pending_out/'participation/registry-intake/report.json';source_report=q.read(source)
raw=q.apply_raw(source,pending['registry_intake_sha256']);(work/'pending-raw.json').write_bytes(q.enc(raw));promotion=pending_out/'participation/promotion';applied=part.apply_candidate(promotion=promotion,accepted=accepted,expected_report_sha256=pending['participation_promotion_sha256']);(work/'pending-apply.json').write_bytes(q.enc(applied));commit()
require((accepted/'ladies_chrono.csv').read_bytes()==before['ladies_chrono.csv'],'pending whole L component changed');require((accepted/'men_chrono.csv').read_bytes()==control_men,'unaffected M differs from full original control')
final=q.finalize(report_path=source,expected_sha=pending['registry_intake_sha256'],published=git('rev-parse','HEAD'),remote=git('rev-parse','HEAD'),accepted=accepted,output=work/'pending-publication.json',promotion=promotion,application=work/'pending-apply.json',raw_application=work/'pending-raw.json');require(final['canonical_rating']['rated_accepted_rows']==3,'expected actual independent M rows')
occ_before=sum(len(i['occurrences']) for i in q.queue.load_store(queue)['items']);ledger_before=q.read(repo/q.RAW_TARGET);state_before={n:(accepted/n).read_bytes() for n in part.PRODUCTS}
repeat,repeat_out=cli('pending-repeat',second_cache,['--registry-queue',queue]);require(repeat['status']=='identity_pending','pending repeat should retain held component');q.apply_raw(repeat_out/'participation/registry-intake/report.json',repeat['registry_intake_sha256']);commit();require(state_before=={n:(accepted/n).read_bytes() for n in part.PRODUCTS},'pending repeat changed rated products');require(occ_before==sum(len(i['occurrences']) for i in q.queue.load_store(queue)['items']),'pending repeat duplicated raw appearances');require(ledger_before==q.read(repo/q.RAW_TARGET),'pending repeat changed raw context')
# Simulate user-accepted ADDITIVE source configuration in this isolated fixture.
# Do not approve queue items or manufacture catalogue/state initialization.
alias_before=(accepted/'fis_identity_aliases.csv').read_bytes()
for i,label in [(1,'Source One'),(2,'Source Two'),(4,'Source Four')]:
 aliases.append(dict(sex='L',fis_competitor_id=str(2000+i),fis_code=str(2000+i),fis_name=label,canonical_id=str(i),canonical_name='Actor'+str(i)))
write_csv(accepted/'fis_identity_aliases.csv',fields,aliases)
require((accepted/'fis_identity_aliases.csv').read_bytes().startswith(alias_before),'old alias prefix changed')
commit()
resumed,resumed_out=cli('resumed',second_cache,['--registry-queue',queue]);source2=resumed_out/'participation/registry-intake/report.json';raw2=q.apply_raw(source2,resumed['registry_intake_sha256']);(work/'resumed-raw.json').write_bytes(q.enc(raw2));promotion2=resumed_out/'participation/promotion';applied2=part.apply_candidate(promotion=promotion2,accepted=accepted,expected_report_sha256=resumed['participation_promotion_sha256']);(work/'resumed-apply.json').write_bytes(q.enc(applied2));commit();require((accepted/'men_chrono.csv').read_bytes()==control_men,'configuration resumption changed M');require((accepted/'ladies_chrono.csv').read_bytes().startswith(before['ladies_chrono.csv']),'L history prefix replaced')
final2=q.finalize(report_path=source2,expected_sha=resumed['registry_intake_sha256'],published=git('rev-parse','HEAD'),remote=git('rev-parse','HEAD'),accepted=accepted,output=work/'resumed-publication.json',promotion=promotion2,application=work/'resumed-apply.json',raw_application=work/'resumed-raw.json')
closed={n:(accepted/n).read_bytes() for n in part.PRODUCTS};noop,noop_out=cli('final-noop',second_cache,['--registry-queue',queue]);require(noop['status']=='no_changes' and closed=={n:(accepted/n).read_bytes() for n in part.PRODUCTS},'final repeat changed state');require(occ_before==sum(len(i['occurrences']) for i in q.queue.load_store(queue)['items']),'resumption duplicated occurrences');require(len(q.read(repo/q.RAW_TARGET)['contexts'])==2,'raw native context count')
require(final2['canonical_rating']['rated_accepted_rows']==3,'expected exactly three resumed L classified rows')
result=dict(status='THREE_ADDITIVE_ALIASES_NORMAL_CLI_RESUMPTION_E2E_PASS',steps=step,raw_appearances=occ_before,raw_contexts=2,fixture_aliases_added=3,independent_rated_rows=3,resumed_rated_rows=final2['canonical_rating']['rated_accepted_rows'],legacy_still_fails=True,default_flag_unchanged=True,pending_repeat_idempotent=True,configuration_resume_duplicate_free=True,no_queue_approval=True,unaffected_men_exact_control=True,expanded_acquisition_warning_preserved=True,receipts=['pending-publication.json','resumed-publication.json'],limitations=['All fictional inputs/authority; HTTP replaced by supported exact cache','Real normal CLI/parsers/identity/queue/transition/persistence/finalreceipt; no hostedworkflow/deployment/realdata/model-fit claim'])
(work/'RESULT.json').write_bytes(q.enc(result));print(json.dumps(result))
'''


class AdditiveAliasesNormalCLI(unittest.TestCase):
    def test_three_aliases_resume_once_preserving_independent_men(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            repo = root / "repo"
            alpine = repo / "elo/python/alpine/polars"
            shared = repo / "elo/python/ski/polars"
            alpine.mkdir(parents=True)
            shared.mkdir(parents=True)
            # Reuse the existing maintained integration fixture and real normal
            # code; copy source files only, never any checkout data directory.
            for source in Path(__file__).parent.glob("*.py"):
                shutil.copyfile(source, alpine / source.name)
            for name in ("athlete_identity_queue.py", "athlete_registry_tools.py",
                         "cross_country_athlete_registry.py", "cross_country_prediction_sources.py"):
                shutil.copyfile(queue.SHARED / name, shared / name)
            env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", PYTHONPATH=str(alpine),
                       GIT_NO_LAZY_FETCH="1", GIT_NO_REPLACE_OBJECTS="1",
                       GIT_ALLOW_PROTOCOL="", GIT_TERMINAL_PROMPT="0")
            process = subprocess.run([sys.executable, "-B", "-c", SCENARIO, str(root), str(repo)],
                                     cwd=repo, env=env, capture_output=True, text=True, timeout=40)
            self.assertEqual(process.returncode, 0, process.stdout + process.stderr)
            result = json.loads((root / "RESULT.json").read_text())
            self.assertEqual(result["status"], "THREE_ADDITIVE_ALIASES_NORMAL_CLI_RESUMPTION_E2E_PASS")
            self.assertEqual(result["fixture_aliases_added"], 3)
            self.assertEqual(result["resumed_rated_rows"], 3)
            self.assertTrue(result["no_queue_approval"])
            self.assertTrue(result["configuration_resume_duplicate_free"])
            print(json.dumps(result, sort_keys=True))

    def test_six_exact_source_aliases_and_inverse_negatives(self):
        expected = [
            ("L", "165766", "56253", "HUBER Katharina", "1324", "Katharina Huber"),
            ("L", "196595", "516530", "GOOD Nicole", "3782", "Nicole Good"),
            ("L", "271428", "225870", "BUTLER Molly", "5502", "Molly Butler"),
            ("M", "219621", "502433", "HANSSON William", "5403", "William Hansson"),
            ("M", "220252", "92776", "ZLATKOV Kalin", "5546", "Kalin Zlatkov"),
            ("M", "220871", "512466", "MAECHLER Reto", "5664", "Reto Mächler"),
        ]
        fields = ["sex", "fis_competitor_id", "fis_code", "fis_name", "canonical_id", "canonical_name"]
        accepted_config = Path(__file__).parent / "excel365/fis_identity_aliases.csv"
        candidate = accepted_config.read_bytes()
        rows = list(csv.DictReader(io.StringIO(candidate.decode())))
        for values in expected:
            self.assertIn(dict(zip(fields, values)), rows)
        self.assertNotIn(("M", "158651"), [(r["sex"], r["fis_competitor_id"]) for r in rows])
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "input"
            output = root / "output"
            source.mkdir()
            output.mkdir()
            def write(path, columns, records):
                with path.open("w", newline="") as handle:
                    writer = csv.DictWriter(handle, fieldnames=columns, lineterminator="\n")
                    writer.writeheader()
                    writer.writerows(records)
            for sex, label in [("M", "men"), ("L", "ladies")]:
                metadata = {(r["canonical_id"], r["canonical_name"]) for r in rows if r["sex"] == sex}
                write(source / (label + ".csv"), ["ID", "Skier", "Nation", "Date"],
                      [dict(ID=i, Skier=n, Nation="", Date="") for i, n in sorted(metadata)])
            # Metadata labels only: no rating/Birthday/state columns are created.
            raw = [dict(sex=v[0], fis_competitor_id=v[1], fis_code=v[2], name=v[3], nation="") for v in expected]
            write(source / "raw.csv", list(raw[0]), raw)
            (source / "aliases.csv").write_bytes(candidate)
            def run(label):
                return subprocess.run([sys.executable, "-B", str(Path(__file__).parent / "alpine_results_identity.py"),
                                       "--results", str(source / "raw.csv"), "--men-chrono", str(source / "men.csv"),
                                       "--ladies-chrono", str(source / "ladies.csv"), "--aliases", str(source / "aliases.csv"),
                                       "--output-dir", str(output / label)], capture_output=True, text=True, timeout=10)
            positive = run("positive")
            self.assertEqual(positive.returncode, 0, positive.stdout + positive.stderr)
            with (output / "positive/mapped_results.csv").open() as handle:
                mapped = list(csv.DictReader(handle))
            self.assertEqual([(r["canonical_athlete_id"], r["identity_match_method"]) for r in mapped],
                             [(v[4], "reviewed_alias") for v in expected])
            raw[0]["fis_code"] = "999999"
            write(source / "raw.csv", list(raw[0]), raw)
            wrong_code = run("wrong-code")
            self.assertNotEqual(wrong_code.returncode, 0)
            self.assertIn("FIS identity changed for alias", wrong_code.stderr)
            raw[0]["fis_code"] = "56253"
            write(source / "raw.csv", list(raw[0]), raw)
            wrong = [dict(r) for r in rows]
            next(r for r in wrong if r["fis_competitor_id"] == "165766")["canonical_id"] = "3782"
            write(source / "aliases.csv", fields, wrong)
            inverse = run("wrong-canonical-name")
            self.assertNotEqual(inverse.returncode, 0)
            self.assertIn("does not belong to ID", inverse.stderr)
            write(source / "aliases.csv", fields, rows + [dict(zip(fields, expected[0]))])
            duplicate = run("duplicate-native")
            self.assertNotEqual(duplicate.returncode, 0)
            self.assertIn("duplicate alias", duplicate.stderr)



if __name__ == "__main__":
    unittest.main()
