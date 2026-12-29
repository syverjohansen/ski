"""Cached actual normal CLI -> queue/state/rating/writer -> accepted readback.

All provider bodies, histories and review decisions are fictional and isolated.
No transformation, identity, queue, rating or persistence implementation is mocked.
"""
import json
from contextlib import nullcontext
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCENARIO = r'''
import copy,json,subprocess,sys,os
short = os.environ.get('C_FINALIZER_ONLY') == '1'
from pathlib import Path
from bs4 import BeautifulSoup
import alpine_registry_queue as q
import alpine_results_participation as p
from alpine_result_observations import RESOLUTIONS,PHASE,PROFILE
from test_alpine_participation_integration import NormalParticipationIntegrationTest,source_html,write_csv
from cross_country_athlete_registry import SEED_FIELDS_WITH_LOCAL_ID
root,repo=map(Path,sys.argv[1:]);al=repo/'elo/python/alpine/polars';accepted=al/'excel365';accepted.mkdir()
f=NormalParticipationIntegrationTest();(root/'seed').mkdir();seed=f.fixture(root/'seed')
for path in seed.glob('*.csv'):(accepted/path.name).write_bytes(path.read_bytes())
def git(*a):return q.git(repo,*a)
def commit():
 git('add','.')
 if git('diff','--cached','--name-only'):git('commit','-qm','fictional accepted inputs/products')
git('init','-q');git('config','core.hooksPath','/dev/null');git('config','user.name','Fixture');git('config','user.email','fixture@example.test');commit()
def cache(label,bodies):
 path=root/('cache-'+label);(path/'raw').mkdir(parents=True)
 races=[]
 for url,body in bodies.items():
  native=url.split('raceid=')[1];member='raw/'+native+'-final.html';(path/member).write_bytes(body)
  races.append(dict(source_url=url,source_file=member,source_sha256=p.digest(body)))
 (path/'report.json').write_bytes(p.encoded(dict(races=races)))
 return path,p.snapshot(path/'report.json')
def cli(label,bodies,normalize=False,resolution=None,bootstrap=None):
 cached,pin=cache(label,bodies);out=root/label
 args=[sys.executable,'-B',str(al/'alpine_results_update.py'),'--schedule',str(accepted/'races.csv'),'--men-chrono',str(accepted/'men_chrono.csv'),'--ladies-chrono',str(accepted/'ladies_chrono.csv'),'--aliases',str(accepted/'fis_identity_aliases.csv'),'--as-of','2026-12-13','--output-root',str(out),'--acquisition-cache',str(cached),'--acquisition-cache-sha256',pin]
 if bootstrap:args+=['--participation-bootstrap',str(bootstrap[0]),'--participation-bootstrap-sha256',bootstrap[1]]
 if normalize:args+=['--normalize-source-observations','--registry-queue',str(repo/q.QUEUE_TARGET)]
 if resolution:args+=['--source-result-resolutions',str(resolution)]
 result=subprocess.run(args,cwd=repo,capture_output=True,text=True)
 if result.returncode:raise AssertionError(label+': '+result.stdout+result.stderr)
 return out,json.loads((out/'report.json').read_bytes())
def apply(out,report):
 raw_application=None;application=None;promotion=None
 if report.get('registry_intake_sha256'):
  source=out/'participation/registry-intake/report.json';raw=q.apply_raw(source,report['registry_intake_sha256']);raw_application=out/'raw-application.json';raw_application.write_bytes(q.enc(raw))
 if report.get('participation_promotion_sha256'):
  promotion=out/'participation/promotion';applied=p.apply_candidate(promotion=promotion,accepted=accepted,expected_report_sha256=report['participation_promotion_sha256']);application=out/'application.json';application.write_bytes(q.enc(applied))
 commit()
 if raw_application is not None:
  # Offline deployment boundary supplies matching fictional Git revision only.
  # Actual source/apply/product correspondence and receipt writer are exercised.
  q.finalize(report_path=source,expected_sha=report['registry_intake_sha256'],published=git('rev-parse','HEAD'),remote=git('rev-parse','HEAD'),accepted=accepted,output=out/'PUBLICATION-RECEIPT.json',promotion=promotion,application=application,raw_application=raw_application)
rows=f.schedule(accepted);boot=f.bootstrap(root,accepted,rows)
bodies={r['Startlist']:source_html(r['Startlist'].split('raceid=')[1],r['Sex'],'2026-12-12',r['Distance']) for r in rows}
out,report=cli('initial',bodies,bootstrap=boot);apply(out,report)
fields=['sex','fis_competitor_id','fis_code','fis_name','canonical_id','canonical_name']
aliases=[dict(sex=sex,fis_competitor_id=str(prefix+i),fis_code=str(prefix+i),fis_name='Actor'+str(i),canonical_id=str(i),canonical_name='Actor'+str(i)) for sex,prefix in [('M',1000),('L',2000)] for i in range(1,5)]
write_csv(accepted/'fis_identity_aliases.csv',fields,aliases)
rows=f.schedule(accepted,True);commit()
bodies={r['Startlist']:source_html(r['Startlist'].split('raceid=')[1],r['Sex'],'2026-12-13',r['Distance'],True) for r in rows if r['Date']=='12/13/2026'}
control,control_report=cli('control',bodies)
expected={n:(control/'participation/promotion'/n).read_bytes() for n in p.PRODUCTS[:2]}
male=next(u for u in bodies if '9002' in u)
if not short:
 soup=BeautifulSoup(bodies[male],'html.parser');first=soup.select_one('#events-info-results .table-row');first.insert_after(copy.copy(first))
 duplicates={**bodies,male:str(soup).encode()}
 out,report=cli('duplicates',duplicates,True)
 assert report['status']=='candidate'
 accounting=q.read(out/'participation/registry-intake/report.json');assert accounting['observation_profile']==PROFILE and accounting['source_appearance_count']==len(accounting['entrants'])==8 and accounting['physical_source_occurrence_count']==9 and accounting['auxiliary_phase_occurrence_count']==0
 for n in p.PRODUCTS[:2]:assert (out/'participation/promotion'/n).read_bytes()==expected[n]
 normal=json.loads((out/'acquisition/normalization/9002.json').read_bytes());assert normal['exact_duplicate_occurrences']==1
 assert sum(len(v['source_occurrences']) for g in normal['groups'] for v in g['variants'].values())==6
# Unknown M identity + conflicting result are independent review dimensions.
write_csv(accepted/'fis_identity_aliases.csv',fields,[r for r in aliases if not(r['sex']=='M' and r['canonical_id']=='4')])
registry=dict.fromkeys(SEED_FIELDS_WITH_LOCAL_ID,'');registry.update(Name='Actor4',Country='USA',Sex='M',LocalID='4',Aliases='[]');registry['A-tier']='0'
write_csv(accepted/'athlete_registry.csv',SEED_FIELDS_WITH_LOCAL_ID,[registry]);commit()
soup=BeautifulSoup(bodies[male],'html.parser');target=next(r for r in soup.select('#events-info-results .table-row') if 'competitorid=1004' in r['href']);other=copy.copy(target);other.select_one('.g-row').find_all('div',recursive=False)[0].string='8';target.insert_after(other)
conflict={**bodies,male:str(soup).encode()};before=(accepted/'men_chrono.csv').read_bytes()
out,report=cli('conflict',conflict,True);apply(out,report)
partition=q.read(out/'participation/registry-intake/report.json')['normalized_outcome_counts'];assert partition==dict(resolved_eligible=6,resolved_nonstarter=1,unresolved=1)
assert (accepted/'men_chrono.csv').read_bytes()==before
assert (accepted/'ladies_chrono.csv').read_bytes()==expected['ladies_chrono.csv']
ledger=q.read(repo/q.RAW_TARGET);held=next(c for c in ledger['contexts'] if c['event']['sex']=='M');assert held['event']['source_result_hold']
target=next(r for r in held['rows'] if r['fis_competitor_id']=='1004');assert target['official_place'] is None and len(target['result_alternatives'])==2
if short:
 publication=out/'PUBLICATION-RECEIPT.json';saved_publication=publication.read_bytes();receipt=q.read(publication)
 source=out/'participation/registry-intake/report.json';saved_source=source.read_bytes();source_value=q.read(source)
 fields=('observation_profile','source_appearance_count_semantics','physical_source_occurrence_count','auxiliary_phase_occurrence_count','normalized_outcome_counts')
 assert {k:receipt[k] for k in fields}=={k:source_value[k] for k in fields}
 assert receipt['source_appearance_count']==8 and receipt['physical_source_occurrence_count']==9 and receipt['normalized_outcome_counts']==dict(resolved_eligible=6,resolved_nonstarter=1,unresolved=1)
 assert len(receipt['accepted_intake_products'])==2 and len(receipt['canonical_rating']['accepted_history_products'])==2 and len(receipt['canonical_rating']['accepted_participation_products'])==3
 def finalize_again():
  return q.finalize(report_path=source,expected_sha=q.snapshot_report(source),published=git('rev-parse','HEAD'),remote=git('rev-parse','HEAD'),accepted=accepted,output=publication,promotion=out/'participation/promotion',application=out/'application.json',raw_application=out/'raw-application.json')
 for bad in ({**source_value,'observation_profile':'unknown'}, {**source_value,'normalized_outcome_counts':dict(resolved_eligible=6,resolved_nonstarter=1,unresolved=99)}, {**source_value,'physical_source_occurrence_count':9.0}):
  source.write_bytes(q.enc(bad))
  try:
   try:finalize_again()
   except ValueError as exc:assert 'normalized' in str(exc)
   else:raise AssertionError('corrupted profile/accounting reached final writer')
   assert publication.read_bytes()==saved_publication
  finally:source.write_bytes(saved_source)
 finalize_again();assert publication.read_bytes()==saved_publication
 assert (accepted/'men_chrono.csv').read_bytes()==before and (accepted/'ladies_chrono.csv').read_bytes()==expected['ladies_chrono.csv']
 print(json.dumps(dict(status='passed',scenario='actual-normal-finalizer-profile-persistence',real_cli=True,all_product_roles=True,metadata_roundtrip=True,repeat_byte_idempotent=True,unknown_profile_and_bad_counts_rejected=True,unaffected_peers=True)))
 raise SystemExit(0)
out,report=cli('repeat-held',conflict,True);apply(out,report);assert (accepted/'men_chrono.csv').read_bytes()==before
queue=repo/q.QUEUE_TARGET;key=q.queue.identity_key(sector='AL',provider='FIS',sex='M',native_id='1004')
subprocess.run([sys.executable,'-B',str(q.SHARED/'athlete_identity_queue.py'),'decide','--queue',str(queue),'--item-id',q.queue.item_id(key),'--action','approve','--registry',str(accepted/'athlete_registry.csv'),'--local-id','4','--reason','fictional exact native/code binding only','--reviewer','fixture','--evidence','fixture://identity','--expected-sha256',q.digest(queue)],check=True);commit()
out,report=cli('identity-not-outcome',conflict,True);apply(out,report);assert (accepted/'men_chrono.csv').read_bytes()==before
# R1: retaining a ready corrected source C is NOT accepting its outcomes.
preview,preview_report=cli('corrected-preview',bodies,True);assert preview_report['status']=='source_result_pending';apply(preview,preview_report)
assert (accepted/'men_chrono.csv').read_bytes()==before and (accepted/'ladies_chrono.csv').read_bytes()==expected['ladies_chrono.csv']
preview_count=len(q.read(repo/q.RAW_TARGET)['contexts'])
preview,preview_report=cli('corrected-preview-repeat',bodies,True);assert preview_report['status']=='source_result_pending';apply(preview,preview_report)
assert len(q.read(repo/q.RAW_TARGET)['contexts'])==preview_count and (accepted/'men_chrono.csv').read_bytes()==before
# An accepted complete corrected SOURCE decision, never a Place/row choice.
resolution=accepted/'source-result-resolutions.json';resolution.write_bytes(p.encoded(dict(schema=RESOLUTIONS,decisions=[dict(event_id='FIS:AL:9002',phase=PHASE,held_source_sha256s=sorted([p.digest(conflict[male]),p.digest(bodies[male])]),corrected_source_sha256=p.digest(bodies[male]),reviewer='fictional-source-review',reason='Complete fictional source supersedes held variants',evidence=['fixture://complete-source'],decision='accept_complete_corrected_source')])));commit()
ladies=(accepted/'ladies_chrono.csv').read_bytes();out,report=cli('resumed',bodies,True,resolution);apply(out,report)
assert (accepted/'ladies_chrono.csv').read_bytes()==ladies
for n in p.PRODUCTS[:2]:assert (accepted/n).read_bytes()==expected[n]
assert len(q.read(repo/q.RAW_TARGET)['contexts'])>=3
closed={n:(accepted/n).read_bytes() for n in p.PRODUCTS};out,report=cli('noop',{},True);assert report['status']=='no_changes';assert closed=={n:(accepted/n).read_bytes() for n in p.PRODUCTS}
print(json.dumps(dict(status='passed',scenario='normal-cached-duplicates-conflict-corrected-source',actual_cli=True,actual_queue_rating_apply=True,identity_does_not_select_result=True,peer_parity=True,resumes_once=True,no_op=True)))
'''


class NormalDuplicateEndToEndTest(unittest.TestCase):
    def _run_scenario(self, finalizer_only=False):
        kept = os.environ.get('C_DUPLICATE_E2E_WORK_DIR')
        if kept:Path(kept).mkdir(parents=True, exist_ok=False)
        with (nullcontext(kept) if kept else tempfile.TemporaryDirectory()) as temporary:
            root = Path(temporary)
            repo = root / 'repo'
            al = repo / 'elo/python/alpine/polars'
            shared = repo / 'elo/python/ski/polars'
            al.mkdir(parents=True)
            shared.mkdir(parents=True)
            for path in Path(__file__).parent.glob('*.py'):
                shutil.copyfile(path, al / path.name)
            for name in ('athlete_identity_queue.py', 'athlete_registry_tools.py',
                         'cross_country_athlete_registry.py', 'cross_country_prediction_sources.py'):
                shutil.copyfile(Path(__file__).parent / '../../ski/polars' / name, shared / name)
            env = dict(os.environ, PYTHONPATH=str(al), PYTHONDONTWRITEBYTECODE='1',
                       GIT_NO_LAZY_FETCH='1', GIT_NO_REPLACE_OBJECTS='1', GIT_TERMINAL_PROMPT='0')
            env['C_FINALIZER_ONLY']='1' if finalizer_only else '0'
            result = subprocess.run([sys.executable, '-B', '-c', SCENARIO, str(root), str(repo)],
                                    cwd=repo, env=env, capture_output=True, text=True, timeout=40)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn('"status": "passed"', result.stdout)


    def test_cached_normal_cli_conflict_resolution_and_peer_preservation(self):
        self._run_scenario()

    def test_actual_finalizer_profile_persistence(self):
        self._run_scenario(finalizer_only=True)


if __name__ == '__main__':
    unittest.main()
