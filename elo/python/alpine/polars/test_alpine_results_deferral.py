"""Tiny retained-evidence simulations; no HTTP, histories, ratings or promotion."""
import base64
from dataclasses import asdict
from datetime import date
import hashlib,json,os,tempfile,unittest,subprocess
from pathlib import Path
from unittest.mock import patch
from alpine_results_gap import MissingRace
import alpine_results_deferral as evidence
from alpine_results_update import build_results_update,TwoRunViewMigrationRequired

GAP=MissingRace('2026-12-06','L',2027,8,'Fixture','NOR','Slalom','https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=123')
ENV={'GITHUB_REPOSITORY':'syverjohansen/blog','GITHUB_WORKFLOW_REF':'syverjohansen/blog/.github/workflows/alpine-site-data-update.yml@refs/heads/main','GITHUB_SHA':'b'*40,'GITHUB_RUN_ID':'123','GITHUB_RUN_ATTEMPT':'1'}


def write(path,value):
 path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(value,sort_keys=True))


def fixture(root):
 paths={name:root/(name+'.csv') for name in ('schedule','men_chrono','ladies_chrono','aliases')}
 for role,path in paths.items():path.write_text('synthetic accepted metadata '+role+'\n')
 return paths


def acquisition(root,mode=None):
 folder=root/'acquisition';source=folder/'sources/L-123.html';source.parent.mkdir(parents=True,exist_ok=True);source.write_bytes(b'<html>synthetic retained source; not a fetched page</html>');sha=hashlib.sha256(source.read_bytes()).hexdigest()
 observations=[{'result_status':'FINISHED','elo_eligible':True},{'result_status':'DNF1','elo_eligible':True},{'result_status':'DNS1','elo_eligible':False}]
 view={'schema_version':'nordicnumbers.alpine-two-run-observations/v1','event':asdict(GAP),'source_url':GAP.results_url,'source_sha256':sha,'observations':observations,'rating_inputs':observations[:2],'classified_performance':[{'place':1}],'status_counts':{'FINISHED':1,'DNF1':1,'DNS1':1},'rating_generation_performed':False,'requires_rating_performance_view_migration':True,'publication_ready':False}
 report={'schema_version':'nordicnumbers.alpine-results-backfill/v1','as_of':'2026-12-06','completed_schedule_races':1,'acquired_race_count':1,'acquired_result_rows':1,'identity_status':'unmapped','requires_rating_performance_view_migration':True,'rating_publication_ready':False,'races':[dict(date=GAP.date,sex=GAP.sex,season=GAP.season,race=GAP.race,source_url=GAP.results_url,source_sha256=sha,result_rows=1,output_file='L-2027-008.csv',source_file='sources/L-123.html')],'two_run_observation_views':[dict(event=asdict(GAP),file='two-run/L-2027-008.json',status_counts=view['status_counts'],classified_performance_rows=1,participation_rows=3,elo_eligible_rows=2)]}
 if mode=='counts':report['two_run_observation_views'][0]['elo_eligible_rows']=3
 if mode=='retag':view['event']=dict(view['event'],date='2026-12-05')
 if mode=='duplicate':report['two_run_observation_views']*=2
 if mode=='effects':view['rating_generation_performed']=True
 if mode=='schema':view['schema_version']='foreign-view'
 if mode=='asof':report['as_of']='2026-12-05'
 if mode=='bool':view['status_counts']['DNF1']=True
 if mode=='empty-expansion':view['rating_inputs']=observations[:1]
 write(folder/'two-run/L-2027-008.json',view);write(folder/'report.json',report)
 for name in ('results.csv','L-2027-008.csv'):(folder/name).write_text('synthetic classified row\n')
 if mode=='source':source.write_bytes(b'changed source')
 if mode=='missing-view':(folder/'two-run/L-2027-008.json').unlink()
 if mode=='traversal':report['races'][0]['source_file']='../outside.html';write(folder/'report.json',report)
 if mode=='changed-report':write(folder/'report.json',dict(report,acquired_result_rows=999))
 return report


def synthetic_baseline():
 raw=b'synthetic committed schedule: 87 races\n'
 return {'source_repository':'syverjohansen/ski','source_revision':'a'*40,'schedule':{'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest(),'git_blob_sha1':hashlib.sha1(b'blob '+str(len(raw)).encode()+b'\0'+raw).hexdigest()}}


class DeferralTests(unittest.TestCase):
 def exercise(self,mode=None,*,env=None):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);paths=fixture(root);baseline=synthetic_baseline();baseline_path=root/'baseline.json';write(baseline_path,baseline);paths['schedule'].write_text('synthetic validated staged schedule: 88 races\n');before=evidence.snapshot_inputs(paths);out=root/'out'
   def acquire(**kwargs):
    report=acquisition(out,mode)
    if mode=='accepted-change':paths['men_chrono'].write_text('changed')
    if mode=='staged-change':paths['schedule'].write_text('changed staged')
    if mode=='baseline-change':write(baseline_path,dict(baseline,source_revision='f'*40))
    return report
   source={'repository':'syverjohansen/ski','revision':'a'*40,'modules':{n:evidence.snapshot(Path(evidence.__file__).with_name(n))['sha256'] for n in evidence.MODULES}}
   with patch.dict(os.environ,env or ENV,clear=True),patch.object(evidence,'source_identity',return_value=source),patch.object(evidence,'capture_committed_baseline',return_value=baseline),patch('alpine_results_update.find_missing_races',return_value=([GAP],1)),patch('alpine_results_update.acquire_backfill',side_effect=acquire),patch('alpine_results_update.map_identities',side_effect=AssertionError('identity prohibited')) as identity,patch('alpine_results_update.replay_results',side_effect=AssertionError('rating math prohibited')) as replay,patch('alpine_results_update.promote_results',side_effect=AssertionError('promotion prohibited')) as promote:
    with self.assertRaises(TwoRunViewMigrationRequired):build_results_update(schedule=paths['schedule'],men_chrono=paths['men_chrono'],ladies_chrono=paths['ladies_chrono'],aliases=paths['aliases'],as_of=date(2026,12,6),output_root=out,committed_baseline=baseline_path if mode!='missing-baseline' else None)
    identity.assert_not_called();replay.assert_not_called();promote.assert_not_called()
   blocked=json.loads((out/'report.json').read_text());receipt=out/'migration-deferral.json'
   if mode or env:
    self.assertFalse(receipt.exists());self.assertIn('deferral_evidence_error',blocked);return
   doc=json.loads(receipt.read_text());self.assertEqual(doc['schema_version'],evidence.SCHEMA);self.assertEqual(doc['status'],'migration_deferred')
   self.assertEqual(doc['source'],source)
   self.assertEqual(doc['committed_baseline'],baseline);self.assertNotEqual(doc['inputs']['schedule']['sha256'],baseline['schedule']['sha256']);self.assertEqual(doc['inputs']['schedule'],before['schedule'])
   self.assertEqual(doc['effects'],evidence.EFFECTS);self.assertTrue(all(v is False for v in doc['effects'].values()))
   self.assertEqual(doc['accepted_inputs'],{k:before[k] for k in ('men_chrono','ladies_chrono')});self.assertEqual(evidence.snapshot_inputs(paths),before)
   self.assertEqual(doc['acquisition']['deferred_events'],[asdict(GAP)])
   report=doc['acquisition']['report'];body=base64.b64decode(report['content_base64'],validate=True);self.assertEqual(body,(out/report['file']).read_bytes());self.assertEqual(hashlib.sha256(body).hexdigest(),report['sha256']);self.assertEqual(len(body),report['bytes'])
   self.assertEqual(blocked['migration_deferral'],{'file':'migration-deferral.json',**evidence.snapshot(receipt)})
   self.assertFalse((out/'promotion').exists());self.assertFalse((out/'replay').exists())
 def test_authenticated_evidence_does_not_turn_guard_into_success(self):self.exercise()
 def test_invalid_acquisition_never_seals_typed_deferral(self):
  for mode in ('counts','retag','duplicate','effects','schema','asof','bool','empty-expansion','source','missing-view','traversal','changed-report'):
   with self.subTest(mode=mode):self.exercise(mode)
 def test_changed_accepted_inputs_never_seal_deferral(self):self.exercise('accepted-change')
 def test_baseline_and_staged_mutations_never_seal(self):
  for mode in ('baseline-change','staged-change','missing-baseline'):
   with self.subTest(mode=mode):self.exercise(mode)
 def test_unbound_run_never_seals_deferral(self):self.exercise(env=dict(ENV,GITHUB_RUN_ID=''))
 def test_consumed_snapshot_changed_during_read_rejects(self):
  with tempfile.TemporaryDirectory() as directory:
   path=Path(directory)/'data';path.write_bytes(b'123')
   real=os.fstat;calls=[]
   def drift(fd):
    value=real(fd);calls.append(fd)
    if len(calls)==1:path.write_bytes(b'4567')
    return value
   with patch.object(os,'fstat',drift),self.assertRaises(evidence.DeferralEvidenceError):evidence.snapshot(path)
 def test_no_symlink_or_hardlink_snapshot(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);path=root/'data';path.write_bytes(b'123');link=root/'link';link.symlink_to(path)
   with self.assertRaises(evidence.DeferralEvidenceError):evidence.snapshot(link)
   link.unlink();os.link(path,link)
   with self.assertRaises(evidence.DeferralEvidenceError):evidence.snapshot(path)


class BaselineGitTests(unittest.TestCase):
 def test_actual_local_git_baseline_authentication_and_mutations(self):
  with tempfile.TemporaryDirectory() as directory:
   root=Path(directory);repo=root/'repo';repo.mkdir()
   def git(*args):return subprocess.check_output(['git','-C',str(repo),*args],stderr=subprocess.DEVNULL)
   git('init');git('config','user.email','fixture@example.invalid');git('config','user.name','Fixture')
   module=repo/'elo/python/alpine/polars/alpine_results_deferral.py';module.parent.mkdir(parents=True);module.write_text('synthetic module')
   schedule=repo/evidence.SCHEDULE_PATH;schedule.parent.mkdir();schedule.write_bytes(b'87 synthetic rows\n')
   git('add','.');git('commit','-m','synthetic baseline')
   with patch.object(evidence,'__file__',str(module)):
    baseline=evidence.capture_committed_baseline();schedule.write_bytes(b'88 synthetic staged rows\n')
    sidecar=root/'baseline.json';write(sidecar,baseline);before=evidence.snapshot(sidecar);source={'revision':baseline['source_revision']}
    self.assertEqual(evidence.validate_committed_baseline(sidecar,before,source),baseline)
    self.assertNotEqual(evidence.snapshot(schedule)['sha256'],baseline['schedule']['sha256'])
    for key,value in [('bytes',True),('bytes',999),('sha256','f'*64),('git_blob_sha1','f'*40)]:
     changed=json.loads(json.dumps(baseline));changed['schedule'][key]=value;write(sidecar,changed)
     with self.subTest(key=key),self.assertRaises(evidence.DeferralEvidenceError):evidence.validate_committed_baseline(sidecar,evidence.snapshot(sidecar),source)
    for field,value in [('source_revision','f'*40),('source_repository','foreign/repo'),('extra',False)]:
     changed=dict(baseline);changed[field]=value;write(sidecar,changed)
     with self.subTest(field=field),self.assertRaises(evidence.DeferralEvidenceError):evidence.validate_committed_baseline(sidecar,evidence.snapshot(sidecar),source)
