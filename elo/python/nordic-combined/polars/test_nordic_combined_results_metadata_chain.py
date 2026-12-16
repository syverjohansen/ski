"""Real CLI chain on fictional data, using the actual shared registry loader."""
from pathlib import Path
import csv,hashlib,json,os,shutil,subprocess,sys,tempfile,unittest

HERE=Path(__file__).resolve().parent
PRODUCERS=['nordic_combined_results_identity.py','nordic_combined_results_replay.py','nordic_combined_results_promote.py','nordic_combined_results_apply.py','nordic_combined_historical_metadata.py']
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()

class MetadataChainTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
  self.source=self.root/'elo/python/nordic-combined/polars';self.source.mkdir(parents=True)
  shared=Path(os.environ.get('NC_TEST_SHARED_SOURCE',str(HERE.parents[1]/'ski/polars')))
  target=self.root/'elo/python/ski/polars';target.mkdir(parents=True)
  for n in PRODUCERS:shutil.copyfile(HERE/n,self.source/n)
  for n in ['cross_country_athlete_registry.py','cross_country_prediction_sources.py']:shutil.copyfile(shared/n,target/n)
  self.accepted=self.source/'relay/excel365';self.accepted.mkdir(parents=True);self.ref=self.source/'excel365';self.ref.mkdir()
  self.fields=['Date','City','Country','Sex','Distance','RaceType','MassStart','Event','Place','Skier','Nation','ID','Season','Race','Birthday','Age','Exp','Pelo','Elo','Leg']
  for sex,name in [('M','men'),('L','ladies')]:self.write(self.accepted/f'{name}_chrono.csv',[self.history(sex,'1')],self.fields);self.write(self.ref/f'all_{sex}.csv',[],self.fields)
  for n in ['men_team_chrono.csv','team_sprint_chrono.csv']:self.write(self.accepted/n,[],['Date','Nation','Place','Sex','MemberIDs','TeamMembers','TeamSize'])
  self.write(self.source/'nordic_combined_results_identity_aliases.csv',[],['fis_competitor_id','fis_code','fis_name','canonical_sex','canonical_id','canonical_name'])
  self.registry=self.ref/'athlete_registry.csv';cols=['Name','Country','Sex','Birthday','A-tier','FirstrecordedAdate','FirstSkiSportID','LocalID','notes','FIScompetitorID','FIScode','FLGRID','Aliases']
  self.write(self.registry,[dict(zip(cols,['Fixture Athlete','Fixtureland','M','','','','','42','fictional fixture','901','123456','','[]']))],cols)
  self.event=dict(date='2026-12-11',sex='M',season='2027',race='6',event_kind='individual',race_type='IndividualCompact')
  self.row={**self.event,'championship':'0','distance':'5','city':'Fixture','country':'Fixtureland','place':'1','team_name':'','team_nation':'','member_order':'','fis_competitor_id':'901','fis_code':'123456','name':'ATHLETE Fixture','nation':'FIX'}
  self.inputs=self.root/'inputs';self.inputs.mkdir();self.results=self.inputs/'results.csv';self.write(self.results,[self.row],list(self.row))
  self.authorities=self.root/'authorities';self.authorities.mkdir();self.receipt=self.authorities/'authority.json';self.data=dict(schema='nordicnumbers.nc-historical-metadata/v1',execution_authorized=True,initialization_law='original-nc-metadata-required-base1300-exp0/v1',producer_sha256={n:sha(self.source/n) for n in PRODUCERS},event=self.event,descriptors=[dict(native='901',code='123456',qualification='source_corrob',metadata=dict(Date='2026-03-06',Sex='M',ID='42',Skier='Fixture Athlete',Nation='Fixtureland',Birthday='2000-01-01 00:00:00.000000'),source=dict(role='combined_raw_historical_metadata_only',path='elo/python/nordic-combined/polars/excel365/all_men_scrape.csv',blob='a'*40,blob_sha256='b'*64,blob_bytes=1000,header_sha256='c'*64,record=2,byte_offset=100,row_sha256='d'*64,Birthday_precision='fictional datetime',source_vintage='fictional only'))]);self.save_receipt()
  self.output=self.root/'output';self.output.mkdir();self.before=self.snapshot()
 def history(self,sex,actor,**kw):return {**dict.fromkeys(self.fields,''),**dict(Date='2026-03-01',Sex=sex,ID=actor,Skier='Accepted Name',Nation='Acceptedland',Season='2026',Race='1',Place='1',RaceType='Individual',Birthday='1990-01-01',Exp='9',Elo='1600',Pelo='1600'),**kw}
 def write(self,p,rows,fields):
  with p.open('w',newline='') as f:w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
 def save_receipt(self):self.receipt.write_text(json.dumps(self.data));self.receipt_sha=sha(self.receipt)
 def snapshot(self):return {p.name:p.read_bytes() for p in self.accepted.glob('*.csv')}
 def authority(self):return ['--historical-metadata-receipt',self.receipt,'--historical-metadata-sha256',self.receipt_sha]
 def common(self):return ['--men-history',self.accepted/'men_chrono.csv','--ladies-history',self.accepted/'ladies_chrono.csv','--men-reference-history',self.ref/'all_M.csv','--ladies-reference-history',self.ref/'all_L.csv']
 def teams(self):return ['--team-history',self.accepted/'men_team_chrono.csv','--team-sprint-history',self.accepted/'team_sprint_chrono.csv']
 def run_cli(self,stage,args,expected=0):
  p=subprocess.run([sys.executable,'-B',str(self.source/f'nordic_combined_results_{stage}.py'),*map(str,args)],capture_output=True,text=True,env={**os.environ,'PYTHONDONTWRITEBYTECODE':'1'},timeout=20)
  self.assertEqual(p.returncode,expected,p.stdout+p.stderr);return p
 def identity(self,receipt=True,expected=0):return self.run_cli('identity',['--results',self.results,*self.common(),'--aliases',self.source/'nordic_combined_results_identity_aliases.csv','--athlete-registry',self.registry,* (self.authority() if receipt else []),'--output-dir',self.output/'identity'],expected)
 def replay(self):self.run_cli('replay',['--mapped-results',self.output/'identity/mapped_results.csv',*self.common(),*self.teams(),*self.authority(),'--athlete-registry',self.registry,'--season','2027','--output-dir',self.output/'replay'])
 def promote(self,expected=0):
  report=self.output/'replay/replay_report.json';return self.run_cli('promote',['--replay-report',report,'--expected-report-sha256',sha(report),'--mapped-results',self.output/'identity/mapped_results.csv',*self.common(),*self.teams(),*self.authority(),'--athlete-registry',self.registry,'--expected-season','2027','--output-dir',self.output/'promotion'],expected)
 def apply(self,extra=None,expected=0):
  report=self.output/'promotion/report.json';return self.run_cli('apply',['--promotion-report',report,'--expected-report-sha256',sha(report),'--accepted-dir',self.accepted,'--approve-season','2027','--backup-root',self.output/'backups','--receipt',self.output/'application.json',*(extra if extra is not None else [*self.authority(),'--athlete-registry',self.registry])],expected)
 def actor(self):
  with (self.accepted/'men_chrono.csv').open() as f:return next(r for r in csv.DictReader(f) if r['ID']=='42' and r['Date']==self.event['date'])
 def test_full_actual_registry_cli_chain(self):
  self.identity();self.replay();self.promote();self.apply();r=self.actor();self.assertEqual(float(r['Pelo']),1300);self.assertEqual(r['Exp'],'1')
  app=json.loads((self.output/'application.json').read_text());self.assertEqual(app['promotion_evidence']['metadata_authority_inputs']['receipt']['sha256'],self.receipt_sha);self.assertEqual(app['promotion_evidence']['historical_metadata']['used_keys'],[['M','42']])
 def test_actual_loader_no_receipt_default_holds(self):self.identity(False,expected=2);self.assertEqual(self.snapshot(),self.before)
 def test_primary_precedence_full_chain(self):
  self.write(self.accepted/'men_chrono.csv',[self.history('M','42')],self.fields);self.identity();self.replay();self.promote();self.apply();r=self.actor();self.assertEqual(float(r['Pelo']),1600);self.assertEqual(r['Exp'],'10');self.assertEqual(r['Skier'],'Accepted Name')
 def test_rated_reference_precedence_full_chain(self):
  self.write(self.ref/'all_M.csv',[self.history('M','42',Elo='1725',Exp='15')],self.fields);self.identity();self.replay();self.promote();self.apply();r=self.actor();self.assertEqual(float(r['Pelo']),1725);self.assertEqual(r['Exp'],'16')
 def test_unexpected_replay_input_rejects_before_promotion(self):
  self.identity();self.replay();p=self.output/'replay/replay_report.json';j=json.loads(p.read_text());j['inputs']['/unexpected']='a'*64;p.write_text(json.dumps(j));self.promote(expected=1);self.assertEqual(self.snapshot(),self.before)
 def test_missing_replay_input_rejects(self):
  self.identity();self.replay();p=self.output/'replay/replay_report.json';j=json.loads(p.read_text());del j['inputs'][str(self.receipt.resolve())];p.write_text(json.dumps(j));self.promote(expected=1);self.assertEqual(self.snapshot(),self.before)
 def test_promotion_authority_missing_receipt_rejects_apply(self):
  self.identity();self.replay();self.promote();self.apply(extra=[],expected=1);self.assertEqual(self.snapshot(),self.before)
 def test_registry_tamper_rejects_apply(self):
  self.identity();self.replay();self.promote();self.registry.write_text(self.registry.read_text()+'\n');self.apply(expected=1);self.assertEqual(self.snapshot(),self.before)

 def test_default_known_actor_chain_no_new_authority(self):
  self.row.update(fis_competitor_id='902',fis_code='999999',name='Accepted Name')
  self.write(self.results,[self.row],list(self.row));self.identity(False)
  self.run_cli('replay',['--mapped-results',self.output/'identity/mapped_results.csv',*self.common(),*self.teams(),'--season','2027','--output-dir',self.output/'replay'])
  report=self.output/'replay/replay_report.json';j=json.loads(report.read_text());self.assertNotIn('metadata_authority_inputs',j);self.assertNotIn('historical_metadata',j)
  self.run_cli('promote',['--replay-report',report,'--expected-report-sha256',sha(report),'--mapped-results',self.output/'identity/mapped_results.csv',*self.common(),*self.teams(),'--expected-season','2027','--output-dir',self.output/'promotion'])
  self.apply(extra=[])
 def test_receipt_changed_after_replay_rejects_promotion(self):
  self.identity();self.replay();self.receipt.write_text(self.receipt.read_text()+' ');self.promote(expected=1);self.assertEqual(self.snapshot(),self.before)
 def test_unexpected_authority_entry_rejects_apply(self):
  self.identity();self.replay();self.promote();p=self.output/'promotion/report.json';j=json.loads(p.read_text());j['metadata_authority_inputs']['extra']={'file':'unexpected','sha256':'a'*64};p.write_text(json.dumps(j));self.apply(expected=1);self.assertEqual(self.snapshot(),self.before)
 def test_authority_cas_during_staging_rolls_back_all_histories(self):
  from unittest.mock import patch
  import nordic_combined_results_apply as module
  self.identity();self.replay();self.promote();report=self.output/'promotion/report.json'
  original=module._copy_and_sync;changed=[]
  def copying(a,b):
   original(a,b)
   if '.promotion.' in b.name and not changed:
    changed.append(True);self.receipt.write_text(self.receipt.read_text()+' ')
  with patch.object(module,'_copy_and_sync',side_effect=copying):
   with self.assertRaisesRegex(module.PromotionError,'restored'):
    module.apply_promotion(report,expected_report_sha256=sha(report),accepted_dir=self.accepted,approve_season=2027,backup_root=self.output/'backups',receipt_path=self.output/'application.json',historical_metadata_receipt=self.receipt,historical_metadata_sha256=self.receipt_sha,athlete_registry=self.registry)
  self.assertTrue(changed);self.assertEqual(self.snapshot(),self.before)

 def test_apply_event_must_match_external_receipt(self):
  self.identity();self.replay();self.promote();p=self.output/'promotion/report.json';j=json.loads(p.read_text());j['event']['race']='88';p.write_text(json.dumps(j));self.apply(expected=1);self.assertEqual(self.snapshot(),self.before)

if __name__=='__main__':unittest.main()
