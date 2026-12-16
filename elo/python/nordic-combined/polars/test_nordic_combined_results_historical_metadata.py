import contextlib,csv,hashlib,io,json,sys,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
import nordic_combined_historical_metadata as h
import nordic_combined_results_identity as identity
import nordic_combined_results_replay as replay

class MetadataTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.b=Path(self.tmp.name);self.src=self.b/'inputs';self.src.mkdir();self.out=self.b/'outputs';self.out.mkdir()
  self.event=dict(date='2026-12-12',sex='M',season='2027',race='77',event_kind='individual',race_type='Individual')
  self.binding={'901':dict(sex='M',canonical_athlete_id='42',fis_code='123456')}
  self.meta=dict(Date='2026-03-06',Sex='M',ID='42',Skier='Fixture Athlete',Nation='Fixtureland',Birthday='2000-01-01 00:00:00.000000')
  self.data=dict(schema=h.SCHEMA,execution_authorized=True,initialization_law=h.LAW,producer_sha256={n:hashlib.sha256(Path(h.__file__).with_name(n).read_bytes()).hexdigest() for n in ['nordic_combined_results_identity.py','nordic_combined_results_replay.py','nordic_combined_historical_metadata.py','nordic_combined_results_promote.py','nordic_combined_results_apply.py']},event=self.event,descriptors=[dict(native='901',code='123456',metadata=self.meta,qualification='source_corrob',source=dict(role='combined_raw_historical_metadata_only',path='elo/python/nordic-combined/polars/excel365/all_men_scrape.csv',blob='a'*40,blob_sha256='b'*64,blob_bytes=1000,header_sha256='c'*64,record=2,byte_offset=100,row_sha256='d'*64,Birthday_precision='fictional source datetime',source_vintage='fictional only'))])
  self.fields=['Date','City','Country','Sex','Distance','RaceType','MassStart','Event','Place','Skier','Nation','ID','Season','Race','Birthday','Age','Exp','Pelo','Elo','Leg']
  self.men=self.write('men.csv',[self.history('M','1')],self.fields);self.ladies=self.write('ladies.csv',[self.history('L','1')],self.fields)
  self.teams=self.write('teams.csv',[],['Date','Place']);self.sprint=self.write('sprint.csv',[],['Date','Place'])
  self.alias=self.write('aliases.csv',[],identity.ALIAS_FIELDS);self.registry=self.src/'registry.csv';self.registry.write_text('fixture-registry')
  self.result={**self.event,'race_type':'Individual','championship':'0','distance':'10','city':'Fixture','country':'Fixtureland','place':'1','team_name':'','team_nation':'','member_order':'','fis_competitor_id':'901','fis_code':'123456','name':'ATHLETE Fixture','nation':'FIX'}
  self.results=self.write('results.csv',[self.result],list(self.result))
 def history(self,sex,id,**kw):
  return {**dict.fromkeys(self.fields,''),**dict(Date='2026-03-01',Sex=sex,ID=id,Skier='Accepted Name',Nation='Acceptedland',Season='2026',Race='1',Place='1',RaceType='Individual',Birthday='1990-01-01',Exp='9',Elo='1600',Pelo='1600'),**kw}
 def write(self,name,rows,fields):
  p=self.src/name
  with p.open('w',newline='') as f:w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
  return p
 def receipt(self):
  p=self.src/'receipt.json';p.write_text(json.dumps(self.data));return p,hashlib.sha256(p.read_bytes()).hexdigest()
 def identity_cli(self,receipt=True):
  args=['identity','--results',str(self.results),'--men-history',str(self.men),'--ladies-history',str(self.ladies),'--aliases',str(self.alias),'--athlete-registry',str(self.registry),'--output-dir',str(self.out/'identity')]
  if receipt:p,sha=self.receipt();args+=['--historical-metadata-receipt',str(p),'--historical-metadata-sha256',sha]
  with patch.object(identity,'_unified_bindings',return_value=self.binding),patch.object(sys,'argv',args),contextlib.redirect_stdout(io.StringIO()):return identity.main()
 def replay_cli(self,receipt=True,reference=None):
  args=['replay','--mapped-results',str(self.out/'identity/mapped_results.csv'),'--men-history',str(self.men),'--ladies-history',str(self.ladies),'--team-history',str(self.teams),'--team-sprint-history',str(self.sprint),'--season','2027','--output-dir',str(self.out/'replay')]
  if receipt:p,sha=self.receipt();args+=['--historical-metadata-receipt',str(p),'--historical-metadata-sha256',sha,'--athlete-registry',str(self.registry)]
  if reference:args+=['--men-reference-history',str(reference)]
  with patch.object(identity,'_unified_bindings',return_value=self.binding),patch.object(sys,'argv',args),contextlib.redirect_stdout(io.StringIO()):return replay.main()
 def output_actor(self):
  with (self.out/'replay/candidate_men_chrono.csv').open() as f:
   return next(r for r in csv.DictReader(f) if r['ID']=='42' and r['Date']==self.event['date'])
 def test_real_main_parsers_map_then_replay_original_fallback(self):
  before={p:p.read_bytes() for p in self.src.iterdir()};self.assertEqual(self.identity_cli(),0);self.assertEqual(self.replay_cli(),0)
  r=self.output_actor();self.assertEqual(float(r['Pelo']),1300);self.assertEqual(r['Exp'],'1');self.assertEqual(r['Birthday'],self.meta['Birthday']);self.assertEqual(before,{p:p.read_bytes() for p in before})
  j=json.loads((self.out/'replay/replay_report.json').read_text());self.assertEqual(j['historical_metadata']['used_keys'],[['M','42']]);self.assertEqual(j['historical_metadata']['initialization_receipts'][0]['effective_Pelo'],1300.0);self.assertEqual(j['historical_metadata']['initialization_receipts'][0]['result_Exp'],'1')
 def test_registry_only_still_blocked(self):self.assertEqual(self.identity_cli(False),2)
 def test_no_receipt_replay_still_holds(self):
  self.identity_cli()
  with self.assertRaisesRegex(replay.ReplayError,'no canonical metadata'):self.replay_cli(False)
 def test_primary_metadata_and_state_win(self):
  self.men=self.write('men.csv',[self.history('M','42')],self.fields);self.assertEqual(self.identity_cli(),0);self.replay_cli();r=self.output_actor();self.assertEqual(float(r['Pelo']),1600);self.assertEqual(r['Exp'],'10');self.assertEqual(r['Birthday'],'1990-01-01');self.assertEqual(r['Skier'],'Accepted Name')
 def test_rated_reference_state_and_metadata_win(self):
  self.identity_cli();ref=self.write('reference.csv',[self.history('M','42',Elo='1725',Exp='15')],self.fields)
  # Re-map using the same actual normal entrypoint with supplied reference.
  with patch.object(identity,'_unified_bindings',return_value=self.binding):identity.map_identities(results=self.results,men_history=self.men,ladies_history=self.ladies,aliases_path=self.alias,output_dir=self.out/'identity',athlete_registry_path=self.registry,men_reference_history=ref)
  self.replay_cli(reference=ref);r=self.output_actor();self.assertEqual(float(r['Pelo']),1725);self.assertEqual(r['Exp'],'16')
 def test_hash_and_disabled_authority_reject(self):
  p,sha=self.receipt();p.write_text(p.read_text()+' ')
  with self.assertRaises(h.MetadataError):h.load_receipt(p,sha)
  self.data['execution_authorized']=False
  with self.assertRaises(h.MetadataError):h.load_receipt(*self.receipt())
 def test_raw_exp_and_elo_reject(self):
  for k in ['Elo','Exp','Pelo']:
   self.meta[k]='9999'
   with self.assertRaises(h.MetadataError):h.load_receipt(*self.receipt())
   del self.meta[k]
 def test_missing_or_malformed_birthday_holds(self):
  for v in ['', 'bogus','3000-01-01']:
   self.meta['Birthday']=v
   with self.assertRaises((h.MetadataError,ValueError)):h.load_receipt(*self.receipt())
 def test_source_date_cutoff_holds(self):
  self.meta['Date']=self.event['date']
  with self.assertRaises(h.MetadataError):h.load_receipt(*self.receipt())
 def test_wrong_sex_code_local_registry_conjunction(self):
  for k,v in [('sex','L'),('fis_code','wrong'),('canonical_athlete_id','99')]:
   old=self.binding['901'][k];self.binding['901'][k]=v
   with self.assertRaises((identity.IdentityError,h.MetadataError)):self.identity_cli()
   self.binding['901'][k]=old
 def test_wrong_event_and_source_role_reject(self):
  self.data['event']['race']='different'
  with self.assertRaises(h.MetadataError):self.identity_cli()
  self.data['event']['race']='77';self.data['descriptors'][0]['source']['role']='rated_reference'
  with self.assertRaises(h.MetadataError):self.identity_cli()
 def test_producer_and_duplicate_descriptor_reject(self):
  self.data['producer_sha256']['nordic_combined_results_replay.py']='f'*64
  with self.assertRaises(h.MetadataError):h.load_receipt(*self.receipt())
  self.data['producer_sha256']['nordic_combined_results_replay.py']=hashlib.sha256(Path(replay.__file__).read_bytes()).hexdigest();self.data['descriptors']*=2
  with self.assertRaises(h.MetadataError):h.load_receipt(*self.receipt())
 def test_unknown_native_never_adopted_from_descriptor_name(self):
  self.result['fis_competitor_id']='999';self.results=self.write('results.csv',[self.result],list(self.result));self.assertEqual(self.identity_cli(),2)
 def test_mapped_canonical_change_rejected(self):
  self.identity_cli();p=self.out/'identity/mapped_results.csv'
  with p.open() as f:reader=csv.DictReader(f);fields=reader.fieldnames;rows=list(reader)
  rows[0]['canonical_athlete_id']='99'
  with p.open('w',newline='') as f:w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
  with self.assertRaises(h.MetadataError):self.replay_cli()
 def test_replay_receipt_required_as_a_pair(self):
  p,sha=self.receipt()
  for args in [(p,None),(None,sha)]:
   with self.assertRaises(h.MetadataError):h.load_receipt(*args)
 def test_original_law_source_bound(self):h.verify_original_law(replay._candidate_row,replay.BASE_ELO)

if __name__=='__main__':unittest.main()
