"""Source-wording regressions with explicitly fictional identity histories."""
import copy,csv,json,tempfile,unittest
from unittest.mock import patch
from datetime import date,datetime,timezone
from pathlib import Path
from cross_country_fantasyxc_feed import acquire_feed,FantasyXCFeedError,PROFILE_API_ROOT,verify_reply_graph
from cross_country_fantasyxc_resolve import resolve_feed
from cross_country_fantasyxc_review import auto_promote_candidates,validate_participation_handoff,FantasyXCReviewError
from cross_country_weekend_inputs import build_weekend_inputs
from schedule_contract import WEEKENDS_COLUMNS
FIX=Path(__file__).parent/'tests/fixtures/fantasyxc-trondheim'
def write(path,fields,rows):
 with path.open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
class ParticipationHandoffTests(unittest.TestCase):
 def setUp(self):
  # This fixture deliberately assigns fixture-* identities to real source
  # words. Exercise generic participation semantics, not the reviewed real-ID
  # curation table. The separate source-curation suite covers that adapter.
  curation=patch('cross_country_fantasyxc_resolve.source_bindings',return_value=[])
  curation.start();self.addCleanup(curation.stop)
  review_curation=patch('cross_country_fantasyxc_review.source_bindings',return_value=[])
  review_curation.start();self.addCleanup(review_curation.stop)
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.work=Path(self.tmp.name);self.root=self.work/'inputs';self.root.mkdir();self.day=date(2026,12,4)
  self.clock=lambda:datetime(2026,12,4,0,0,tzinfo=timezone.utc)
  self.thread=json.loads((FIX/'thread.json').read_text());self.profile=json.loads((FIX/'partial-profile.json').read_text());self.expect=json.loads((FIX/'expectations.json').read_text())['participants']
  self.identities={};history={'M':[],'L':[]}
  for i,row in enumerate(self.expect):
   name=row['source_name_literal'];ident=f'fixture-{i}';canonical=name
   if name=='Ingrid Bergane Aabrekk':ident='6828';canonical='Ingrid Bergene Aabrekk'
   self.identities[name]=ident
   history[row['sex']].append({'ID':ident,'Skier':canonical,'Nation':'Norway','Date':'2026-11-29','Season':'2027','Race':'1'})
  history['M'].append({'ID':'fixture-unknown','Skier':'Unannounced Outsider','Nation':'Norway','Date':'2026-11-29','Season':'2027','Race':'1'})
  history['M'].append({'ID':'fixture-uncovered','Skier':'Uncovered Outsider','Nation':'Switzerland','Date':'2026-11-29','Season':'2027','Race':'1'})
  self.men=self.root/'men.csv';self.ladies=self.root/'ladies.csv';fields=['ID','Skier','Nation','Date','Season','Race']
  write(self.men,fields,history['M']);write(self.ladies,fields,history['L']);self.schedule=self.root/'weekends.csv';self.event={};rows=[]
  for sex,ids in [('M',('52093','52095','52099')),('L',('52092','52094','52098'))]:
   self.event[sex]=dict(zip(('10K','s','20K'),ids))
   for i,(token,ident) in enumerate(self.event[sex].items()):
    row=dict.fromkeys(WEEKENDS_COLUMNS,'0');row.update(Date='12/04/2026',Race_Date=f'12/{4+i:02d}/2026',Startlist='https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid='+ident,Sex=sex,City='Trondheim',Country='Norway',Distance='Sprint' if token=='s' else token[:-1],Technique='F',Stage='0',Race=str(i+1));rows.append(row)
  write(self.schedule,WEEKENDS_COLUMNS,rows)
  self.feed=self.root/'feed/fantasyxc-feed-items.json';self.feedreport=self.root/'feed-report.json';self.candidates=self.root/'candidates.json';self.overlay=self.root/'announced.json'
 def acquire(self,profile=None,thread=None):
  requested=[]
  def fetch(seed):requested.append(seed);return json.dumps(thread or self.thread).encode()
  report=acquire_feed(logical_date=self.day,as_of=self.day,output_dir=self.root/'feed',report_path=self.feedreport,
    allow_network=True,payload=json.dumps(profile or self.profile).encode(),source_url=PROFILE_API_ROOT+'?count=100&with_replies=1&since=1795132800',thread_fetcher=fetch,prefer_profile=True,now=self.clock)
  return report,requested
 def resolve(self):
  resolve_feed(feed_items=self.feed,men_chrono=self.men,ladies_chrono=self.ladies,schedule=self.schedule,logical_date=self.day,output_path=self.candidates,report_path=self.root/'resolution-report.json')
  return auto_promote_candidates(candidates_path=self.candidates,men_chrono=self.men,ladies_chrono=self.ladies,men_identity_history=self.men,ladies_identity_history=self.ladies,logical_date=self.day,output_path=self.overlay)
 def validate(self):
  return validate_participation_handoff(feed_report_path=self.feedreport,feed_items_path=self.feed,candidates_path=self.candidates,announced_path=self.overlay,schedule_path=self.schedule,logical_date=self.day,as_of=self.day,not_before='2026-12-03T23:59:00Z',output_path=self.root/'handoff.json',now=lambda:datetime(2026,12,4,0,1,tzinfo=timezone.utc))
 def test_full_source_thread_latest_update_and_exact_masks(self):
  report,requested=self.acquire();self.assertEqual(requested,['2127855293489123621']);self.assertFalse(report['source']['capture_validation']['missing_self_parent_links'])
  self.resolve();gate=self.validate();self.assertFalse(gate['public_fantasy_blocked']);entries=json.loads(self.overlay.read_text())['entries'];by_name={}
  for row in entries:by_name.setdefault(row['canonical_athlete_id'],[]).append(row)
  for source in self.expect:
   name=source['source_name_literal'];ident=self.identities[name];claims=by_name[ident]
   for token,race in self.event[source['sex']].items():
    exact=[r for r in claims if race in r['race_ids']];general=[r for r in claims if r['race_ids']==['*']];matching=exact or general
    self.assertEqual(bool(matching and matching[-1]['status']=='confirmed'),source['announced_event_states'][token],(name,token,claims))
  for name,count in [('Erik Valnes',2),('Martin Løwstrøm Nyenget',2),('Andreas Fjorden Ree',2),('Johannes Høsflot Klæbo',3),('Lars Heggen',3),('Harald Østberg Amundsen',3),('Astrid Øyre Slind',0),('Hedda Østberg Amundsen',2)]:
   claims=by_name[self.identities[name]];self.assertEqual(sum(len(x['race_ids']) for x in claims if x['status']=='confirmed'),count,name)
  self.assertEqual({r for x in by_name['fixture-unknown'] for r in x['race_ids']},{'52093','52095','52099'})
  self.assertTrue(all(x['status']=='excluded' for x in by_name['fixture-unknown']))
  self.assertNotIn('fixture-uncovered',by_name);self.assertFalse(gate['facts']['unknown_country_or_person_means_absent'])
 def test_missing_parent_cycle_and_incomplete_thread_reject(self):
  incomplete=copy.deepcopy(self.thread);incomplete['thread']=incomplete['thread'][1:]
  with self.assertRaises(FantasyXCFeedError):self.acquire(thread=incomplete)
  with self.assertRaises(FantasyXCFeedError):verify_reply_graph([{'status_id':'1','self_reply_to_status_id':'2'},{'status_id':'2','self_reply_to_status_id':'1'}])
  self.assertTrue(verify_reply_graph([{'status_id':'1','self_reply_to_status_id':'9'}]))
 def test_stale_and_unresolved_relevant_evidence_block(self):
  self.acquire();self.resolve();original=json.loads(self.feedreport.read_text());old=copy.deepcopy(original);old['retrieved_at']='2026-12-01T00:00:00Z';self.feedreport.write_text(json.dumps(old))
  with self.assertRaisesRegex(FantasyXCReviewError,'fresh'):self.validate()
  self.assertTrue(json.loads((self.root/'handoff.json').read_text())['public_fantasy_blocked']);self.feedreport.write_text(json.dumps(original));a=json.loads(self.overlay.read_text());a['unresolved'].append({'kind':'review_exception','reason':'unknown athlete line'});self.overlay.write_text(json.dumps(a))
  with self.assertRaisesRegex(FantasyXCReviewError,'unresolved'):self.validate()
 def test_empty_and_forged_byte_binding_block(self):
  self.acquire();self.resolve();a=json.loads(self.overlay.read_text());a['entries']=[];self.overlay.write_text(json.dumps(a))
  with self.assertRaisesRegex(FantasyXCReviewError,'empty'):self.validate()
  self.resolve();self.feed.write_bytes(self.feed.read_bytes()+b' ')
  with self.assertRaisesRegex(FantasyXCReviewError,'binding'):self.validate()
 def test_retagged_dropped_claim_and_cleared_hold_do_not_qualify(self):
  self.acquire();self.resolve();a=json.loads(self.overlay.read_text());a['entries'].pop();self.overlay.write_text(json.dumps(a))
  with self.assertRaisesRegex(FantasyXCReviewError,'complete candidate'):self.validate()
  self.resolve();c=json.loads(self.candidates.read_text());c['review_exceptions'].append({'reason':'unknown athlete line','exception_id':'exception:fixture'})
  self.candidates.write_text(json.dumps(c));self.resolve()
  # An attacker clearing only the promoted hold list cannot hide source holds.
  a=json.loads(self.overlay.read_text());a['unresolved']=[];self.overlay.write_text(json.dumps(a))
  # resolve() rebuilt source candidates, so bind an explicit source hold now.
  c=json.loads(self.candidates.read_text());c['review_exceptions'].append({'reason':'unknown athlete line','exception_id':'exception:fixture'})
  self.candidates.write_text(json.dumps(c));a['automation']['candidate_sha256']=__import__('hashlib').sha256(self.candidates.read_bytes()).hexdigest();self.overlay.write_text(json.dumps(a))
  with self.assertRaisesRegex(FantasyXCReviewError,'unresolved'):self.validate()
 def test_raw_snapshot_tampering_and_reordered_source(self):
  self.profile['results'].reverse();self.acquire();self.resolve();self.validate()
  raw=self.feed.parent/'fantasyxc-profile.json';raw.write_bytes(raw.read_bytes()+b' ')
  with self.assertRaisesRegex(FantasyXCReviewError,'raw profile'):self.validate()

 def test_covered_nonmember_removed_uncovered_person_retained(self):
  self.acquire();self.resolve();aliases=self.root/'aliases.csv';write(aliases,['sex','fis_competitor_id','fis_code','fis_name','canonical_id','canonical_name'],[]);bundle=self.work/'bundle'
  build_weekend_inputs(schedule=self.schedule,men_chrono=self.men,ladies_chrono=self.ladies,aliases_path=aliases,announced_rosters_path=self.overlay,group_date=self.day,output_dir=bundle,fetcher=lambda _:b'<html>No official list</html>')
  with (bundle/'men_startlist.csv').open() as f:rows=list(csv.DictReader(f))
  self.assertEqual({r['race_id'] for r in rows if r['canonical_athlete_id']==self.identities['Erik Valnes']},{'52093','52095'})
  self.assertFalse(any(r['canonical_athlete_id']=='fixture-unknown'for r in rows))
  self.assertEqual({r['race_id'] for r in rows if r['canonical_athlete_id']=='fixture-uncovered'},{'52093','52095','52099'})
if __name__=='__main__':unittest.main()
