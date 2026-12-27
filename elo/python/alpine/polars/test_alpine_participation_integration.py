"""Actual normal builder -> guarded apply -> Git acceptance, twice; tiny fixtures."""
import copy,csv,hashlib,json,subprocess,tempfile,unittest,os
from pathlib import Path
from datetime import date
from unittest.mock import patch
from alpine_results_update import build_results_update,TwoRunViewMigrationRequired
from alpine_results_elo_replay import STREAMS,PREVIOUS_COLUMNS
import alpine_results_participation as part
from alpine_two_run_incremental import BOUNDARY,IncrementalError

def write_csv(p,fields,rows):
 with p.open('w',newline='') as f:w=csv.DictWriter(f,fieldnames=fields,lineterminator='\n');w.writeheader();w.writerows(rows)
def source_html(native,sex,day,discipline,second=False):
 technical=discipline in {'Slalom','Giant Slalom'};kind=("Men's " if sex=='M' else "Women's ")+discipline;dd=date.fromisoformat(day).strftime('%d.%m.%Y')
 names=[1,2,4] if second and technical else [1,2,3];prefix=1000 if sex=='M' else 2000
 def row(i,rank='',terminal=False):
  values=[str(rank),'10',str(prefix+i),f'Actor{i}', '2000','USA']+(['50.00','50.00','1:40.00'] if technical and not terminal else ['','',''] if technical else ['1:00.00'])
  cells=''.join('<div>'+v+'</div>' for v in values);cells=cells.replace('<div>'+str(prefix+i)+'</div>','<div class="justify-right gray pr-1">'+str(prefix+i)+'</div>');cells=cells.replace('<div>Actor'+str(i)+'</div>','<div class="athlete-name">Actor'+str(i)+'</div>');cells=cells.replace('<div>USA</div>','<div><span class="country__name-short">USA</span></div>')
  return f'<a class="table-row" href="https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid={prefix+i}"><div class="g-row justify-sb">{cells}</div></a>'
 headers=['Rank','Bib','FIS code','Athlete','Year','Nation']+(['Run 1','Run 2','Tot. Time'] if technical else ['Time'])
 head='<div class="table__head"><div class="g-row justify-sb">'+''.join('<div>'+v+'</div>' for v in headers)+'</div></div>'
 body=''.join(row(i,j) for j,i in enumerate(names,1))
 extra=''
 if technical:
  other=3 if second else 4;extra='<div class="table"><div class="table__head">Did not finish 1st run</div><div class="table__body">'+row(other,terminal=True)+'</div></div><div class="table"><div class="table__head">Did not start 1st run</div><div class="table__body">'+row(5,terminal=True)+'</div></div>'
 return (f'<html><title>FIS | Audi FIS Ski World Cup Results - Testville (USA) 2026/2027</title><div class="event-header__name">Testville</div><div class="event-header__kind">{kind}</div><div class="event-header__date"><span data-date="{day}"></span></div><select id="raceid"><option selected value="{native}">{dd} - {kind} | WC</option></select><section><h3>Official Results</h3>{head}<div id="events-info-results">{body}</div>{extra}</section></html>').encode()

class NormalParticipationIntegrationTest(unittest.TestCase):
 def fixture(self,root):
  accepted=root/'accepted';accepted.mkdir();fields=['Date','City','Country','Sex','Distance','Event','MS','Technique','Place','Skier','Nation','ID','Season','Race','Birthday','Age','Exp',*STREAMS,*PREVIOUS_COLUMNS.values()]
  for sex,label in [('M','men'),('L','ladies')]:
   rows=[]
   for i in range(1,5):
    r=dict.fromkeys(fields,'');r.update(Date='2026-11-29',City='Testville',Country='USA',Sex=sex,Distance='Slalom',Event='World Cup',MS='0',Technique='N/A',Place=str(i),Skier=f'Actor{i}',Nation='USA',ID=str(i),Season='2027',Race='7',Birthday='2000-01-01',Age='26',Exp='10');r.update({s:'1300.0' for s in [*STREAMS,*PREVIOUS_COLUMNS.values()]});rows.append(r)
   write_csv(accepted/(label+'_chrono.csv'),fields,rows)
  write_csv(accepted/'fis_identity_aliases.csv',['sex','fis_competitor_id','fis_code','fis_name','canonical_id','canonical_name'],[])
  self.git(accepted,'init','-q');self.git(accepted,'config','user.name','Fixture');self.git(accepted,'config','user.email','fixture@example.invalid');self.commit(accepted);self.git(root,'init','--bare','-q',str(root/'remote.git'));self.git(accepted,'remote','add','origin',str(root/'remote.git'))
  return accepted
 def git(self,p,*args):return subprocess.check_output(['git','-C',str(p),*args],stderr=subprocess.STDOUT)
 def commit(self,p):
  self.git(p,'add','.');self.git(p,'commit','-qm','Fixture atomic accepted products')
  if (p.parent/'remote.git').exists():self.git(p,'push','-q','origin','HEAD:main')
 def schedule(self,accepted,second=False,partial=False):
  rows=[]
  for offset,day in enumerate(['2026-12-12','2026-12-13'] if second else ['2026-12-12']):
   for sex,discipline,native in [('M','Giant Slalom',9001+offset),('L','Downhill',9101+offset)]:
    rows.append(dict(Date=date.fromisoformat(day).strftime('%m/%d/%Y'),Startlist=f'https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid={native}',Sex=sex,City='Testville',Country='USA',Distance=discipline,Race=str(8+offset)))
  write_csv(accepted/'races.csv',list(rows[0]),rows);return rows
 def bootstrap(self,root,accepted,rows):
  cohort=[[r['Sex'],2027,date.fromisoformat('2026-12-12').isoformat(),8] for r in rows];p=root/'bootstrap.json';p.write_bytes(part.encoded(dict(schema='nordicnumbers.alpine-incremental-bootstrap/v1',purpose='numerical_candidate',execution_authorized=True,boundary=BOUNDARY,producer_sha256=part.producer(),accepted_histories={n:part.snapshot(accepted/n) for n in part.PRODUCTS[:2]},cohort_keys=sorted(cohort),identity_inputs={'aliases':part.snapshot(accepted/'fis_identity_aliases.csv'),'schedule':part.snapshot(accepted/'races.csv')},source_pages={r['Startlist']:part.digest(source_html(r['Startlist'].split('raceid=')[1],r['Sex'],date(2026,12,int(r['Date'].split('/')[1])).isoformat(),r['Distance'],r['Date'].startswith('12/13'))) for r in rows},blank_prior_rules=[])));return p,part.snapshot(p)
 def build(self,root,accepted,out,rows,bootstrap=None):
  sources={r['Startlist']:source_html(r['Startlist'].split('raceid=')[1],r['Sex'],date.fromisoformat('2026-12-13' if r['Date'].startswith('12/13') else '2026-12-12').isoformat(),r['Distance'],r['Date'].startswith('12/13')) for r in rows}
  def fetch(url):self.assertIn(url,sources);return sources[url]
  kwargs=dict(schedule=accepted/'races.csv',men_chrono=accepted/'men_chrono.csv',ladies_chrono=accepted/'ladies_chrono.csv',aliases=accepted/'fis_identity_aliases.csv',as_of=date(2026,12,13),output_root=root/out,fetcher=fetch)
  if bootstrap:kwargs.update(participation_bootstrap=bootstrap[0],participation_bootstrap_sha256=bootstrap[1])
  return build_results_update(**kwargs)
 def apply(self,root,accepted,out,report):
  promotion=root/out/'participation/promotion';return part.apply_candidate(promotion=promotion,accepted=accepted,expected_report_sha256=report['participation_promotion_sha256'])
 def test_verified_not_final_component_resumes_once_without_changing_original_ratings(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);a=self.fixture(root);rows=self.schedule(a);boot=self.bootstrap(root,a,rows)
   first=self.build(root,a,'first',rows,boot);self.apply(root,a,'first',first)
   prior=[dict(Date='11/29/2026',Startlist=f'https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid={native}',Sex=sex,City='Testville',Country='USA',Distance='Slalom',Race='7') for sex,native in [('M',8001),('L',8101)]]
   all_rows=prior+self.schedule(a,True);write_csv(a/'races.csv',list(all_rows[0]),all_rows)
   (a/'weekends.csv').write_bytes(b'fictional accepted weekends\n');self.commit(a)
   before_m=(a/'men_chrono.csv').read_bytes();before_cp=json.loads((a/part.STATE).read_bytes())
   final={r['Startlist']:source_html(r['Startlist'].split('raceid=')[1],r['Sex'],'2026-12-13',r['Distance'],True) for r in all_rows if r['Date']=='12/13/2026'}
   kwargs=dict(schedule=a/'races.csv',men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,13))
   control=build_results_update(**kwargs,output_root=root/'control',fetcher=lambda url:final[url])
   self.assertEqual(control['status'],'candidate')
   male=next(url for url in final if url.endswith('=9002'));calls=[]
   def pending_source(url):
    calls.append(url)
    return final[url].replace(b'World Cup Results',b'World Cup Start List',1) if url==male else final[url]
   pending=build_results_update(**kwargs,output_root=root/'pending',fetcher=pending_source,provider_readiness=True)
   self.assertEqual(len(calls),2);self.assertTrue(pending['provider_rating_pending']);self.assertTrue(pending['calendar_promotion_ready'])
   self.apply(root,a,'pending',pending);self.commit(a)
   self.assertEqual((a/'men_chrono.csv').read_bytes(),before_m)
   self.assertEqual(json.loads((a/part.STATE).read_bytes())['count_history']['M'],before_cp['count_history']['M'])
   resumed_calls=[]
   def final_source(url):resumed_calls.append(url);return final[url]
   resumed=build_results_update(**kwargs,output_root=root/'resumed',fetcher=final_source,provider_readiness=True)
   self.assertEqual(resumed_calls,[male]);self.assertFalse(resumed['provider_rating_pending'])
   self.apply(root,a,'resumed',resumed);self.commit(a)
   for name in part.PRODUCTS[:2]:
    self.assertEqual((a/name).read_bytes(),(root/'control/participation/promotion'/name).read_bytes())
   self.assertEqual(json.loads((a/part.STATE).read_bytes())['count_history'],json.loads((root/'control/participation/promotion'/part.STATE).read_bytes())['count_history'])
   after={n:(a/n).read_bytes() for n in part.PRODUCTS}
   noop=build_results_update(**kwargs,output_root=root/'noop',fetcher=lambda _:self.fail('accepted native must not refetch'),provider_readiness=True)
   self.assertEqual(noop['status'],'no_changes');self.assertFalse(noop['provider_rating_pending'])
   self.assertEqual(after,{n:(a/n).read_bytes() for n in part.PRODUCTS})

 def test_provider_pending_historical_insertion_preserves_male_prefix_and_original_female_law(self):
  from alpine_provider_readiness import restore_calendar
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);a=self.fixture(root);first_rows=self.schedule(a);boot=self.bootstrap(root,a,first_rows)
   first=self.build(root,a,'first',first_rows,boot);self.apply(root,a,'first',first)
   # Bind the existing initial-history event to its native calendar role; then
   # retain all admitted events and both sexes' next planned events in HEAD.
   prior=[]
   for sex,native in [('M',8001),('L',8101)]:
    prior.append(dict(Date='11/29/2026',Startlist=f'https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid={native}',Sex=sex,City='Testville',Country='USA',Distance='Slalom',Race='7'))
   next_rows=self.schedule(a,True);accepted_rows=prior+next_rows
   write_csv(a/'races.csv',list(accepted_rows[0]),accepted_rows)
   (a/'weekends.csv').write_bytes(b'fictional accepted weekends\n');self.commit(a)
   before={n:(a/n).read_bytes() for n in part.PRODUCTS};before_cp=json.loads(before[part.STATE])
   female=next(r for r in next_rows if r['Sex']=='L' and r['Date']=='12/13/2026')
   # Original builder, unchanged formula, on the exact whole independent L
   # component. The already-admitted M events remain in its schedule.
   control_rows=[r for r in accepted_rows if not(r['Sex']=='M' and r['Date']=='12/13/2026')]
   write_csv(a/'races.csv',list(control_rows[0]),control_rows)
   body_l=source_html('9102','L','2026-12-13','Downhill',True)
   control=build_results_update(schedule=a/'races.csv',men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,13),output_root=root/'control',fetcher=lambda url:body_l if url==female['Startlist'] else self.fail('unexpected control source'))
   self.assertEqual(control['status'],'candidate')
   # New provider inserts a historical M event and shifts its admitted prefix.
   inserted=dict(Date='12/10/2026',Startlist='https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=8999',Sex='M',City='Testville',Country='USA',Distance='Giant Slalom',Race='8')
   observed=[]
   for row in accepted_rows:
    item=dict(row)
    if item['Sex']=='M' and item['Date'].startswith('12/'):
     item['Race']=str(int(item['Race'])+1)
    observed.append(item)
   observed.append(inserted);write_csv(a/'races.csv',list(observed[0]),observed)
   (a/'weekends.csv').write_bytes(b'fictional observed weekends\n')
   sources={inserted['Startlist']:source_html('8999','M','2026-12-10','Giant Slalom').replace(b'World Cup Results',b'World Cup Start List',1),female['Startlist']:body_l,
    'https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=9002':source_html('9002','M','2026-12-13','Giant Slalom',True)}
   calls=[]
   def fetch(url):
    calls.append(url);return sources[url]
   report=build_results_update(schedule=a/'races.csv',men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,13),output_root=root/'qualified',fetcher=fetch,provider_readiness=True)
   self.assertEqual(report['status'],'candidate');self.assertTrue(report['provider_rating_pending']);self.assertFalse(report['calendar_promotion_ready'])
   self.assertEqual(len(calls),3);self.assertEqual(len(set(calls)),3)
   for name in part.PRODUCTS[:2]:
    self.assertEqual((root/'qualified/participation/promotion'/name).read_bytes(),(root/'control/participation/promotion'/name).read_bytes())
   self.assertEqual((root/'qualified/participation/promotion/men_chrono.csv').read_bytes(),before['men_chrono.csv'])
   # Restoration is an explicit calendar admission hold, not a history rewrite.
   proof=root/'qualified'/report['provider_readiness'];restore_calendar(proof,report['provider_readiness_sha256'])
   self.assertEqual((a/'races.csv').read_bytes(),self.git(a,'show','HEAD:races.csv'))
   self.apply(root,a,'qualified',report)
   after=json.loads((a/part.STATE).read_bytes())
   self.assertEqual(after['count_history']['M'],before_cp['count_history']['M'])
   self.assertEqual([e for e in after['events'] if e['sex']=='M'],[e for e in before_cp['events'] if e['sex']=='M'])
   self.assertEqual((a/'men_chrono.csv').read_bytes(),before['men_chrono.csv'])
   self.assertEqual((a/'ladies_chrono.csv').read_bytes(),(root/'control/participation/promotion/ladies_chrono.csv').read_bytes())

 def test_two_successive_normal_build_apply_and_idempotence(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);accepted=self.fixture(root);rows=self.schedule(accepted);boot=self.bootstrap(root,accepted,rows);before={n:(accepted/n).read_bytes() for n in part.PRODUCTS[:2]}
   one=self.build(root,accepted,'first',rows,boot);self.apply(root,accepted,'first',one);self.commit(accepted)
   self.assertTrue(all((accepted/n).read_bytes().startswith(before[n]) for n in before));cp1=json.loads((accepted/part.STATE).read_text());self.assertEqual(cp1['generation'],0)
   first={n:(accepted/n).read_bytes() for n in part.PRODUCTS};rows=self.schedule(accepted,True);two=self.build(root,accepted,'second',rows);self.apply(root,accepted,'second',two);self.commit(accepted)
   self.assertTrue(all((accepted/n).read_bytes().startswith(first[n]) for n in part.PRODUCTS[:2]));cp2=json.loads((accepted/part.STATE).read_text());self.assertEqual(cp2['parent_checkpoint_sha256'],part.digest(first[part.STATE]));self.assertEqual(cp2['generation'],1)
   for name in part.PRODUCTS:self.assertEqual(self.git(root/'remote.git','show','main:'+name),(accepted/name).read_bytes())
   # Actor4 was nonfinished on Dec12; actual later normal build consumes it.
   with (accepted/part.TRANS).open() as f:trans=[json.loads(x) for x in f]
   actor=[t for t in trans if t['sex']=='M' and t['canonical_athlete_id']=='4'];self.assertEqual(len(actor),2);self.assertEqual(actor[0]['post_ratings'],actor[1]['pre_ratings']);self.assertEqual(actor[0]['post_experience'],actor[1]['pre_experience'])
   old={n:(accepted/n).read_bytes() for n in part.PRODUCTS};noop=self.build(root,accepted,'noop',rows);self.assertEqual(noop['status'],'no_changes');self.assertEqual(old,{n:(accepted/n).read_bytes() for n in part.PRODUCTS})
 def prepared(self,root):
  a=self.fixture(root);r=self.schedule(a);b=self.bootstrap(root,a,r);report=self.build(root,a,'first',r,b);return a,r,report
 def test_missing_malformed_changed_checkpoint_and_input(self):
  for kind in ['missing','all_missing','malformed','state','input','producer','state_hash','count_hash','event_hash','prior_input_hash']:
   with self.subTest(kind=kind),tempfile.TemporaryDirectory() as d:
    root=Path(d);a,rows,report=self.prepared(root);self.apply(root,a,'first',report);self.commit(a)
    if kind=='missing':(a/part.STATE).unlink()
    elif kind=='all_missing':
     for name in part.PRODUCTS[2:]:(a/name).unlink()
    elif kind=='malformed':(a/part.STATE).write_text('{bad')
    elif kind=='state':
     cp=json.loads((a/part.STATE).read_text());cp['states'][0]['state']['ratings']['Elo']+=1;(a/part.STATE).write_bytes(part.encoded(cp))
    elif kind=='input':(a/'men_chrono.csv').write_bytes((a/'men_chrono.csv').read_bytes()+b'\n')
    elif kind in {'state_hash','count_hash','event_hash','prior_input_hash'}:
     cp=json.loads((a/part.STATE).read_text())
     if kind=='state_hash':cp['states'][0]['state']['ratings']['Elo']+=1
     elif kind=='count_hash':cp['count_history']['M'][0]['count']+=1
     elif kind=='event_hash':cp['events'][0]['members'].append('999')
     else:cp['consumed_inputs']['men_chrono.csv']='0'*64
     (a/part.STATE).write_bytes(part.encoded(cp));self.commit(a)
    else:
     with patch.object(part,'producer',return_value='0'*64):
      with self.assertRaises(IncrementalError):self.build(root,a,'rejected',rows)
     continue
    with self.assertRaises((IncrementalError,json.JSONDecodeError)):self.build(root,a,'rejected',rows)
 def test_apply_inventory_tamper_and_full_rollback(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);a,rows,report=self.prepared(root);stage=root/'first/participation/promotion';before={n:(a/n).read_bytes() if (a/n).exists() else None for n in part.PRODUCTS};original=os.replace
   def failing(src,dest):
    if Path(dest).name==part.TRANS and str(src).endswith(part.TRANS):raise OSError('fixture injected commit failure')
    return original(src,dest)
   with patch.object(part.os,'replace',side_effect=failing):
    with self.assertRaises(OSError):self.apply(root,a,'first',report)
   self.assertEqual(before,{n:(a/n).read_bytes() if (a/n).exists() else None for n in part.PRODUCTS})
   doc=json.loads((stage/'report.json').read_text());doc['inventory'].pop();(stage/'report.json').write_bytes(part.encoded(doc));report['participation_promotion_sha256']=part.snapshot(stage/'report.json')
   with self.assertRaisesRegex(IncrementalError,'inventory'):self.apply(root,a,'first',report)
 def test_event_already_accepted_other_actor_cannot_be_appended(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);a,rows,report=self.prepared(root);self.apply(root,a,'first',report);self.commit(a)
   # Actor4 has no classified Dec12 row. A revised source with that different
   # finisher still belongs to the already accepted event, never a suffix.
   cache=root/'first/acquisition';body=source_html('9001','M','2026-12-12','Giant Slalom',True);(cache/'raw/9001-final.html').write_bytes(body);doc=json.loads((cache/'report.json').read_text())
   for race in doc['races']:
    if race['sex']=='M':race['source_sha256']=part.digest(body)
   (cache/'report.json').write_bytes(part.encoded(doc))
   # Direct guarded adapter rejects whole-event overlap independent of actor IDs.
   with self.assertRaisesRegex(IncrementalError,'strict prior|accepted event'):
    part.build_participation_candidate(schedule=a/'races.csv',acquisition_root=root/'first/acquisition',expected_missing=[part.MissingRace(date='2026-12-12',sex=r['Sex'],season=2027,race=8,city='Testville',country='USA',distance=r['Distance'],results_url=r['Startlist']) for r in rows],men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,13),output_root=root/'bad')
 def test_initial_missing_or_wrong_bootstrap_and_blank_prior_reject(self):
  for kind in ['missing','wrong_hash','blank']:
   with self.subTest(kind=kind),tempfile.TemporaryDirectory() as d:
    root=Path(d);a=self.fixture(root);rows=self.schedule(a)
    if kind=='blank':
     with (a/'men_chrono.csv').open() as f:old=list(csv.DictReader(f));fields=list(old[0])
     old[0]['Elo']='';write_csv(a/'men_chrono.csv',fields,old);self.commit(a)
    boot=self.bootstrap(root,a,rows)
    if kind=='wrong_hash':boot=(boot[0],'0'*64)
    if kind=='missing':
     with self.assertRaises(TwoRunViewMigrationRequired):self.build(root,a,'bad',rows)
    else:
     with self.assertRaises(IncrementalError):self.build(root,a,'bad',rows,boot)
    self.assertFalse((a/part.STATE).exists())
 def test_cutoff_failure_is_not_source_success(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);a=self.fixture(root);rows=self.schedule(a);boot=self.bootstrap(root,a,rows)
   # The real acquisition excludes future fields; a forged expected cohort
   # must also fail the independent candidate cutoff gate.
   self.build(root,a,'first',rows,boot)
   gaps=[part.MissingRace(date='2026-12-14',sex=r['Sex'],season=2027,race=8,city='Testville',country='USA',distance=r['Distance'],results_url=r['Startlist']) for r in rows]
   with self.assertRaisesRegex(IncrementalError,'cutoff'):
    part.build_participation_candidate(schedule=a/'races.csv',acquisition_root=root/'first/acquisition',expected_missing=gaps,men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,13),output_root=root/'future',bootstrap=boot[0],bootstrap_sha256=boot[1])
 def test_exact_cache_never_falls_back_and_checks_raw_hash(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);a,rows,report=self.prepared(root);cache=root/'first/acquisition';fetch=part.cached_acquisition_fetcher(cache,part.snapshot(cache/'report.json'));self.assertTrue(fetch(rows[0]['Startlist']).startswith(b'<html>'))
   with self.assertRaisesRegex(IncrementalError,'no HTTP fallback'):fetch('https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=99999')
   (cache/'raw/9001-final.html').write_bytes(b'altered')
   with self.assertRaisesRegex(IncrementalError,'hash/cap'):fetch(rows[0]['Startlist'])
 def test_all_five_apply_failure_positions_restore_inventory(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);a,rows,report=self.prepared(root);before={n:(a/n).read_bytes() if (a/n).exists() else None for n in part.PRODUCTS};real=os.replace
   for target in part.PRODUCTS:
    def failure(src,dest):
     if Path(dest).name==target and Path(src).name==target:raise OSError('fixture exact transaction failure')
     return real(src,dest)
    with self.subTest(target=target),patch.object(part.os,'replace',side_effect=failure):
     with self.assertRaises(OSError):self.apply(root,a,'first',report)
    self.assertEqual(before,{n:(a/n).read_bytes() if (a/n).exists() else None for n in part.PRODUCTS})
 def test_normal_builder_reuses_exact_capture_without_network(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);a,rows,one=self.prepared(root);cache=root/'first/acquisition';boot=root/'bootstrap.json'
   with patch('alpine_results_backfill.urlopen',side_effect=AssertionError('no network permitted')):
    two=build_results_update(schedule=a/'races.csv',men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,13),output_root=root/'cached',participation_bootstrap=boot,participation_bootstrap_sha256=part.snapshot(boot),acquisition_cache=cache,acquisition_cache_sha256=part.snapshot(cache/'report.json'))
   self.assertEqual(two['status'],'candidate')
   for name in part.PRODUCTS:self.assertEqual((root/'first/participation/promotion'/name).read_bytes(),(root/'cached/participation/promotion'/name).read_bytes())
 def test_preimage_change_after_build_rejects_all_products(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);a,rows,report=self.prepared(root);old=(a/'ladies_chrono.csv').read_bytes();(a/'men_chrono.csv').write_bytes((a/'men_chrono.csv').read_bytes()+b'\n')
   with self.assertRaisesRegex(IncrementalError,'preimage'):self.apply(root,a,'first',report)
   self.assertEqual((a/'ladies_chrono.csv').read_bytes(),old);self.assertFalse((a/part.STATE).exists())
 def test_normal_preflight_returns_exact_blank_rule_without_rating(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);a=self.fixture(root);rows=self.schedule(a)
   with (a/'men_chrono.csv').open() as f:old=list(csv.DictReader(f));fields=list(old[0])
   old[0]['Elo']='';write_csv(a/'men_chrono.csv',fields,old);self.commit(a);boot=self.bootstrap(root,a,rows)
   sources={r['Startlist']:source_html(r['Startlist'].split('raceid=')[1],r['Sex'],'2026-12-12',r['Distance']) for r in rows}
   with patch.object(part,'advance_cohort',side_effect=AssertionError('preflight must never calculate ratings')),patch.object(part,'_initial_state',side_effect=AssertionError('preflight must not initialize priors')):
    report=build_results_update(schedule=a/'races.csv',men_chrono=a/'men_chrono.csv',ladies_chrono=a/'ladies_chrono.csv',aliases=a/'fis_identity_aliases.csv',as_of=date(2026,12,13),output_root=root/'preflight',fetcher=lambda url:sources[url],participation_bootstrap=boot[0],participation_bootstrap_sha256=boot[1],participation_preflight=True)
   self.assertEqual(report['status'],'preflight');p=json.loads((root/'preflight/participation/preflight.json').read_text());self.assertEqual(len(p['proposed_blank_prior_rules']),1);self.assertEqual(p['proposed_blank_prior_rules'][0]['canonical_athlete_id'],'1');self.assertFalse(p['rating_generation_performed']);self.assertFalse((root/'preflight/participation/promotion').exists());self.assertFalse((a/part.STATE).exists())
 def test_prior_season_provenance_preserves_original_source_condition(self):
  for event,source_season,target,expect in [('Offseason',2026,2027,True),('World Cup',2026,2027,False),('Offseason',2025,2027,False),('World Cup',2027,2027,False)]:
   with self.subTest(event=event,source_season=source_season):
    row=dict(Event=event,Season=str(source_season),Date='2026-05-01',Race='0');p=part.prior_season_provenance(row,target)
    self.assertEqual(p['source_event'],event);self.assertEqual(p['source_season'],source_season);self.assertEqual(p['target_season'],target);self.assertEqual(p['condition_satisfied'],expect)
    self.assertEqual(p['source_columns'],dict(PREVIOUS_COLUMNS) if expect else {k:k for k in STREAMS})
if __name__=='__main__':unittest.main(verbosity=2)
