import copy,unittest
from alpine_two_run_incremental import advance_cohort,BOUNDARY,IncrementalError
from alpine_results_elo_replay import STREAMS,update_ratings,calculate_k_factors

def event(eid='first',race=8,discipline='Giant Slalom',sex='M',day='2026-12-12'):
 return dict(event_id=eid,sex=sex,season=2027,race=race,date=day,discipline=discipline)
def fixture():
 e=event();rows=[];bindings={};states={}
 cases=[('FINISHED',1,1,1,None),('FINISHED',2,2,1,None),('DNF2',None,3,2,'50.00'),('DNQ',None,4,3,'51.00'),('DNF1',None,5,4,None),('DSQ1',None,5,4,None),('DNS1',None,'','',None)]
 for i,(status,place,rank,group,r1) in enumerate(cases,1):
  native=str(1000+i);code=str(2000+i);cid=str(i)
  rows.append(dict(**e,fis_competitor_id=native,fis_code=code,result_status=status,official_place=place,elo_order=rank,elo_group=group,run1_time=r1,elo_eligible=status!='DNS1',placing_points_eligible=status=='FINISHED'))
  bindings[('M',native)]=dict(fis_code=code,canonical_athlete_id=cid)
  states[('M',cid)]=dict(ratings={s:1300. for s in STREAMS},experience=10,last_event=event('accepted',7,day='2026-12-06'))
 return dict(events=[e],observations=rows,bindings=bindings,states=states,count_history={'M':[dict(Season='2026',Distance='Giant Slalom',Event='World Cup') for _ in range(40)]},boundary=BOUNDARY)
class ParticipationIncrementalTest(unittest.TestCase):
 def test_three_views_dns_exclusion_and_original_formula(self):
  a=fixture();before=copy.deepcopy(a);r=advance_cohort(**a)
  self.assertEqual(a,before);self.assertEqual((len(r['observations']),len(r['rating_transitions']),len(r['classified_performance'])),(7,6,2))
  actual=[t['post_ratings']['Elo'] for t in r['rating_transitions']];self.assertEqual(actual,update_ratings([1300.]*6,[1,2,3,4,5,5],5.))
  self.assertEqual(r['latest_rating_state'][('M','7')],a['states'][('M','7')])
  self.assertEqual(r['rating_transitions'][-1]['post_ratings']['Elo'],r['rating_transitions'][-2]['post_ratings']['Elo'])
  self.assertEqual([x['official_place'] for x in r['classified_performance']],[1,2]);self.assertFalse(r['publication_ready'])
 def test_nonfinisher_state_survives_and_experience_once(self):
  a=fixture();first=advance_cohort(**a);e=event('return',9,'Slalom',day='2026-12-13');row=copy.deepcopy(a['observations'][2]);row.update(e);row.update(result_status='FINISHED',official_place=1,elo_order=1,elo_group=1,placing_points_eligible=True)
  second=advance_cohort(**{**a,'events':[e],'observations':[row],'states':first['latest_rating_state']})
  t=second['rating_transitions'][0];self.assertEqual(t['pre_ratings'],first['latest_rating_state'][('M','3')]['ratings']);self.assertEqual((t['pre_experience'],t['post_experience']),(11,12))
 def test_two_additive_invocations_preserve_prior_batches(self):
  a=fixture();one=advance_cohort(**a);frozen=copy.deepcopy(one);e=event('next',9,day='2026-12-13');rows=copy.deepcopy(a['observations']);[x.update(e) for x in rows]
  r=advance_cohort(**{**a,'events':[e],'observations':rows,'states':one['latest_rating_state']});self.assertEqual(one,frozen)
  self.assertEqual(r['rating_transitions'][0]['pre_ratings'],one['latest_rating_state'][('M','1')]['ratings'])
 def test_active_streams_only_and_no_fabricated_official_place(self):
  a=fixture();r=advance_cohort(**a);t=r['rating_transitions'][0]
  for s in ['Downhill_Elo','Super G_Elo','Speed_Elo','Slalom_Elo','Combined_Elo']:self.assertEqual(t['pre_ratings'][s],t['post_ratings'][s])
  self.assertNotIn('official_place',r['rating_transitions'][2])
 def test_nonfinite_poststate_rejects_before_any_output(self):
  from unittest.mock import patch
  with patch('alpine_two_run_incremental.update_ordered_ratings',return_value={str(i):float('inf') for i in range(1,7)}):
   with self.assertRaisesRegex(IncrementalError,'nonfinite poststate'):advance_cohort(**fixture())
 def test_explicit_boundary_required(self):
  with self.assertRaisesRegex(IncrementalError,'boundary'):advance_cohort(**{**fixture(),'boundary':'annual-rebuild'})
 def test_missing_state_never_defaults_1300(self):
  a=fixture();a['states'].pop(('M','3'))
  with self.assertRaisesRegex(IncrementalError,'explicit prior'):advance_cohort(**a)
 def test_unresolved_eligible_blocks_whole_cohort(self):
  a=fixture();a['bindings'].pop(('M','1003'))
  with self.assertRaisesRegex(IncrementalError,'eligible identity'):advance_cohort(**a)
 def test_unknown_dns_identity_remains_internal_without_transition(self):
  a=fixture();a['bindings'].pop(('M','1007'));r=advance_cohort(**a);self.assertIsNone(r['observations'][-1]['canonical_athlete_id']);self.assertEqual(len(r['rating_transitions']),6)
 def test_code_sex_and_canonical_peer_conflicts_reject(self):
  for kind in ['code','sex','peer']:
   a=fixture()
   if kind=='code':a['bindings'][('M','1001')]['fis_code']='999'
   if kind=='sex':a['observations'][0]['sex']='L'
   if kind=='peer':a['bindings'][('M','1002')]['canonical_athlete_id']='1'
   with self.subTest(kind=kind),self.assertRaises(IncrementalError):advance_cohort(**a)
 def test_wrong_order_and_accepted_overlap_reject(self):
  a=fixture();a['states'][('M','1')]['last_event']=event()
  with self.assertRaisesRegex(IncrementalError,'overlap'):advance_cohort(**a)
  a=fixture();a['observations'][2]['elo_order']=1
  with self.assertRaisesRegex(IncrementalError,'rating-order'):advance_cohort(**a)
 def test_unknown_status_and_terminal_fake_rank_reject(self):
  for field,value in [('result_status','UNKNOWN'),('official_place',99)]:
   a=fixture();a['observations'][2][field]=value
   with self.subTest(field=field),self.assertRaises(IncrementalError):advance_cohort(**a)
 def test_rollover_not_silently_double_applied(self):
  a=fixture();a['states'][('M','1')]['last_event']['season']=2026
  with self.assertRaisesRegex(IncrementalError,'rollover'):advance_cohort(**a)
 def test_prepared_rollover_keeps_real_prior_event_without_second_decay(self):
  a=fixture();state=a['states'][('M','1')];state['last_event'].update(season=2026,date='2026-03-01');state['prepared_for_season']=2027;state['ratings']={stream:1385. for stream in STREAMS}
  r=advance_cohort(**a);self.assertEqual(r['rating_transitions'][0]['pre_ratings']['Elo'],1385.)
 def test_speed_remains_existing_classified_policy(self):
  a=fixture();e=event('speed',8,'Downhill');rows=copy.deepcopy(a['observations'][:2]);[r.update(e) for r in rows];a.update(events=[e],observations=rows);r=advance_cohort(**a);self.assertEqual(len(r['classified_performance']),2);self.assertNotEqual(r['rating_transitions'][0]['post_ratings']['Speed_Elo'],1300.)
  a['observations'][1].update(result_status='DNF1',official_place=None,placing_points_eligible=False,elo_group=4)
  with self.assertRaisesRegex(IncrementalError,'single-run nonclassified'):advance_cohort(**a)
 def test_annual_batch_change_does_not_rerate_accepted_prefix(self):
  a=fixture();one=advance_cohort(**a);frozen=copy.deepcopy(one)
  second_events=[event('second',9,day='2026-12-13'),event('third',10,day='2026-12-14')];second_rows=[]
  for e in second_events:
   rows=copy.deepcopy(a['observations']);[row.update(e) for row in rows];second_rows.extend(rows)
  updated_history=a['count_history']['M']+[dict(Season='2027',Distance='Giant Slalom',Event='World Cup')]*6
  two=advance_cohort(**{**a,'events':second_events,'observations':second_rows,'states':one['latest_rating_state'],'count_history':{'M':updated_history}})
  self.assertEqual(one,frozen);self.assertEqual(two['rating_transitions'][0]['pre_ratings'],one['latest_rating_state'][('M','1')]['ratings'])
  self.assertNotEqual(one['K_by_sex']['M']['Elo'],two['K_by_sex']['M']['Elo'])
  full=advance_cohort(**{**a,'events':a['events']+second_events,'observations':a['observations']+second_rows})
  self.assertNotEqual(full['rating_transitions'][0]['post_ratings']['Elo'],one['rating_transitions'][0]['post_ratings']['Elo'])
class ClassifiedAppendTest(unittest.TestCase):
 def example(self):
  import csv,io,hashlib
  from alpine_results_elo_replay import PREVIOUS_COLUMNS
  a=fixture();r=advance_cohort(**a);fields=['Sex','Date','Season','Race','Distance','Place','ID','Skier','Nation','Exp',*STREAMS,*PREVIOUS_COLUMNS.values()]
  out=io.StringIO(newline='');w=csv.DictWriter(out,fieldnames=fields,lineterminator='\n');w.writeheader();old={k:'' for k in fields};old.update(Sex='M',Date='2026-12-06',Season='2027',Race='7',Distance='Giant Slalom',Place='1',ID='1',Skier='Accepted Name',Nation='Country',Exp='10');w.writerow(old);raw=out.getvalue().encode()
  metadata={}
  for perf in r['classified_performance']:
   row={k:'' for k in fields};row.update(Sex='M',Date='2026-12-12',Season='2027',Race='8',Distance='Giant Slalom',Place=str(perf['official_place']),ID=perf['canonical_athlete_id'],Skier='Name'+perf['canonical_athlete_id'],Nation='Country')
   metadata[(perf['event_id'],perf['sex'],perf['canonical_athlete_id'])]=row
  return dict(accepted_bytes=raw,expected_sha256=hashlib.sha256(raw).hexdigest(),result=r,events=a['events'],legacy_rows=metadata,fields=fields)
 def test_finished_only_append_preserves_every_prefix_byte(self):
  import csv,io
  from alpine_two_run_incremental import append_classified_csv
  a=self.example();out=append_classified_csv(**a);self.assertTrue(out.startswith(a['accepted_bytes']));rows=list(csv.DictReader(io.StringIO(out.decode())));self.assertEqual(len(rows),3);self.assertEqual([r['Place'] for r in rows],['1','1','2']);self.assertEqual([r['ID'] for r in rows],['1','1','2'])
 def test_wrong_preimage_or_membership_never_publishes(self):
  from alpine_two_run_incremental import append_classified_csv
  a=self.example()
  with self.assertRaisesRegex(IncrementalError,'preimage'):append_classified_csv(**{**a,'expected_sha256':'0'*64})
  a=self.example();a['legacy_rows'].pop(next(iter(a['legacy_rows'])))
  with self.assertRaisesRegex(IncrementalError,'membership'):append_classified_csv(**a)
 def test_official_place_not_synthetic_order_and_duplicate_reject(self):
  from alpine_two_run_incremental import append_classified_csv
  a=self.example();next(iter(a['legacy_rows'].values()))['Place']='99'
  with self.assertRaisesRegex(IncrementalError,'metadata differs'):append_classified_csv(**a)
if __name__=='__main__':unittest.main(verbosity=2)
