from copy import deepcopy
import unittest
from alpine_private_reconstruction import plan_sources,reconstruct,query_features,STREAMS,BASE

HASHES={'raw':'a'*64,'primary':'b'*64}
def row(actor,place,day,race=1,role='primary',**kw):
 r=dict(Date=day,City='Toy',Country='Toyland',Sex='M',Distance='Slalom',Event='World Cup' if role=='primary' else 'European Cup',Season=str(int(day[:4])+(day[5:7]>='05')),Race=str(race),ID=str(actor),Place=str(place),Skier='Actor '+str(actor),Nation='X')
 r.update(kw);return r

def sources():
 return {'primary':[row(1,1,'2020-01-01'),row(2,2,'2020-01-01')],
         'raw':[row(1,1,'2020-01-02',10,'raw'),row(3,2,'2020-01-02',10,'raw')]}
class Sink:
 def __init__(self):self.streams=[];self.features=[];self.days=[]
 def stream(self,*r):self.streams.append(r)
 def feature(self,*r):self.features.append(r)
 def daily(self,r):self.days.append(r)

def run(src):
 p=plan_sources(src,HASHES,'2025-01-01');s=Sink()
 if p['construction_pass']:reconstruct(p,s)
 return p,s

class ReconstructionTests(unittest.TestCase):
 def test_full_source_accounting_no_mutation_and_original_ties_gaps(self):
  src=sources();src['raw'] += [row(4,9,'2020-01-03',11,'raw'),row(5,9,'2020-01-03',11,'raw')];before=deepcopy(src)
  p,s=run(src);self.assertEqual(src,before);self.assertEqual(p['counts']['all_source_rows_accounted'],6)
  self.assertEqual(p['counts']['private_event_count'],3);self.assertTrue(p['construction_pass'])
  self.assertEqual({(x['role'],x['record']) for x in p['source_index']},{('primary',1),('primary',2),('raw',1),('raw',2),('raw',3),('raw',4)})

 def test_fixed_reference_and_no_anchor_event_has_no_supplemental_update(self):
  src=sources();src['raw'] += [row(4,1,'2020-01-03',11,'raw'),row(5,2,'2020-01-03',11,'raw')];p,s=run(src)
  ref1=next(r for r in s.days if r['id']=='1' and r['date']=='2020-01-01')['states']['Elo']
  day2=next(r for r in s.days if r['id']=='1' and r['date']=='2020-01-02')['states']['Elo'];self.assertEqual(day2,ref1)
  self.assertLess(next(r for r in s.days if r['id']=='3')['states']['Elo'],BASE)
  self.assertTrue(all(v==BASE for r in s.days if r['id'] in {'4','5'} for v in r['states'].values()))

 def test_future_reference_membership_never_changes_past_supplemental_history(self):
  src=sources();p,a=run(src);future=deepcopy(src);future['primary'] += [row(3,1,'2020-02-01',2),row(1,2,'2020-02-01',2)];_,b=run(future)
  self.assertEqual(a.days,[r for r in b.days if r['date']<'2020-02-01'])

 def test_all_train_features_equal_strict_prior_date_query_not_poststate(self):
  src=sources();src['primary'] += [row(1,2,'2020-01-01',2),row(2,1,'2020-01-01',2)];p,s=run(src)
  for number,actor,features in s.features:
   when=next(e['date'] for e in p['events'] if e['number']==number)
   self.assertEqual(features,query_features(s.days,actor,when))
  same_day=[f for number,a,f in s.features if a=='1' and next(e['date'] for e in p['events'] if e['number']==number)=='2020-01-01']
  self.assertEqual(len(same_day),2);self.assertTrue(all(v==BASE for f in same_day for v in f.values()))

 def test_conflict_quarantines_entire_event_not_one_actor_or_better_place(self):
  src=sources();src['raw'] += [row(1,1,'2020-01-03',11,'raw'),row(3,38,'2020-01-03',11,'raw'),row(3,39,'2020-01-03',11,'raw')];p,s=run(src)
  bad=next(e for e in p['events'] if e['date']=='2020-01-03');self.assertIn('CONFLICTING_ACTOR_OBSERVATIONS',bad['quarantine']);self.assertEqual(bad['actors'],{'1','3'})
  rows=[r for stream,r in s.streams if r[0]==bad['number']];self.assertTrue(rows)
  self.assertTrue(all(r[2]==r[3] and r[4] is False for r in rows))
  self.assertEqual(len(next(o for o in bad['observations'].values() if o['id']=='3')['alternatives']),2)

 def test_identical_collapse_preserves_every_locator_and_phase_is_not_collapsed(self):
  src=sources();src['raw'].append(deepcopy(src['raw'][0]));p,s=run(src)
  self.assertEqual(p['counts']['identical_logical_extra_occurrences'],1);self.assertEqual(p['counts']['all_source_rows_accounted'],5)
  src=sources();src['raw'][0]['run_phase']='first';src['raw'].append(dict(src['raw'][0],run_phase='second'));p,s=run(src)
  e=next(e for e in p['events'] if e['role']=='raw');self.assertEqual(len(e['observations']),3);self.assertIn('MULTIPLE_PHASE_OBSERVATIONS_PER_ACTOR',e['quarantine'])

 def test_structural_warnings_are_classified_before_arithmetic(self):
  src=sources();src['raw'] += [row(7,1,'2020-01-03',11,'raw',Distance='Indoor'),row(8,1,'2020-01-04',12,'raw',Nation=''),row(9,1,'2020-01-05',13,'raw',Season='2040')]
  p,s=run(src);reasons=set().union(*(e['quarantine'] for e in p['events']))
  self.assertTrue({'UNSUPPORTED_DISCIPLINE','MISSING_SOURCE_CONTEXT_OR_IDENTITY_TEXT','RECORDED_SEASON_DATE_MISMATCH'}<=reasons)
  self.assertEqual(p['counts']['all_source_rows_accounted'],7)

 def test_source_ordinal_reuse_dates_disambiguated_same_day_context_quarantined(self):
  src=sources();src['raw'] += [row(4,1,'2020-01-03',10,'raw')];p,s=run(src)
  self.assertTrue(any(e['warnings'] for e in p['events']));self.assertFalse(any('SOURCE_LOCAL_ORDINAL_SAME_DATE_CONTEXT_COLLISION' in e['quarantine'] for e in p['events']))
  src=sources();src['raw'].append(row(4,1,'2020-01-02',10,'raw',City='Other'));p,s=run(src)
  self.assertTrue(all('SOURCE_LOCAL_ORDINAL_SAME_DATE_CONTEXT_COLLISION' in e['quarantine'] for e in p['events'] if e['role']=='raw'))

 def test_exact_cross_source_alias_vs_ambiguous_join_quarantines_all_members(self):
  src=sources();src['raw'] += [dict(r,Race='88') for r in src['primary']];p,s=run(src)
  self.assertEqual(p['counts']['exact_cross_source_aliases'],1);self.assertEqual(p['counts']['private_event_count'],2)
  src=sources();src['raw'] += [dict(src['primary'][0],Race='88'),dict(src['primary'][1],Race='88',Place='3')];p,s=run(src)
  affected=[e for e in p['events'] if e['date']=='2020-01-01'];self.assertEqual(len(affected),2)
  self.assertTrue(all('UNRECONCILED_CROSS_SOURCE_COHORT' in e['quarantine'] for e in affected))

 def test_same_day_cross_domain_component_is_whole_event_quarantine(self):
  src=sources();src['primary'] += [row(1,1,'2020-01-02',2),row(2,2,'2020-01-02',2)];p,s=run(src)
  affected=[e for e in p['events'] if e['date']=='2020-01-02'];self.assertEqual(len(affected),2)
  self.assertTrue(all('INCOMPARABLE_SAME_DAY_SOURCE_DOMAINS' in e['quarantine'] for e in affected))

 def test_calendar_gap_discount_once_and_query_includes_latest_prior_result(self):
  src=sources();src['raw'] += [row(1,1,'2022-01-02',30,'raw'),row(3,2,'2022-01-02',30,'raw')];p,s=run(src)
  last=next(r for r in s.days if r['id']=='1' and r['date']=='2020-01-02');q=query_features(s.days,'1','2022-01-02')
  self.assertAlmostEqual(q['Elo'],BASE+(last['states']['Elo']-BASE)*.85**2)
  before=next(f for number,a,f in s.features if a=='1' and next(e['date'] for e in p['events'] if e['number']==number)=='2022-01-02');self.assertEqual(q,before)

 def test_complete_official_typed_preimage_required_annotation_no_rank_adoption(self):
  src=sources();r=src['raw'][0];overlay={'input_raw_sha256':HASHES['raw'],'entries':[{'input_record_indices':[1], 'exact_structural_preimages':[{k:{'value':v} for k,v in r.items()}], 'canonical_place':None,'rating_admission':'HOLD','official_event_id':'101','official_source_sha256':'c'*64,'canonical_status':'DNF2'}]}
  p=plan_sources(src,HASHES,'2025-01-01',overlay);e=next(e for e in p['events'] if e['role']=='raw');self.assertIn('OFFICIAL_STATUS_ONLY_UNRESOLVED_SOURCE_PHASE',e['quarantine'])
  self.assertEqual(src['raw'][0]['Place'],'1');self.assertIsNone(next(iter(next(o for o in e['observations'].values() if o['id']=='1')['alternatives'].values()))['official_annotation']['canonical_place'])
  overlay['entries'][0]['exact_structural_preimages'][0]['Place']['value']='99'
  with self.assertRaisesRegex(ValueError,'OFFICIAL_TYPED_PREIMAGE_MISMATCH'):plan_sources(src,HASHES,'2025-01-01',overlay)

 def test_reference_anchor_eligibility_is_stream_specific(self):
  src=sources();src['raw'] += [row(1,1,'2020-01-03',11,'raw',Distance='Downhill'),row(3,2,'2020-01-03',11,'raw',Distance='Downhill')]
  p,s=run(src)
  last=next(r for r in s.days if r['id']=='3' and r['date']=='2020-01-03')
  self.assertEqual(last['states']['Downhill_Elo'],BASE)
  self.assertFalse(last['private_reference_stream_membership']['Downhill_Elo'])

 def test_source_metadata_only_actor_retained_without_future_membership(self):
  src=sources();src['primary'].append(row(9,0,'2020-05-01',0,Event='Offseason'))
  src['raw'].append(row(99,1,'2030-01-01',90,'raw'))
  p=plan_sources(src,HASHES,'2025-01-01')
  self.assertIn('9',p['pre_cutoff_source_actor_ids']);self.assertNotIn('99',p['pre_cutoff_source_actor_ids'])
  self.assertEqual(p['counts']['all_source_rows_accounted'],6)
