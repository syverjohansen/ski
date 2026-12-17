"""Portable supplied-metadata tests; no repository fixtures, files or ratings."""
import copy,unittest,json,hashlib
from cross_country_frequency_k import STREAMS,predictive_k,historical_k
from cross_country_frequency_k_census import historical_view_census,incremental_prior_census
# Exact reconciled accepted helper as a supplied-only test fixture.
TEAM_DISTANCES={"Rel","Ts"}
def stream_includes(stream: str, distance: str, technique: str) -> bool:
    is_sprint = distance == "Sprint"
    is_distance = not is_sprint and distance not in TEAM_DISTANCES
    is_classic = technique in {"C", "N/A"}
    is_freestyle = technique == "F"
    rules = {
        "Elo": True,
        "Distance_Elo": is_distance,
        "Distance_C_Elo": is_distance and is_classic,
        "Distance_F_Elo": is_distance and is_freestyle,
        "Sprint_Elo": is_sprint,
        "Sprint_C_Elo": is_sprint and is_classic,
        "Sprint_F_Elo": is_sprint and is_freestyle,
        "Classic_Elo": is_classic,
        "Freestyle_Elo": is_freestyle,
    }
    return rules[stream]


AUTH=dict(sex='L',horizon=('2020-01-01','2026-01-01'),container_sha256='a'*64,selector_sha256='b'*64)
def row(race=1,actor=1,day='2025-01-01',season=2025,distance='Sprint',tech='C',event='World Cup'):
 return dict(Sex='L',Season=season,Race=race,Date=day,ID=actor,Event=event,Distance=distance,Technique=tech)
def views(rows):
 # Explicit memberships of the five supplied fixture formats, not a producer selector.
 table={('Sprint','C'):('Overall','Sprint','Sprint_C','Classic'),('Sprint','F'):('Overall','Sprint','Sprint_F','Freestyle'),('10','C'):('Overall','Distance','Distance_C','Classic'),('10','F'):('Overall','Distance','Distance_F','Freestyle'),('0','N/A'):('Overall','Distance')}
 return {s:[r for r in rows if s in table[(r['Distance'],r['Technique'])]] for s in STREAMS}
def inc(rows,**kw):
 return incremental_prior_census(rows,target_season=2026,query_day='2025-11-01',stream_includes=stream_includes,**(AUTH|kw))
def hist(v,**kw):return historical_view_census(v,**(AUTH|kw))
class CensusTests(unittest.TestCase):
 def test_all9_direct_calculator_consumption(self):
  rr=[]
  for n,(d,t) in enumerate((('Sprint','C'),('Sprint','F'),('10','C'),('10','F'),('0','N/A')),1):
   rr.extend([row(race=n,actor=i,distance=d,tech=t) for i in (1,2)])
  c=hist(views(rr));s=c['seasons'][0]
  self.assertEqual(set(s.entries),set(STREAMS));self.assertTrue(all(s.entries[k]==2*s.contexts[k]>0 for k in STREAMS));self.assertEqual(s.contexts['Overall'],5)
  self.assertEqual(historical_k(c['seasons'],sex='L',season=2025,stream='Sprint_C',selector_id='legacy_filtered_elo_v1')['K'],5**.5)
 def test_actual_incremental_membership(self):
  c=inc([row()])['seasons'][0]
  self.assertEqual([s for s in STREAMS if c.contexts[s]],['Overall','Sprint','Sprint_C','Classic'])
 def test_zero_NA_selector_mismatch_not_repaired(self):
  r=row(distance='0',tech='N/A',event='Tour de Ski');v={s:([r] if s in ('Overall','Distance') else []) for s in STREAMS}
  h=hist(v)['seasons'][0];i=inc([r]);a=i['seasons'][0]
  self.assertEqual(h.contexts['Classic'],0);self.assertEqual(h.contexts['Distance_C'],0);self.assertEqual(a.contexts['Classic'],1);self.assertEqual(a.contexts['Distance_C'],1);self.assertFalse(i['receipt']['study_selector_transfer_validated'])
 def test_GC_normal_counts(self):
  s=inc([row(),row(race=2,distance='0',tech='N/A',event='Tour de Ski')])['seasons'][0];self.assertEqual(s.contexts['Overall'],2);self.assertEqual(s.entries['Overall'],2)
 def test_contexts_not_entries(self):
  s=inc([row(actor=i) for i in range(1,5)]+[row(race=2,actor=5)])['seasons'][0];self.assertEqual(s.contexts['Sprint'],2);self.assertEqual(s.entries['Sprint'],5)
 def test_parent_Overall_required(self):
  v=views([row()]);v['Overall']=[]
  with self.assertRaises(ValueError):hist(v)
 def test_single_view_not_all9(self):
  with self.assertRaises(ValueError):hist({'Sprint':[row()]})
 def test_partial_field_reject(self):
  v=views([row(),row(actor=2)]);v['Sprint_C']=[row()]
  with self.assertRaises(ValueError):hist(v)
 def test_duplicate_member_source_rows_preserved(self):
  c=inc([row(),row()]);self.assertEqual(c['seasons'][0].entries['Overall'],2);self.assertEqual(c['seasons'][0].contexts['Overall'],1)
  proof=c['receipt']['season_content_bindings'][0]['payload']['contexts'][0];self.assertEqual(proof['distinct_native_members'],1);self.assertEqual(proof['repeated_members'],{'1':2})
 def test_same_native_context_conflicting_day(self):
  with self.assertRaises(ValueError):inc([row(),row(actor=2,day='2025-01-02')])
 def test_format_conflict(self):
  with self.assertRaises(ValueError):inc([row(),row(actor=2,tech='F')])
 def test_cross_view_conflict(self):
  v=views([row()]);v['Sprint']=[row(tech='F')]
  with self.assertRaises(ValueError):hist(v)
 def test_offseason_literal_incremental_rule(self):
  c=inc([row(),{'Event':'Offseason','Date':'bad synthetic date'}]);self.assertEqual(c['seasons'][0].entries['Overall'],1);self.assertEqual(c['receipt']['excluded_Offseason_marker_rows'],1)
 def test_historical_wrong_stage_rejected_not_subtracted(self):
  with self.assertRaises(ValueError):hist(views([row(event='Offseason')]))
 def test_prior_only_no_current_candidate_input(self):
  c=inc([row(),row(season=2026,day='2025-11-01',race=99)]);self.assertEqual([s.season for s in c['seasons']],[2025]);self.assertEqual(c['receipt']['candidate_rows_consumed'],0)
 def test_current_append_content_invariance(self):
  a=inc([row()]);b=inc([row(),row(season=2026,race=99,day='2025-11-01')],container_sha256='c'*64)
  self.assertEqual(a['seasons'],b['seasons']);self.assertNotEqual(a['receipt']['reference_horizon']['container_sha256'],b['receipt']['reference_horizon']['container_sha256'])
 def test_future_oldseason_date_rejected(self):
  with self.assertRaises(ValueError):inc([row(day='2025-11-01')])
 def test_last_day_from_admitted_contexts(self):
  c=inc([row(day='20250102'),row(race=2,actor=2,day='2025-02-01')]);self.assertEqual(c['seasons'][0].last_result_day,'2025-02-01')
 def test_horizon(self):
  with self.assertRaises(ValueError):inc([row(day='2019-12-31')])
 def test_no_fake_empty_snapshot(self):
  c=inc([]);self.assertEqual(c['seasons'],());self.assertEqual(c['receipt']['status'],'UNSUPPORTED_EMPTY_CENSUS')
 def test_sex_separate(self):
  with self.assertRaises(ValueError):inc([row()|{'Sex':'M'}])
 def test_typed_keys(self):
  for k,v in [('ID',True),('ID','001'),('Season',2025.),('Race',-1),('Date','2025-02-30')]:
   with self.assertRaises(ValueError):inc([row()|{k:v}])
 def test_missing_metadata_no_invented_defaults(self):
  r=row();del r['Technique']
  with self.assertRaises(ValueError):inc([r])
 def test_scalar_K_consumes_prior_snapshot(self):
  c=inc([row()]);v=predictive_k(c['seasons'],sex='L',season=2026,day='2025-11-01',stream='Sprint_C',selector_id='accepted_incremental_v1');self.assertEqual(v['K'],1.)
 def test_content_vs_container_digest(self):
  c=inc([row()]);b=c['receipt']['season_content_bindings'][0];digest=hashlib.sha256(json.dumps(b['payload'],sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()
  self.assertEqual(digest,b['content_sha256']);self.assertEqual(digest,c['seasons'][0].source_sha256);self.assertNotEqual(digest,AUTH['container_sha256'])
 def test_no_mutation_or_rating_field_dependency(self):
  rr=[row()|{'Elo':1200.,'Pelo':1300.,'Place':1}];before=copy.deepcopy(rr);a=inc(rr);self.assertEqual(before,rr);rr[0]['Elo']=2400.;rr[0]['Place']=99;self.assertEqual(a['seasons'],inc(rr)['seasons'])
 def test_invalid_source_binding(self):
  with self.assertRaises(ValueError):inc([row()],container_sha256='unknown')
 def test_selector_return_type(self):
  with self.assertRaises(ValueError):incremental_prior_census([row()],target_season=2026,query_day='2025-11-01',stream_includes=lambda *a:1,**AUTH)
 def test_deterministic_input_order(self):
  rr=[row(actor=2),row(actor=1)];self.assertEqual(inc(rr)['seasons'],inc(list(reversed(rr)))['seasons'])
 def test_reference_horizon_bound_in_content(self):
  a=inc([row()]);b=inc([row()],horizon=('2019-01-01','2026-01-01'))
  self.assertEqual(a['seasons'][0].entries,b['seasons'][0].entries);self.assertNotEqual(a['seasons'][0].source_sha256,b['seasons'][0].source_sha256)
 def test_member_identity_not_only_totals(self):
  a=inc([row(actor=1)]);b=inc([row(actor=2)]);self.assertEqual(a['seasons'][0].entries,b['seasons'][0].entries);self.assertNotEqual(a['seasons'][0].source_sha256,b['seasons'][0].source_sha256)
 def test_reference_seasons_explicit(self):
  a=inc([row(season=2024,day='2024-03-01'),row()]);self.assertEqual(a['receipt']['reference_seasons'],[2024,2025])
 def test_explicit_blank_metadata_preserves_actual_helper(self):
  s=inc([row(distance='',tech='')])['seasons'][0]
  self.assertEqual(s.contexts['Overall'],1);self.assertEqual(s.contexts['Distance'],1);self.assertEqual(s.contexts['Classic'],0)
 def test_receipt_serializable_counts_and_reference(self):
  c=inc([row(),row(actor=2),row(race=2,season=2024,day='2024-01-01')]);json.dumps(c['receipt'],allow_nan=False)
  self.assertEqual(c['receipt']['entry_reference_max_by_stream']['Overall'],2);self.assertEqual(c['receipt']['count_summary'][-1]['last_result_day'],'2025-01-01')
class MultisetTests(unittest.TestCase):
 def test_missing_repeat_not_hidden_by_same_ID_set(self):
  v=views([row(),row()]);v['Sprint_C']=[row()]
  with self.assertRaises(ValueError):hist(v)
 def test_1960_context_shape_preserved(self):
  rr=[row(day='1960-03-19',season=1960,race=5,actor=1096,distance='50',tech='N/A',event='Pre World Cup')|dict(Sex='M',City='Holmenkollen',MS='0')]*2
  c=inc(rr,sex='M',horizon=('1950-01-01','2026-01-01'));self.assertEqual(c['seasons'][0].entries['Overall'],2);self.assertEqual(c['seasons'][0].contexts['Distance_C'],1)
if __name__=='__main__':unittest.main()
