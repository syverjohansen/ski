"""Portable standard-library tests; supplied counts only, no repository fixtures."""
import unittest
from cross_country_frequency_k import *

def snapshot(sex='L',season=2025,overall=24,sprint=6,entries=240,last='2025-03-01',selector='legacy_filtered_elo_v1'):
 cc={s:0 for s in STREAMS};ee=dict(cc);cc.update(Overall=overall,Sprint=sprint);ee.update(Overall=entries,Sprint=sprint*10)
 return SeasonCounts(sex,season,last,ee,cc,selector,'a'*64)
class CalculatorTests(unittest.TestCase):
 def hist(self,c,stream='Sprint',sex='L',year=2025):return historical_k(c,sex=sex,season=year,stream=stream,selector_id='legacy_filtered_elo_v1')
 def pred(self,c,stream='Sprint',sex='L',year=2026,day='2025-11-01'):return predictive_k(c,sex=sex,season=year,day=day,stream=stream,selector_id='legacy_filtered_elo_v1')
 def test_24_over_6(self):self.assertEqual(self.hist([snapshot()])['K'],2.)
 def test_base_preserved_not_doubled(self):
  c=snapshot();older=snapshot(season=2024,entries=360,last='2024-03-01');r=self.hist([c,older]);self.assertEqual(r['Overall_base'],1.5);self.assertEqual(r['K'],3.)
 def test_cap5(self):self.assertEqual(self.hist([snapshot(overall=240,sprint=1,entries=2400)])['K'],5.)
 def test_floor1(self):self.assertEqual(legacy_entry_k(200,100),1.)
 def test_Overall_unchanged_historical(self):
  c=[snapshot(season=2024,entries=360,last='2024-03-01'),snapshot()];self.assertEqual(self.hist(c,'Overall')['K'],legacy_entry_k(240,360))
 def test_Overall_unchanged_predictive(self):
  c=[snapshot(season=2024,entries=360,last='2024-03-01'),snapshot()];self.assertEqual(self.pred(c,'Overall')['K'],legacy_entry_k(240,360))
 def test_predictive_current_season_append(self):
  c=[snapshot()];a=self.pred(c);c.append(snapshot(season=2026,overall=500,sprint=250,entries=10000,last='2026-03-01'));self.assertEqual(a,self.pred(c))
 def test_same_day_append_invariant(self):
  c=[snapshot()];a=self.pred(c);c.append(snapshot(season=2026,last='2025-11-01'));self.assertEqual(a,self.pred(c))
 def test_same_day_prior_anchor_reject(self):
  with self.assertRaises(ValueError):self.pred([snapshot(last='2025-11-01')])
 def test_missing_anchor(self):
  r=self.pred([]);self.assertEqual(r['K'],1.);self.assertFalse(r['frequency_supported']);self.assertIsNone(r['anchor_season'])
 def test_zero_discipline(self):
  r=self.pred([snapshot(sprint=0)]);self.assertEqual(r['K'],1.);self.assertFalse(r['frequency_supported']);self.assertEqual(r['discipline_contexts'],0)
 def test_missing_historical_target_reject(self):
  with self.assertRaises(ValueError):self.hist([])
 def test_sex_separate(self):
  c=[snapshot(),snapshot(sex='M',overall=24,sprint=12,entries=240)];self.assertEqual(self.hist(c)['K'],2.);self.assertEqual(self.hist(c,sex='M')['K'],2**.5)
 def test_duplicate_season_reject(self):
  with self.assertRaises(ValueError):self.hist([snapshot(),snapshot()])
 def test_selector_mismatch_reject(self):
  with self.assertRaises(ValueError):self.hist([snapshot(selector='accepted_incremental_v1')])
 def test_invalid_bool_float_counts(self):
  for n in (True,0.,float('inf'),-1):
   with self.assertRaises(ValueError):legacy_entry_k(n,100)
 def test_snapshots_do_not_mutate_input(self):
  a=snapshot()
  with self.assertRaises(TypeError):a.entries['Overall']=999
 def test_count_full_context_not_entries(self):
  rr=[dict(context_key=str(i)*64,sex='L',season=2025,day='2025-01-01',entries=n,streams=['Overall','Distance']) for i,n in ((1,3),(2,100))]
  c=counts_from_admitted(rr,sex='L',season=2025,selector_id='legacy_filtered_elo_v1',source_sha256='a'*64);self.assertEqual(c.contexts['Distance'],2);self.assertEqual(c.entries['Distance'],103)
 def test_duplicate_context_reject(self):
  r=dict(context_key='1'*64,sex='L',season=2025,day='2025-01-01',entries=3,streams=['Overall'])
  with self.assertRaises(ValueError):counts_from_admitted([r,r],sex='L',season=2025,selector_id='legacy_filtered_elo_v1',source_sha256='a'*64)

 def test_bad_source_authority_reject(self):
  c=snapshot()
  with self.assertRaises(ValueError):SeasonCounts(c.sex,c.season,c.last_result_day,dict(c.entries),dict(c.contexts),c.selector_id,'not-a-source-sha')
 def test_subset_reject(self):
  c=snapshot();cc=dict(c.contexts);cc['Sprint']=25
  with self.assertRaises(ValueError):SeasonCounts(c.sex,c.season,c.last_result_day,dict(c.entries),cc,c.selector_id,c.source_sha256)
 def test_all9_required(self):
  c=snapshot();cc=dict(c.contexts);del cc['Classic']
  with self.assertRaises(ValueError):SeasonCounts(c.sex,c.season,c.last_result_day,dict(c.entries),cc,c.selector_id,c.source_sha256)
 def test_lookup_has_no_rating_or_state_output(self):
  r=self.pred([snapshot()]);self.assertNotIn('state',r);self.assertNotIn('ratings',r)
if __name__=='__main__':unittest.main()
