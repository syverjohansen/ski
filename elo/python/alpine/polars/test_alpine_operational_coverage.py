import unittest,json,tempfile
from pathlib import Path
from datetime import date
from unittest.mock import patch
import alpine_results_update as update
from alpine_results_gap import MissingRace
FIX=Path(__file__).resolve().parent/'tests/fixtures/alpine-operational-current-20261214.json'
class OperationalCoverageTest(unittest.TestCase):
 def test_saved_both_sexes_stale_and_eight_event_coverage(self):
  d=json.loads(FIX.read_text());events=d['events'];self.assertEqual(len(events),8);self.assertEqual(sum(x['recap_week'] for x in events),5)
  self.assertEqual({e['native'] for e in events if e['sex']=='L'},{'131601','131602','131603'})
  self.assertEqual({e['native'] for e in events if e['source_view']=='expanded_two_run'},{'131705','131706','131707'})
  self.assertTrue(all(e['retained_deferral_source_member'] and not e['body_revalidated'] for e in events))
 def test_actual_updater_guard_blocks_entire_acquired_batch(self):
  d=json.loads(FIX.read_text());gaps=[MissingRace(date=e['date'],sex=e['sex'],season=2027,race=int(e['local_race']),city=e['venue'],country='source-country',distance=e['discipline'],results_url=e['official_url']) for e in d['events']]
  with tempfile.TemporaryDirectory() as root:
   p=Path(root);inputs={k:p/k for k in ['schedule','men_chrono','ladies_chrono','aliases']}
   for f in inputs.values():f.write_text('fictional input')
   with patch.object(update,'find_missing_races',return_value=(gaps,17)),patch.object(update,'acquire_backfill',return_value={'requires_rating_performance_view_migration':True}) as acquisition,patch.object(update,'build_deferral',return_value={'status':'fictional-fixture'}),patch.object(update,'map_identities') as identity,patch.object(update,'replay_results') as replay,patch.object(update,'promote_results') as promotion:
    with self.assertRaises(update.TwoRunViewMigrationRequired):update.build_results_update(**inputs,as_of=date(2026,12,13),output_root=p/'out')
    acquisition.assert_called_once();identity.assert_not_called();replay.assert_not_called();promotion.assert_not_called()
if __name__=='__main__':unittest.main(verbosity=2)
