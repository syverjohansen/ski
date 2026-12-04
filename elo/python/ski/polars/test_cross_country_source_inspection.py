import copy,json,unittest
from datetime import date
from cross_country_fantasyxc_review import auto_promote_candidates,FantasyXCReviewError
from cross_country_announced_rosters import load_announced_rosters,AnnouncedRosterError
from cross_country_source_identity_curation import validate_inspection_markers,SourceCurationError
import test_cross_country_source_identity_curation as source_fixture
from cross_country_results_identity import load_history

class SourceInspectionTests(unittest.TestCase):
    def setUp(self):
        self.h=source_fixture.SourceCurationTests();self.h.setUp();self.addCleanup(self.h.doCleanups);self.f=self.h.fixture
        self.h.resolve();self.out=self.f.root/'source-only.json'
    def promote(self,mode):
        f=self.f
        return auto_promote_candidates(candidates_path=f.output,logical_date=f.logical_date,men_chrono=f.men,ladies_chrono=f.ladies,men_identity_history=f.full_men,ladies_identity_history=f.full_ladies,output_path=self.out,participation_only=mode)
    def test_all_three_unready_identities_retained_without_model_permissions(self):
        self.promote(True);d=json.loads(self.out.read_bytes())
        self.assertEqual({x['canonical_athlete_id'] for x in d['eligibility_holds']},{'6795','12337','3290955'})
        self.assertTrue(all(type(v)is bool and v is False for v in d['permissions'].values()))
        self.assertFalse(any('rating_eligibility' in row for row in d['entries']))
        self.assertTrue({'6795','12337','3290955'} <= {x['canonical_athlete_id'] for x in d['entries']})
        with self.assertRaises(AnnouncedRosterError):load_announced_rosters(self.out,logical_date=date(2026,12,4),athletes=self.h.athletes)
        known={**load_history(self.f.full_men,self.f.full_ladies)[0],**self.h.athletes}
        self.assertTrue(load_announced_rosters(self.out,logical_date=date(2026,12,4),athletes=known,participation_only=True))
    def test_full_promotion_still_holds_same_unready_candidates(self):
        self.promote(False);d=json.loads(self.out.read_bytes())
        self.assertFalse({'6795','12337','3290955'} & {x['canonical_athlete_id'] for x in d['entries']})
        self.assertEqual({x['canonical_athlete_id'] for x in d['unresolved'] if x.get('identity_resolved')},{'6795','12337','3290955'})
    def test_mode_is_strict_bool(self):
        for value in ['true','false',1,0,None,[],{}]:
            with self.subTest(value=value),self.assertRaises(FantasyXCReviewError):self.promote(value)
    def test_permission_and_phase_escalations_reject(self):
        self.promote(True);d=json.loads(self.out.read_bytes())
        for key in d['permissions']:
            for value in [True,0,'false',None]:
                changed=copy.deepcopy(d);changed['permissions'][key]=value
                with self.subTest(key=key,value=value),self.assertRaises(SourceCurationError):validate_inspection_markers(changed,True)
        for key,value in [('participation_only',1),('phase','full_forecast')]:
            changed=copy.deepcopy(d);changed[key]=value
            with self.assertRaises(SourceCurationError):validate_inspection_markers(changed,True)
        changed=copy.deepcopy(d);changed['permissions']['extra']=False
        with self.assertRaises(SourceCurationError):validate_inspection_markers(changed,True)
        changed=copy.deepcopy(d);changed['allow_models']=True
        with self.assertRaises(SourceCurationError):validate_inspection_markers(changed,True)
    def test_inspection_cannot_open_optional_ledger(self):
        f=self.f
        with self.assertRaisesRegex(FantasyXCReviewError,'does not read'):
            auto_promote_candidates(candidates_path=f.output,logical_date=f.logical_date,men_chrono=f.men,ladies_chrono=f.ladies,men_identity_history=f.full_men,ladies_identity_history=f.full_ladies,output_path=self.out,participation_only=True,prediction_ledger=f.root/'must-not-open.csv')
if __name__=='__main__':unittest.main()
