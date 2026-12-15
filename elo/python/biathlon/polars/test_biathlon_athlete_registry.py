import ast,collections,copy,csv,dataclasses,hashlib,importlib.util,io,json,re,sys,tempfile,types,unicodedata,unittest
from pathlib import Path
import biathlon_athlete_registry as b
import cross_country_athlete_registry as c
from biathlon_official_adapter import IdentityResolver
ALIAS_PAIRS=[('BTKAZ13108200001', 'M', '4443'), ('BTLTU20904199901', 'L', '3097'), ('BTLTU21704198501', 'L', '906'), ('BTSWE10807199901', 'M', '3526'), ('BTUKR11804200401', 'M', '5061'), ('BTUSA20312200001', 'L', '3247'), ('BTGER12611200301', 'M', '5547'), ('BTSWE11608200101', 'M', '5548'), ('BTAUT12402200501', 'M', '5549'), ('BTUSA12102200201', 'M', '5550'), ('BTNOR22611200301', 'L', '5551'), ('BTITA22803200401', 'L', '5552'), ('BTUKR21207200501', 'L', '5553'), ('BTCZE21205200701', 'L', '5554'), ('BTSVK20408200701', 'L', '5555'), ('BTSLO12812200501', 'M', '5556'), ('BTROU11903200601', 'M', '5557'), ('BTFRA11305200501', 'M', '5558'), ('BTSVK10203200701', 'M', '5559'), ('BTSVK20712200301', 'L', '5560'), ('BTCAN20706200301', 'L', '5561')]
OPAQUE_NATIVES=['BT-CZE-M-SRERAD', 'BT-FIN-M-IKOHEI', 'BT-GER-M-SKLENG', 'ITA-16-IYWEZ', 'LTU-15-G8SZQ', 'NOR-16-1S64N', 'BT-SLO-M-LAHGAB', 'BT-SWE-W-GRAMAR', 'SWE-16-565EV', 'SWE-16-OKNQC', 'TUR-17-3EJB7', 'TUR-16-B8GCQ', 'BT-USA-M-MORJOH', 'USA-16-565EV']

def seed(native='IBU_NATIVE_1',local='',sex='M',**changes):
    d={f:'' for f in b.SEED_FIELDS};d.update(Name='Fixture Athlete',Country='NOR',Sex=sex,IBUId=native,LocalID=local,LocalSourceRole=b.SOURCE_ROLE if local else '',Aliases='[]',**{'A-tier':'' if local else '0'});d.update(changes);return d

class RegistryTests(unittest.TestCase):
    def test_eight_equal_numbers_in_raw_role_cannot_resolve_to_updater(self):
        for aid in ['5547','5548','5549','5550','5556','5557','5558','5559']:
            rows=[b.from_seed_row(seed('IBU_'+aid,aid))]
            with self.subTest(aid=aid),self.assertRaises(ValueError):b.lookup_binding(rows,native='IBU_'+aid,sex='M',source_role='combined_raw',local_id=aid)
            self.assertEqual(b.lookup_binding(rows,native='IBU_'+aid,sex='M',source_role=b.SOURCE_ROLE)['canonical_athlete_id'],aid)
    def test_both_sexes_equal_local_values_are_separate(self):
        rows=[b.from_seed_row(seed('ONE','7','M')),b.from_seed_row(seed('TWO','7','L'))];b.validate_rows(rows)
        self.assertEqual(len(b.legacy_aliases(rows,source_role=b.SOURCE_ROLE)),2)
        with self.assertRaises(c.RegistryConflict):b.lookup_binding(rows,native='ONE',sex='L',source_role=b.SOURCE_ROLE)
    def test_provider_only_never_actor_or_legacy_binding(self):
        rows=[b.from_seed_row(seed())]
        self.assertEqual(b.legacy_aliases(rows,source_role=b.SOURCE_ROLE),{});self.assertEqual(c.canonical_view(rows,sector='IBU'),[])
        self.assertIsNone(b.lookup_binding(rows,native='IBU_NATIVE_1',sex='M',source_role=b.SOURCE_ROLE))
        self.assertFalse(any(k in rows[0] for k in ['Elo','Pelo','rating']))
    def test_opaque_values_and_fourteen_retained_examples_preserved(self):
        self.assertEqual(len(OPAQUE_NATIVES),14)
        for native in OPAQUE_NATIVES:
            row=b.from_seed_row(seed(native));self.assertEqual(row['ibu_id'],native)
        for value in ['native with spaces','字-opaque',' native ']:self.assertEqual(b.from_seed_row(seed(value))['ibu_id'],value)
    def test_opaque_bad_type_empty_controls_and_overlength_hold(self):
        for value in ['', ' ', 'x\n', 'x\u200d', '\ud800', 'x'*257]:
            with self.subTest(value=repr(value)),self.assertRaises(ValueError):b.from_seed_row(seed(value))
        with self.assertRaises(ValueError):b.from_seed_row(seed(12))
    def test_no_cross_sector_numeric_or_native_coercion(self):
        row=b.from_seed_row(seed('123'))
        self.assertEqual(b.provider_key(row),('biathlon','IBU','123'))
        with self.assertRaises(ValueError):c.from_seed_row({k:v for k,v in seed('123').items() if k!='LocalSourceRole'},sector='CC')
    def test_exact_roundtrip_and_idempotent_seed_upsert(self):
        rows=[b.from_seed_row(seed('ONE','7')),b.from_seed_row(seed('TWO',sex='L'))]
        self.assertEqual(b.upsert(rows,rows[0]),rows)
        rendered=b.render_seed(rows)
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'registry.csv';p.write_text(rendered);loaded=b.load_registry(p)
        self.assertEqual(loaded,rows);self.assertEqual(b.render_seed(loaded),rendered)
    def test_no_automatic_namesake_merge(self):
        rows=[b.from_seed_row(seed('ONE'))];new=b.from_seed_row(seed('TWO'));self.assertEqual(len(b.upsert(rows,new)),2)
    def test_conflicting_native_or_local_peer_and_conjunction_hold(self):
        row=b.from_seed_row(seed('ONE','7'))
        with self.assertRaises(c.RegistryConflict):b.upsert([row],b.from_seed_row(seed('ONE','8')))
        with self.assertRaises(c.RegistryConflict):b.validate_rows([row,b.from_seed_row(seed('TWO','7'))])
        with self.assertRaises(c.RegistryConflict):b.validate_rows([row,dict(row,sex='L')])
        with self.assertRaises(c.RegistryConflict):b.lookup_binding([row],native='ONE',sex='M',source_role=b.SOURCE_ROLE,local_id='8')
    def test_role_and_firstski_inference_rejected(self):
        for changes in [{'LocalSourceRole':'combined_raw'},{'LocalSourceRole':''},{'FirstSkiSportID':'7'}]:
            with self.subTest(changes=changes),self.assertRaises(ValueError):b.from_seed_row(seed('ONE','7',**changes))
        with self.assertRaises(ValueError):b.from_seed_row(seed(LocalSourceRole=b.SOURCE_ROLE))
    def test_unknown_provider_metadata_never_gender_imputed_or_A_promoted(self):
        row=b.from_seed_row(seed(sex='',Country=''));self.assertEqual(row['sex'],'');self.assertEqual(c.canonical_view([row],sector='IBU'),[])
        for changes in [{'A-tier':'1'},{'FirstrecordedAdate':'2026-12-15'},{'LocalID':'7','LocalSourceRole':b.SOURCE_ROLE}]:
            with self.subTest(changes=changes),self.assertRaises(ValueError):b.from_seed_row(seed(sex='',Country='',**changes))
    def test_current_other_sector_schema_and_views_unchanged(self):
        expected=("Name","Country","Sex","Birthday","A-tier","FirstrecordedAdate","FirstSkiSportID","notes","FIScompetitorID","FIScode","FLGRID","Aliases")
        self.assertEqual(c.SEED_FIELDS,expected)
        for sector in ['CC','AL','JP','NK']:
            original={f:'' for f in c.SEED_FIELDS_WITH_LOCAL_ID};original.update(Name='Fixture',Country='Norway',Sex='M',LocalID='7',FIScompetitorID='123',FIScode='1000001',Aliases='[]',**{'A-tier':'1'})
            row=c.from_seed_row(original,sector=sector);self.assertEqual(c.seed_view([row],sector=sector),[original]);self.assertEqual(len(c.canonical_view([row],sector=sector)),1)
    def test_twentyone_actual_legacy_pairs_and_fictional_states_unchanged(self):
        self.assertEqual(len(ALIAS_PAIRS),21)
        rows=[];hist=[];aliases={}
        for i,(native,sex,aid) in enumerate(ALIAS_PAIRS):
            name='Fixture Actor '+str(i);rows.append(b.from_seed_row(seed(native,aid,sex,Name=name)));aliases[native]=aid
            hist.append(dict(Sex=sex,ID=aid,Skier=name,Nation='Fixture Nation',Birthday='2000-01-01',Date='2026-12-06',Exp='2',Elo='1456.25',Pelo='1444.5'))
        before=copy.deepcopy(hist);legacy=IdentityResolver(hist,aliases);newaliases=b.legacy_aliases(rows,source_role=b.SOURCE_ROLE);candidate=IdentityResolver(hist,newaliases)
        self.assertEqual(newaliases,aliases)
        for row in rows:
            args=dict(ibu_id=row['ibu_id'],official_name=row['display_name'],sex=row['sex']);self.assertEqual(legacy.resolve(**args),candidate.resolve(**args))
        self.assertEqual(hist,before)

if __name__=='__main__':unittest.main()
