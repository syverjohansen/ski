import copy,csv,hashlib,io,json,tempfile,unittest
from pathlib import Path
from cross_country_provider_prediction import build_provider_ledger,ProviderPredictionError,QUAL_SCHEMA,STREAMS,sha
from cross_country_prediction_capture import capture,SCHEMA,fis_catalog_url,flgr_index_url
from cross_country_fis_prediction_replay import replay_fis_prediction_elo
from cross_country_results_elo_replay import regress_rating

H='a'*64
def dump(path,obj):path.write_text(json.dumps(obj));return sha(path.read_bytes())
def ident(provider,n,sex='M'):return dict(provider=provider,sex=sex,source_athlete_id=('fis:cc:competitor:' if provider=='fis' else 'flgr:')+str(n))
def rates(v):return {s:v for s in STREAMS}
def setup(root,category="CIT"):
    source=root/'captured';m={'schema_version':SCHEMA,'season':2027,'from_date':'2026-11-20','as_of':'2026-12-08','providers':['fis','flgr'],'races':[{'provider':'fis','source_url':'https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=1','date':'2026-11-23','sex':'M'},{'provider':'flgr','source_url':'https://flgr-results.ru/results/7/1','date':'2026-11-23','sex':'M'}],'bounds':{'max_requests':4,'max_response_bytes':2000000,'max_total_bytes':8000000,'timeout_seconds':30}}
    catalog='<select id="categorycode">'+''.join(f'<option value="{s}">{s}</option>' for s in ['WC','SWC','WSC','OWG','CIT','MAS','ML','WLC','NEWCC'])+'</select>'
    index='<table><tr class="ant-table-row"><td>x</td><td>23.11.2026</td><td>Meeting</td><td>x</td><td><a href="/results/7/1">Men</a></td><td></td></tr></table>'
    fis='<select><option value="1" selected>23.11.2026 - Men\'s 10 km Classic | CIT</option></select><section><div><header class="section__header"><h3>Official Results</h3></header><div class="section__body result-group result-group-single"><div class="table"><div class="table__head">Rank</div>'+''.join(f'<a class="table-row" href="https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=cc&amp;competitorid={n}"><div class="justify-right pr-1 bold">{n}</div><div class="justify-right gray pr-1">{100+n}</div><div class="justify-left bold">Athlete {n}</div><span class="country__name-short">NOR</span></a>' for n in (1,2))
    fis+='</div></div></div></section>'
    flgr='<title>10 км св Мужчины</title><div class="race-info__date">23.11.2026</div><div class="race-info__place">Town</div><table>'+''.join(f'<tr class="ant-table-row"><td>{n}</td><td><a href="/athletes/{n}">Native {n}</a></td><td>2000</td></tr>' for n in (1,2))+'</table>'
    fis=fis.replace('| CIT</option>','| '+category+'</option>')
    pages={fis_catalog_url(2027):catalog.encode(),flgr_index_url(2027):index.encode(),m['races'][0]['source_url']:fis.encode(),m['races'][1]['source_url']:flgr.encode()}
    mf=root/'manifest.json';mh=dump(mf,m)
    report=capture(manifest_path=mf,manifest_sha256=mh,output_dir=source,fetcher=lambda u:(pages[u],{'url':u,'status':200}))
    policy=root/'policy.json';policy.write_bytes(Path(__file__).with_name('cross_country_prediction_elo_policy.json').read_bytes());ph=sha(policy.read_bytes())
    events=[]
    for race in report['races']:
        events.append(dict(provider=race['provider'],source_event_id='fis:cc:1' if race['provider']=='fis' else 'flgr:7:1',date=race['date'],sex='M',category=race['category'],distance='Distance',technique='C' if race['provider']=='fis' else 'F',source_sha256=race['source_sha256'],format='individual_snow_classified',evidence_sha256=H))
    identities=[]
    for provider in ('fis','flgr'):
        identities.extend([dict(identity=ident(provider,1),role='pre_debut',canonical_id=None,first_a_tier_date=None,forecast_identity=ident('fis',1 if provider=='fis' else 3),evidence_sha256=H),dict(identity=ident(provider,2),role='anchor',canonical_id='anchor-'+provider,first_a_tier_date='2025-11-01',forecast_identity=None,evidence_sha256=H)])
    anchors=[dict(canonical_id='anchor-'+provider,sex='M',date='2026-11-01',season=2027,event='A_tier_race',ratings=rates(1500),previous=rates(1400),evidence_sha256=H) for provider in ('fis','flgr')]
    q=dict(schema_version=QUAL_SCHEMA,issuer='root',status='reviewed_prediction_inputs_only',capture_report_sha256=sha((source/'report.json').read_bytes()),policy_sha256=ph,as_of='2026-12-08',events=events,identities=identities,anchors=anchors);qp=root/'qualification.json';qh=dump(qp,q)
    args=dict(capture_report=source/'report.json',capture_sha256=q['capture_report_sha256'],observations=source/'source-observations.csv',qualification=qp,qualification_sha256=qh,policy=policy,policy_sha256=ph,output_dir=root/'ledger')
    return args,q

def run(args):
    report=build_provider_ledger(**args);ledger=json.loads((args['output_dir']/'provider-prediction-ledger.json').read_text());return report,ledger
class ProviderTests(unittest.TestCase):
    def test_actual_capture_to_provider_ledger_namespace_crosswalk_and_immutable_sources(self):
        with tempfile.TemporaryDirectory() as d:
            args,q=setup(Path(d).resolve());before={p:p.read_bytes() for p in (args['qualification'],args['policy'],args['observations'])};r,l=run(args)
            self.assertEqual(r['ledger_rows'],2);self.assertEqual({row['identity']['source_athlete_id'] for row in l['rows']},{'fis:cc:competitor:1','flgr:1'})
            self.assertEqual({row['forecast_identity']['source_athlete_id'] for row in l['rows']},{'fis:cc:competitor:1','fis:cc:competitor:3'})
            self.assertTrue(all(row['ratings']['Elo']>1300 for row in l['rows']));self.assertEqual(r['verified_anchor_updates'],0);self.assertFalse(r['accepted_history_modified'])
            self.assertEqual(before,{p:p.read_bytes() for p in before})
    def test_exact_numerical_parity_with_existing_fis_replay(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d).resolve();args,q=setup(root);_,l=run(args)
            participant=dict(fis_race_id='1',date='2026-11-23',sex='M',distance='Distance',technique='C',place='1',fis_competitor_id='1',fis_code='101',name='Athlete 1',prediction_athlete_id='fis:1',a_tier_verified='false')
            comp=dict(fis_race_id='1',date='2026-11-23',sex='M',distance='Distance',technique='C',target_prediction_athlete_id='fis:1',target_fis_competitor_id='1',target_fis_code='101',target_name='Athlete 1',target_place='1',anchor_canonical_athlete_id='anchor-fis',anchor_name='A',anchor_place='2',score='1',**{'anchor_'+s:'1500' for s in STREAMS})
            (root/'old-evidence').mkdir()
            for name,row in [('participants',participant),('comparisons',comp)]:
                with (root/'old-evidence'/(name+'.csv')).open('w') as f:w=csv.DictWriter(f,fieldnames=row);w.writeheader();w.writerow(row)
            replay_fis_prediction_elo(participants=root/'old-evidence/participants.csv',comparisons=root/'old-evidence/comparisons.csv',output_dir=root/'old',k_factor=4)
            with (root/'old/fis-prediction-ledger.csv').open() as f:old=next(csv.DictReader(f))
            new=next(r for r in l['rows'] if r['identity']['provider']=='fis')
            self.assertEqual(new['ratings'],{s:float(old[s]) for s in STREAMS})
    def test_unknown_flgr_candidate_not_name_admitted_and_anchor_free(self):
        with tempfile.TemporaryDirectory() as d:
            args,q=setup(Path(d).resolve());q['identities']=[i for i in q['identities'] if i['identity']['provider']!='flgr' or i['role']=='pre_debut'];args['qualification_sha256']=dump(args['qualification'],q)
            _,l=run(args);row=next(r for r in l['rows'] if r['identity']['provider']=='flgr');self.assertEqual(row['ratings'],rates(1300));self.assertEqual(row['update_status'],'anchor_free_no_update');self.assertEqual(len(l['omissions']),1)
        with tempfile.TemporaryDirectory() as d:
            args,q=setup(Path(d).resolve());q['identities']=[i for i in q['identities'] if i['identity']['provider']!='flgr'];args['qualification_sha256']=dump(args['qualification'],q);_,l=run(args);self.assertEqual(len(l['rows']),1);self.assertEqual(len(l['omissions']),2)
    def test_strict_prior_and_asof_mutations_reject_without_output(self):
        edits=[lambda q:q['anchors'][0].update(date='2026-11-23'),lambda q:q['identities'][1].update(first_a_tier_date='2026-11-23'),lambda q:q['events'][0].update(date='2026-12-08'),lambda q:q.update(as_of='2026-11-23')]
        for edit in edits:
            with self.subTest(edit=edit),tempfile.TemporaryDirectory() as d:
                args,q=setup(Path(d).resolve());edit(q);args['qualification_sha256']=dump(args['qualification'],q)
                with self.assertRaises(ValueError):run(args)
                self.assertFalse(args['output_dir'].exists())
    def test_category_crosswalk_namespace_and_tamper_guards(self):
        edits=[lambda q:q['events'][0].update(category='WC'),lambda q:q['events'][0].update(category='MISSING'),lambda q:q['events'][0].update(format='roller'),lambda q:q['identities'][2].update(forecast_identity=ident('fis',1)),lambda q:q['identities'][2]['identity'].update(sex='X'),lambda q:q['identities'][2].update(canonical_id='guessed'),lambda q:q['anchors'][0]['ratings'].update(Elo=float('nan')),lambda q:q['identities'].append(copy.deepcopy(q['identities'][0])),lambda q:q.update(capture_report_sha256='0'*64)]
        for edit in edits:
            with self.subTest(edit=edit),tempfile.TemporaryDirectory() as d:
                args,q=setup(Path(d).resolve());edit(q);args['qualification_sha256']=dump(args['qualification'],q)
                with self.assertRaises(ValueError):run(args)
    def test_offseason_anchor_uses_previous_and_existing_rollover(self):
        with tempfile.TemporaryDirectory() as d:
            args,q=setup(Path(d).resolve());q['anchors'][0].update(date='2026-05-01',season=2026,event='Offseason');args['qualification_sha256']=dump(args['qualification'],q);_,l=run(args)
            from cross_country_fis_prediction_replay import _updated_rating
            expected=_updated_rating(1300,[dict(score=1,anchor_Elo=regress_rating(1400,1))],'Elo',4)
            row=next(r for r in l['rows'] if r['identity']['provider']=='fis');self.assertEqual(row['ratings']['Elo'],expected)
    def test_all_non_a_provider_codes_and_raw_source_integrity(self):
        for category in ('CIT','MAS','ML','WLC','NEWCC'):
            with self.subTest(category=category),tempfile.TemporaryDirectory() as d:
                args,q=setup(Path(d).resolve(),category);_,l=run(args);self.assertEqual(l['rows'][0]['category'],category)
        with tempfile.TemporaryDirectory() as d:
            args,q=setup(Path(d).resolve());r=json.loads(args['capture_report'].read_text());raw=args['capture_report'].parent/r['pages'][0]['file'];raw.write_bytes(raw.read_bytes()+b'changed')
            with self.assertRaisesRegex(ProviderPredictionError,'hash'):run(args)
    def test_unknown_vs_unknown_rank_does_not_update_and_sex_key_is_distinct(self):
        from cross_country_provider_prediction import key
        self.assertNotEqual(key(ident('flgr',1,'M')),key(ident('flgr',1,'L')))
        with tempfile.TemporaryDirectory() as d:
            args,q=setup(Path(d).resolve());q['identities'][1].update(role='pre_debut',canonical_id=None,first_a_tier_date=None,forecast_identity=ident('fis',2));args['qualification_sha256']=dump(args['qualification'],q);_,l=run(args)
            rows=[r for r in l['rows'] if r['identity']['provider']=='fis'];self.assertEqual(len(rows),2);self.assertTrue(all(r['ratings']==rates(1300) for r in rows))
    def test_policy_no_default_k_and_no_usable_pool_fail(self):
        for k in (1,True,float('inf')):
            with tempfile.TemporaryDirectory() as d:
                args,q=setup(Path(d).resolve());p=json.loads(args['policy'].read_text());p['prediction_elo']['selected_k_factor']=k;args['policy_sha256']=dump(args['policy'],p);q['policy_sha256']=args['policy_sha256'];args['qualification_sha256']=dump(args['qualification'],q)
                with self.assertRaises(ValueError):run(args)
        with tempfile.TemporaryDirectory() as d:
            args,q=setup(Path(d).resolve());q['identities']=[];args['qualification_sha256']=dump(args['qualification'],q)
            with self.assertRaisesRegex(ProviderPredictionError,'no usable'):run(args)
    def test_debut_target_uses_recorded_path_no_proxy_and_missing_pin_rejects(self):
        with tempfile.TemporaryDirectory() as d:
            args,q=setup(Path(d).resolve());q['identities'][0]['first_a_tier_date']='2026-11-23';args['qualification_sha256']=dump(args['qualification'],q);_,l=run(args);self.assertEqual(len(l['rows']),1);self.assertEqual(l['omissions'][0]['reason'],'recorded_A_tier_path_required')
        with tempfile.TemporaryDirectory() as d:
            args,q=setup(Path(d).resolve());args['qualification_sha256']='0'*64
            with self.assertRaisesRegex(ProviderPredictionError,'hash'):run(args)
class ActiveAnchorStreamTests(unittest.TestCase):
    def partial(self,root):
        args,q=setup(root)
        q['schema_version']='nordicnumbers.xc-provider-prediction-qualification/v2'
        for anchor in q['anchors']:
            anchor.update(date='2026-05-01',season=2026,event='Offseason')
            anchor['ratings']['Sprint_C_Elo']=None
            anchor['previous']['Sprint_C_Elo']=None
        args['qualification_sha256']=dump(args['qualification'],q)
        return args,q
    def test_v2_null_inactive_preserves_target_and_fixed_anchor(self):
        with tempfile.TemporaryDirectory() as d:
            args,q=self.partial(Path(d).resolve());before=args['qualification'].read_bytes();r,l=run(args)
            self.assertTrue(l['schema_version'].endswith('/v2'));self.assertTrue(r['schema_version'].endswith('/v2'))
            self.assertEqual(before,args['qualification'].read_bytes())
            for row in l['rows']:
                self.assertEqual(row['ratings']['Sprint_C_Elo'],row['previous']['Sprint_C_Elo'])
                self.assertEqual(row['ratings']['Sprint_C_Elo'],1300)
                self.assertEqual(row['anchor_comparisons'],1)
    def test_v1_still_rejects_missing_and_v2_needed_stream_rejects(self):
        for edit in [lambda q:q.update(schema_version=QUAL_SCHEMA),
                     lambda q:q['anchors'][1]['previous'].__setitem__('Distance_F_Elo',None),
                     lambda q:q['events'][1].update(distance='Sprint',technique='C'),
                     lambda q:q['anchors'][0]['ratings'].__setitem__('Sprint_C_Elo','NaN'),
                     lambda q:q['anchors'][0]['previous'].__setitem__('Distance_C_Elo',True)]:
            with self.subTest(edit=edit),tempfile.TemporaryDirectory() as d:
                args,q=self.partial(Path(d).resolve());edit(q);args['qualification_sha256']=dump(args['qualification'],q)
                with self.assertRaises(ValueError):run(args)
                self.assertFalse(args['output_dir'].exists())
    def test_v2_unused_current_can_remain_null_no_copy(self):
        with tempfile.TemporaryDirectory() as d:
            args,q=self.partial(Path(d).resolve())
            for a in q['anchors']:a['ratings']={s:None for s in STREAMS}
            args['qualification_sha256']=dump(args['qualification'],q);_,l=run(args)
            self.assertTrue(all(row['ratings']['Elo']>1300 for row in l['rows']))
            self.assertTrue(all(v is None for a in q['anchors'] for v in a['ratings'].values()))
    def test_v2_finite_parity_with_v1(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d).resolve();args,q=setup(root);_,old=run(args)
            args['output_dir']=root/'ledger-v2';q['schema_version']='nordicnumbers.xc-provider-prediction-qualification/v2';args['qualification_sha256']=dump(args['qualification'],q);_,new=run(args)
            self.assertEqual(old['rows'],new['rows']);self.assertEqual(old['comparisons'],new['comparisons'])

if __name__=='__main__':unittest.main()
