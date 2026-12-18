"""Fictional identities/state except frozen already-reviewed native/local key pairs."""
from pathlib import Path
import copy,csv,dataclasses,hashlib,json,os,subprocess,sys,tempfile,unittest
import biathlon_athlete_registry as registry
import cross_country_athlete_registry as core
import athlete_registry_tools as tools
from biathlon_official_adapter import IdentityResolver
from biathlon_registry_identity import RegistryIdentityResolver,load_reviewed_resolver,SOURCE_ROLE
from ibu_source_contract import IBUContractError

# Existing accepted key associations only; no dates/sex are decoded from IBUId.
REVIEWED_KEYS = [{'sex': 'M', 'local_id': '4443', 'native': 'BTKAZ13108200001'}, {'sex': 'L', 'local_id': '3097', 'native': 'BTLTU20904199901'}, {'sex': 'L', 'local_id': '906', 'native': 'BTLTU21704198501'}, {'sex': 'M', 'local_id': '3526', 'native': 'BTSWE10807199901'}, {'sex': 'M', 'local_id': '5061', 'native': 'BTUKR11804200401'}, {'sex': 'L', 'local_id': '3247', 'native': 'BTUSA20312200001'}, {'sex': 'M', 'local_id': '5547', 'native': 'BTGER12611200301'}, {'sex': 'M', 'local_id': '5548', 'native': 'BTSWE11608200101'}, {'sex': 'M', 'local_id': '5549', 'native': 'BTAUT12402200501'}, {'sex': 'M', 'local_id': '5550', 'native': 'BTUSA12102200201'}, {'sex': 'L', 'local_id': '5551', 'native': 'BTNOR22611200301'}, {'sex': 'L', 'local_id': '5552', 'native': 'BTITA22803200401'}, {'sex': 'L', 'local_id': '5553', 'native': 'BTUKR21207200501'}, {'sex': 'L', 'local_id': '5554', 'native': 'BTCZE21205200701'}, {'sex': 'L', 'local_id': '5555', 'native': 'BTSVK20408200701'}, {'sex': 'M', 'local_id': '5556', 'native': 'BTSLO12812200501'}, {'sex': 'M', 'local_id': '5557', 'native': 'BTROU11903200601'}, {'sex': 'M', 'local_id': '5558', 'native': 'BTFRA11305200501'}, {'sex': 'M', 'local_id': '5559', 'native': 'BTSVK10203200701'}, {'sex': 'L', 'local_id': '5560', 'native': 'BTSVK20712200301'}, {'sex': 'L', 'local_id': '5561', 'native': 'BTCAN20706200301'}]

def make_row(sex='M',local='5559',native='BTFIXTURE1',name='Provider fixture'):
 seed=dict.fromkeys(registry.SEED_FIELDS,'');seed.update(Name=name,Country='Fixtureland',Sex=sex,LocalID=local,IBUId=native,Aliases='[]',LocalSourceRole=SOURCE_ROLE if local else '',**{'A-tier':'' if local else '0'})
 return registry.from_seed_row(seed)

def observe(native='BTFIXTURE1',sex='M',provider='IBU',name='Provider fixture',code=''):
 return dict(provider=provider,native_id=native,sex=sex,source_name=name,source_nation='',source_year='',provider_code=code,evidence=dict(source='fictional own record',url='https://example.invalid/record',sha256='a'*64,captured_at=''))

def profile(sex='M',local='5559',name='Historical fixture'):
 return dict(Date='2026-12-01',Sex=sex,ID=local,Skier=name,Nation='Fixtureland',Birthday='2000-01-01',Exp='7',Elo='1444.25',Pelo='1433.125')

class NameAndIntakeTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.b=Path(self.tmp.name);self.rows=[make_row()];self.store={'schema_version':tools.SCHEMA,'overrides':[]};self.args=dict(sector='IBU',sex='M',local_id='5559',source_role=SOURCE_ROLE)
  self.csv=self.b/'registry.csv';self.csv.write_text(registry.render_seed(self.rows));self.overrides=self.b/'athlete_display_names.json'
 def edit(self,name='Preferred Škier',**kw):return tools.edit_name(self.store,self.rows,name=name,reason='fictional display edit only',**self.args,**kw)
 def cli(self,*args,expected=0):
  p=subprocess.run([sys.executable,'-B',tools.__file__,*map(str,args)],capture_output=True,text=True,env={**os.environ,'PYTHONDONTWRITEBYTECODE':'1'},timeout=10);self.assertEqual(p.returncode,expected,p.stdout+p.stderr);return p
 def name_args(self):return ['name','--registry',self.csv,'--sector','IBU','--sex','M','--local-id','5559','--source-role',SOURCE_ROLE,'--overrides',self.overrides,'--reason','fictional display edit only']
 def test_simple_command_preview_roundtrip_and_no_registry_write(self):
  old=self.csv.read_bytes();p=self.cli(*self.name_args(),'--display-name','Preferred Škier','--preview-html',self.b/'preview.html');self.assertTrue(json.loads(p.stdout)['written']);self.assertEqual(self.csv.read_bytes(),old)
  store=tools.load_store(self.overrides);self.assertEqual(store['overrides'][0]['display_name'],'Preferred Škier');self.assertIn('Preferred Škier',(self.b/'preview.html').read_text())
  prior=self.overrides.read_bytes();self.cli(*self.name_args(),'--display-name','Preferred Škier');self.assertEqual(self.overrides.read_bytes(),prior)
 def test_one_override_reaches_all_six_product_records_only_label_changes(self):
  store=self.edit()
  for product in ['picks','fantasy','results','standings','recap','athlete_page']:
   card=dict(local_id='5559',sex='M',label='Provider fixture',source_label='Own source text',url='/biathlon/skier/?id=5559&gender=M',Elo=1444.25,prediction={'mean':12.3},product=product)
   before=copy.deepcopy(card);out=tools.overlay_actor(card,store,name_field='label',id_field='local_id',**self.args)
   self.assertEqual(out['label'],'Preferred Škier');self.assertEqual({k:v for k,v in out.items() if k!='label'},{k:v for k,v in before.items() if k!='label'});self.assertEqual(card,before)
 def test_game_only_no_inference(self):
  card={'game_id':99,'local_id':None,'label':'Game original','source_label':'Game original','FIScode':'not-a-local'}
  out=tools.overlay_actor(card,self.edit(),sector='CC',sex='M',local_id=None,name_field='label',id_field='local_id');self.assertEqual(out,card)
 def test_provider_refresh_cannot_clobber_override(self):
  store=self.edit();bytes_before=tools.render_store(store);later='Provider later spelling'
  view=tools.name_metadata(store,default_name=later,**self.args);self.assertEqual(view['display_name'],'Preferred Škier');self.assertIn('Provider fixture',view['retained_names']);self.assertIn(later,view['retained_names']);self.assertEqual(tools.render_store(store),bytes_before)
 def test_clear_reversible_preserves_names(self):
  self.store=self.edit();cleared=tools.edit_name(self.store,self.rows,clear=True,reason='clear fixture override',**self.args);view=tools.name_metadata(cleared,default_name='Provider fixture',**self.args);self.assertEqual(view['display_name'],'Provider fixture');self.assertFalse(cleared['overrides'][0]['active']);self.assertEqual(cleared['overrides'][0]['display_name'],'Preferred Škier')
 def test_scope_and_source_role_guards(self):
  store=self.edit()
  with self.assertRaises(ValueError):tools.name_metadata(store,sector='IBU',sex='M',local_id='5559',source_role='combined_raw',default_name='Raw peer')
  self.assertEqual(tools.name_metadata(store,sector='CC',sex='M',local_id='5559',default_name='Other sport')['display_name'],'Other sport')
  with self.assertRaises(ValueError):tools.overlay_actor({'id':5559,'sex':'L','skier':'Wrong sex'},store,**self.args)
 def test_provider_only_never_display_actor_or_localID(self):
  with self.assertRaises(ValueError):tools.edit_name(self.store,[make_row(local='',native='unbound-native')],name='Not an actor',reason='fixture',**self.args)
 def test_controls_duplicate_key_and_typed_alias_not_name(self):
  for value in ['', ' leading','bad\nname','bad\u200bname']:
   with self.assertRaises(ValueError):self.edit(value)
  store=self.edit();store['overrides']*=2
  with self.assertRaises(ValueError):tools.validate_store(store)
  self.assertEqual(tools.source_names({'display_name':'Original','other_names':['Old spelling',{'record_link':{'x':'y'}}]}),['Original','Old spelling'])
 def test_preview_escapes_markup(self):
  text=tools.preview_html({'display_name':'<script>alert(1)</script>'});self.assertIn('&lt;script&gt;',text);self.assertNotIn('<script>',text)
 def test_cli_cannot_overwrite_input_with_preview_or_queue(self):
  self.cli(*self.name_args(),'--display-name','Safe','--preview-html',self.csv,expected=1);self.assertFalse(self.overrides.exists())
  obs=self.b/'observations.jsonl';obs.write_text(json.dumps(observe())+'\n');self.cli('intake','--registry',self.csv,'--sector','IBU','--source-role',SOURCE_ROLE,'--observations',obs,'--output',self.csv,expected=1)
 def test_atomic_compare_and_swap(self):
  self.overrides.write_text(tools.render_store(self.store));old=self.overrides.read_bytes();self.overrides.write_text(tools.render_store(self.edit()))
  with self.assertRaises(ValueError):tools.atomic_json(self.overrides,self.store,old)
  self.assertEqual(tools.load_store(self.overrides)['overrides'][0]['display_name'],'Preferred Škier')
 def test_negative_historical_local_and_reviewed_alias_keys(self):
  self.assertEqual(tools.identity_key('CC','M','-9876')[2],'-9876');self.assertEqual(tools.identity_key('CC','M','18928')[2],'12652')
 def test_intake_distinguishes_linked_unlinked_unknown_conflict(self):
  rows=[*self.rows,make_row(local='',native='unbound-native')]
  report=tools.intake_queue(rows,[observe(),observe('unbound-native'),observe('new-opaque'),observe('BTFIXTURE1',sex='L')],sector='IBU',source_role=SOURCE_ROLE)
  self.assertEqual(report['counts'],{'conflict':1,'known_provider_only_unlinked':1,'untracked_provider':1});self.assertFalse(report['automatic_allocation'])
  good=tools.intake_queue(self.rows,[observe()],sector='IBU',source_role=SOURCE_ROLE)['records'][0];self.assertEqual(good['status'],'known_reviewed_local_link');self.assertEqual(good['prerequisites']['state'],'existing_accepted_state_or_explicit_reviewed_initializer_required')
 def test_intake_name_only_never_links_and_missing_sex_preserved(self):
  row=tools.intake_queue(self.rows,[observe('same-name-new',name='Provider fixture',sex='')],sector='IBU',source_role=SOURCE_ROLE)['records'][0];self.assertIsNone(row['local_key']);self.assertEqual(row['observations'][0]['sex'],'');self.assertIn('unknown_identity',row['readiness']['states'])
 def test_source_vintages_preserved_not_all_name_variants_identity_conflicts(self):
  a=observe();b=observe(name='Later source name');b['evidence']=dict(b['evidence'],sha256='b'*64)
  row=tools.intake_queue(self.rows,[a,b],sector='IBU',source_role=SOURCE_ROLE)['records'][0];self.assertEqual(row['status'],'known_reviewed_local_link');self.assertEqual(len(row['observations']),2);self.assertEqual(row['source_metadata_variant_count'],2)
 def test_statuses_separate_history_metadata_eligibility_and_list(self):
  facts=dict(history=False,metadata=False,state=False,eligible=False,startlist='partial',evidence=['fixture producer/report#actor'])
  out=tools.readiness_status('known_reviewed_local_link',facts);self.assertEqual(set(out['states']),{'known_identity_missing_history','known_identity_missing_metadata','known_identity_missing_state','ineligible','partial_startlist'});self.assertIsNone(out['participation_probability'])
  facts['Elo']=1300
  with self.assertRaises(ValueError):tools.readiness_status('known_reviewed_local_link',facts)
 def test_web_index_no_operator_reason_or_state(self):
  index=tools.website_index(self.edit());self.assertEqual(index['schema_version'],tools.SCHEMA);self.assertEqual(set(index['overrides'][0]),{'key','display_name','active','retained_names'})

 def test_canonical_source_name_cannot_be_used_as_display_field(self):
  with self.assertRaises(ValueError):tools.overlay_actor({'id':5559,'canonical_name':'Admission source'},self.edit(),name_field='canonical_name',**self.args)
 def test_readiness_file_is_separate_from_registry_and_overrides(self):
  facts=dict(history=False,metadata=None,eligible=None,state=False,startlist='missing',evidence=['fictional producer#state'])
  path=self.b/'readiness.json';path.write_text(json.dumps({'schema_version':'nordicnumbers.registry-readiness/v1','records':[dict(sector='IBU',sex='M',local_id='5559',source_role=SOURCE_ROLE,facts=facts)]}))
  rows=tools.intake_queue(self.rows,[observe()],sector='IBU',source_role=SOURCE_ROLE,readiness=tools.load_readiness(path,sector='IBU',source_role=SOURCE_ROLE))['records']
  self.assertIn('known_identity_missing_history',rows[0]['readiness']['states']);self.assertIn('missing_startlist',rows[0]['readiness']['states']);self.assertIsNone(rows[0]['readiness']['participation_probability'])
  self.assertNotIn('state',self.rows[0]);self.assertFalse(self.overrides.exists())
 def test_cli_intake_output_no_model_or_new_local_actor(self):
  obs=self.b/'observations.jsonl';obs.write_text(json.dumps(observe('new-native'))+'\n');out=self.b/'queue.json';old=self.csv.read_bytes()
  self.cli('intake','--registry',self.csv,'--sector','IBU','--source-role',SOURCE_ROLE,'--observations',obs,'--output',out)
  row=json.loads(out.read_text())['records'][0];self.assertEqual(row['status'],'untracked_provider');self.assertIsNone(row['local_key']);self.assertFalse(row['allocation_performed']);self.assertEqual(self.csv.read_bytes(),old)

 def test_optional_accepted_display_resource_schema_if_present(self):
  resource=Path(tools.__file__).with_name('athlete_display_names.json')
  if resource.is_file():tools.load_store(resource)

 def test_compiled_shared_lookup_keeps_version_and_does_not_mutate_store(self):
  store=self.edit();before=copy.deepcopy(store);compiled=tools.DisplayNames(store)
  self.assertEqual(tools.name_metadata(compiled,default_name='Provider fixture',**self.args)['display_name'],'Preferred Škier');self.assertEqual(store,before)
  self.assertEqual(tools.website_index(store)['display_resource_sha256'],compiled.version_sha256)
 def test_duplicate_JSON_keys_reject_manual_edit(self):
  self.overrides.write_text('{"schema_version":"nordicnumbers.athlete-display-names/v1","overrides":[],"overrides":[]}')
  with self.assertRaises(ValueError):tools.load_store(self.overrides)

 def test_dirty_provider_name_preserved_as_evidence_can_be_fixed_for_display(self):
  self.rows[0]['display_name']='Provider\u200bName';store=self.edit();self.assertIn('Provider\u200bName',store['overrides'][0]['source_names']);self.assertEqual(tools.name_metadata(store,default_name='Provider\u200bName',**self.args)['display_name'],'Preferred Škier')

class ReviewedRegistryResolverTests(unittest.TestCase):
 def setUp(self):
  self.rows=[make_row(k['sex'],k['local_id'],k['native'],name='Provider fixture '+k['local_id']) for k in REVIEWED_KEYS]
  self.histories=[profile(k['sex'],k['local_id'],name='History fixture '+k['local_id']) for k in REVIEWED_KEYS]
  self.aliases={k['native']:k['local_id'] for k in REVIEWED_KEYS};self.sources={'M':Path('accepted/men_scrape_update.csv'),'L':Path('accepted/ladies_scrape_update.csv')}
 def resolver(self,rows=None,aliases=None,role=SOURCE_ROLE,histories=None):return RegistryIdentityResolver(self.histories if histories is None else histories,registry_rows=self.rows if rows is None else rows,legacy_aliases=self.aliases if aliases is None else aliases,source_role=role,history_sources=self.sources)
 def test_all21_existing_profiles_and_methods_unchanged(self):
  self.assertEqual(len(self.aliases),21);old=IdentityResolver(self.histories,self.aliases);new=self.resolver();before=copy.deepcopy(self.histories)
  for k in REVIEWED_KEYS:
   a,method=old.resolve(ibu_id=k['native'],official_name='Current provider string',sex=k['sex']);b,newmethod=new.resolve(ibu_id=k['native'],official_name='Current provider string',sex=k['sex']);self.assertEqual(dataclasses.asdict(a),dataclasses.asdict(b));self.assertEqual(method,newmethod)
  self.assertEqual(self.histories,before)
 def test_same_raw_numeric_namespace_cannot_substitute(self):
  with self.assertRaises(IBUContractError):self.resolver(role='combined_raw')
  self.sources['M']=Path('raw/all_men_scrape.csv')
  with self.assertRaises(IBUContractError):self.resolver()
 def test_provider_only_and_opaque_never_name_resolve(self):
  rows=[*self.rows,make_row(local='',native='opaque-ñ-id',name=self.histories[0]['Skier'])];r=self.resolver(rows=rows);a,why=r.resolve(ibu_id='opaque-ñ-id',official_name=self.histories[0]['Skier'],sex='M');self.assertIsNone(a);self.assertEqual(why,'provider_only_intake_required')
  a,why=r.resolve(ibu_id='outside-capture',official_name=self.histories[0]['Skier'],sex='M');self.assertIsNone(a);self.assertEqual(why,'untracked_provider_intake_required')
 def test_known_bridge_missing_history_is_not_new_seed(self):
  r=self.resolver(histories=self.histories[1:]);key=REVIEWED_KEYS[0];p,why=r.resolve(ibu_id=key['native'],official_name='source',sex=key['sex']);self.assertIsNone(p);self.assertEqual(why,'known_identity_missing_history')
 def test_legacy_equivalence_missing_extra_changed_reject(self):
  for aliases in [{},dict(self.aliases,EXTRA='123'),{**self.aliases,next(iter(self.aliases)):'wrong'}]:
   with self.assertRaises(IBUContractError):self.resolver(aliases=aliases)
 def test_wrong_sex_never_crosses_local_number(self):
  key=REVIEWED_KEYS[0];p,why=self.resolver().resolve(ibu_id=key['native'],official_name='ignored',sex='L' if key['sex']=='M' else 'M');self.assertIsNone(p);self.assertEqual(why,'registry_source_sex_conflict')
 def test_file_boundary_loader_same_result_no_accepted_file_write(self):
  with tempfile.TemporaryDirectory() as temp:
   p=Path(temp)/'registry.csv';p.write_text(registry.render_seed(self.rows));a=Path(temp)/'aliases.csv'
   with a.open('w',newline='') as f:w=csv.DictWriter(f,fieldnames=['IBUId','ID']);w.writeheader();w.writerows([{'IBUId':k,'ID':v} for k,v in self.aliases.items()])
   before=p.read_bytes(),a.read_bytes();r=load_reviewed_resolver(self.histories,registry_path=p,aliases_path=a,source_role=SOURCE_ROLE,history_sources=self.sources);self.assertEqual(r.aliases,self.aliases);self.assertEqual((p.read_bytes(),a.read_bytes()),before)

class AdapterCallsiteTests(unittest.TestCase):
 def setUp(self):
  import biathlon_additive_result_adapter as adapter
  self.adapter=adapter;self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.b=Path(self.tmp.name);self.ind=self.b/'individual';self.relay=self.b/'relay';self.ind.mkdir();self.relay.mkdir()
  self.key=next(k for k in REVIEWED_KEYS if k['sex']=='L');rows=[make_row(k['sex'],k['local_id'],k['native'],name='Provider fixture '+k['local_id']) for k in REVIEWED_KEYS]
  rows.append(make_row('L','',native='NEWOPAQUE',name='History fixture '+self.key['local_id']))
  self.registry=self.b/'registry.csv';self.registry.write_text(registry.render_seed(rows));self.aliases=self.b/'aliases.csv'
  self.write(self.aliases,[dict(IBUId=k['native'],ID=k['local_id']) for k in REVIEWED_KEYS],['IBUId','ID'])
  for root in [self.ind,self.relay]:
   for sex,label in [('M','men'),('L','ladies')]:
    history=[]
    for k in REVIEWED_KEYS:
     if k['sex']!=sex:continue
     row=dict.fromkeys(adapter.RESULT_FIELDS,'');row.update(Date='2025-11-01',Sex=sex,ID=k['local_id'],Skier='History fixture '+k['local_id'],Nation='Fixtureland',Birthday='2000-01-01',Exp='7',Season='2026',Race='1',RaceType='Individual',Place='1');history.append(row)
    self.write(root/(label+'_scrape_update.csv'),history,adapter.RESULT_FIELDS)
  self.schedule=self.b/'schedule.csv';self.write(self.schedule,[dict(Date='12/05/2025',RaceType='Sprint',Sex='L',City='Fixture',Country='Fixtureland',Distance='7.5')],['Date','RaceType','Sex','City','Country','Distance'])
  self.gap=self.b/'gap';(self.gap/'raw').mkdir(parents=True);self.capture=self.b/'capture';(self.capture/'raw').mkdir(parents=True)
  self.event='BTFIXTUREEVENT';self.race=self.event+'SWSP';events=[dict(EventId=self.event,EventClassificationId='BTSWRLCP',Description='Fictional World Cup')];comp=[dict(RaceId=self.race,DisciplineId='SP',catId='SW',StartTime='2025-12-05T10:00:00Z',ShortDescription='7.5 km Sprint')]
  self.json(self.gap/'raw/events.json',events);self.json(self.gap/'raw'/ (self.event+'-competitions.json'),comp)
  gap=dict(schema_version='nordicnumbers.biathlon-results-gap/v1',status='passed',accepted_data_mutated=False,source=dict(event_payload_sha256=adapter._json_sha256(events),competition_payload_sha256={self.event:adapter._json_sha256(comp)}));self.json(self.gap/'gap_report.json',gap)
  self.payload={'Results':[dict(IBUId=self.key['native'],Name='Provider later source label',Rank='1',IsTeam=False,Leg=0)]}
  self.before=(adapter._accepted_fingerprints(self.ind,self.relay),self.registry.read_bytes(),self.aliases.read_bytes())
  self.seal()
 def write(self,p,rows,fields):
  with p.open('w',newline='') as f:w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
 def json(self,p,value):p.write_text(json.dumps(value))
 def seal(self):
  a=self.adapter;self.json(self.capture/'raw'/(self.race+'-results.json'),self.payload);fingerprints={**a._accepted_fingerprints(self.ind,self.relay),'schedule':{'file':str(self.schedule),'sha256':a._sha256(self.schedule)}}
  self.json(self.capture/'capture_report.json',dict(schema_version=a.CAPTURE_SCHEMA,status='passed',season_id='2526',accepted_data_mutated=False,application={'status':'disabled','performed':False},publication={'status':'disabled'},source={'gap_report':str(self.gap/'gap_report.json'),'gap_report_sha256':a._sha256(self.gap/'gap_report.json')},races=[{'race_id':self.race,'results_sha256':a._json_sha256(self.payload)}],accepted_fingerprints={'before':fingerprints,'after':fingerprints}))
 def adapt(self,folder,strict):
  return self.adapter.adapt_additive_results(capture_dir=self.capture,individual_dir=self.ind,relay_dir=self.relay,schedule_path=self.schedule,output_dir=self.b/folder,aliases_path=self.aliases,**({'athlete_registry_path':self.registry,'identity_source_role':SOURCE_ROLE} if strict else {}))
 def test_normal_adapter_known_link_candidates_byte_equal_to_legacy(self):
  old=self.adapt('legacy',False);new=self.adapt('catalogue',True);self.assertEqual(old['status'],'passed');self.assertEqual(new['status'],'passed')
  for path in old['candidate_files']:self.assertEqual((self.b/'legacy'/path).read_bytes(),(self.b/'catalogue'/path).read_bytes())
  self.assertEqual(new['identity']['new_official_identities'],0);self.assertTrue(new['registry_identity']['legacy_aliases_exact']);self.assertEqual((self.adapter._accepted_fingerprints(self.ind,self.relay),self.registry.read_bytes(),self.aliases.read_bytes()),self.before)
 def test_normal_adapter_provider_only_queue_even_same_name_never_allocate(self):
  from unittest.mock import patch
  self.payload['Results'][0].update(IBUId='NEWOPAQUE',Name='History fixture '+self.key['local_id']);self.seal()
  bio=dict(IBUId='NEWOPAQUE',GenderId='W',GivenName='Fictional',FamilyName='Actor',Birthdate='2000-01-01',NAT='CAN');self.json(self.capture/'raw/NEWOPAQUE-bio.json',bio)
  report=json.loads((self.capture/'capture_report.json').read_text());report['biographies']={'sha256':{'NEWOPAQUE':self.adapter._json_sha256(bio)}};self.json(self.capture/'capture_report.json',report)
  with patch.object(self.adapter,'_new_identity',side_effect=AssertionError('allocation forbidden')):result=self.adapt('held',True)
  self.assertEqual(result['status'],'failed');self.assertEqual(result['identity']['new_official_identities'],0);self.assertEqual(result['registry_identity']['intake_required'][0]['method'],'provider_only_intake_required')
  self.assertEqual((self.adapter._accepted_fingerprints(self.ind,self.relay),self.registry.read_bytes(),self.aliases.read_bytes()),self.before)
 def test_missing_pair_rejected_before_any_capture_or_history_read(self):
  with self.assertRaises(IBUContractError):self.adapter.adapt_additive_results(capture_dir=self.b/'does-not-exist',individual_dir=self.ind,relay_dir=self.relay,schedule_path=self.schedule,output_dir=self.b/'blocked',athlete_registry_path=self.registry)

 def test_normal_adapter_missing_history_keeps_known_identity_in_queue(self):
  for root in [self.ind,self.relay]:
   path=root/'ladies_scrape_update.csv'
   with path.open() as f:reader=csv.DictReader(f);fields=reader.fieldnames;rows=[r for r in reader if r['ID']!=self.key['local_id']]
   self.write(path,rows,fields)
  self.seal();before=self.adapter._accepted_fingerprints(self.ind,self.relay);result=self.adapt('missing-history',True)
  entry=result['registry_identity']['intake_required'][0];self.assertEqual(entry['identity_state'],'known_identity_missing_history');self.assertEqual(entry['known_local_key'],['IBU','L',self.key['local_id'],SOURCE_ROLE]);self.assertEqual(result['identity']['new_official_identities'],0);self.assertEqual(self.adapter._accepted_fingerprints(self.ind,self.relay),before)


class NormalRegistryCallerTests(unittest.TestCase):
 """Actual normal entrypoint with acquisition/math isolated by injected stages."""
 def setUp(self):
  import importlib.util,types
  from unittest.mock import patch,Mock
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
  modules={}
  for module,names in {
   'biathlon_additive_promotion':['apply_promotion','build_promotion'],
   'biathlon_additive_result_adapter':['adapt_additive_results'],
   'biathlon_final_results_capture':['capture_final_results'],
   'biathlon_rating_chrono_candidate':['build_candidates'],
   'biathlon_results_gap':['audit_gaps'],
  }.items():
   stub=types.ModuleType(module)
   for name in names:setattr(stub,name,Mock(name=name))
   modules[module]=stub
  spec=importlib.util.spec_from_file_location('_normal_registry_caller_fixture',Path(__file__).with_name('biathlon_results_update.py'))
  self.caller=importlib.util.module_from_spec(spec)
  with patch.dict(sys.modules,modules):spec.loader.exec_module(self.caller)
  m=self.caller
  m.audit_gaps.return_value={'status':'passed','summary':{'schedule_missing':0,'final_results_missing':1}}
  m.capture_final_results.return_value={'status':'passed'}
  m.adapt_additive_results.return_value={'status':'passed','identity':{'resolved':1,'unresolved':0},'registry_identity':{'intake_required':[]}}
  m.build_candidates.return_value={'status':'passed'}
  m.build_promotion.return_value={'status':'passed','race_ids':['fictional-race'],'target_count':35}
  m.apply_promotion.return_value={'status':'passed','performed':True}
  self.registry=self.root/'registry.csv';self.registry.write_text('fictional authority')
  self.kw=dict(client=object(),season_id='2627',schedule_path=self.root/'schedule.csv',individual_dir=self.root/'individual',relay_dir=self.root/'relay',aliases_path=self.root/'aliases.csv',engine_path=self.root/'elo.py',aggregator_path=self.root/'aggregate.py',output_root=self.root/'output',apply=False)
 def run_registry(self,**kw):
  return self.caller.run_update(**{**self.kw,'athlete_registry_path':self.registry,'identity_source_role':SOURCE_ROLE,**kw})
 def test_normal_caller_forwards_exact_optin_and_retains_evidence(self):
  out=self.run_registry();self.assertEqual(out['status'],'candidate')
  call=self.caller.adapt_additive_results.call_args.kwargs
  self.assertEqual(call['athlete_registry_path'],self.registry);self.assertEqual(call['identity_source_role'],SOURCE_ROLE)
  self.assertEqual(out['registry_identity_authority']['source_sha256'],hashlib.sha256(self.registry.read_bytes()).hexdigest())
  self.assertEqual(out['identity_readiness']['counts'],dict(resolved=1,unknown_identity=0,identity_conflict=0,known_identity_missing_history=0))
  self.caller.apply_promotion.assert_not_called()
 def test_real_shared_registry_resolution_reaches_normal_missing_history_report(self):
  rows=[make_row(local='42',native='BTFIXTURE1'),make_row(local='',native='fixture-provider-only')]
  self.registry.write_text(registry.render_seed(rows))
  aliases=self.root/'aliases.csv';aliases.write_text('IBUId,ID,reason\nBTFIXTURE1,42,fixture reviewed\n')
  def actual_identity_stage(**kw):
   resolver=load_reviewed_resolver([],registry_path=kw['athlete_registry_path'],aliases_path=kw['aliases_path'],source_role=kw['identity_source_role'],history_sources={'M':kw['individual_dir']/'men_scrape_update.csv','L':kw['individual_dir']/'ladies_scrape_update.csv'})
   entries=[]
   for native,sex in [('BTFIXTURE1','M'),('fixture-provider-only','M'),('fixture-unknown','M'),('BTFIXTURE1','L')]:
    actor,why=resolver.resolve(ibu_id=native,official_name='name alone must not admit',sex=sex)
    self.assertIsNone(actor)
    entries.append({'identity_state':why,'known_local_key':['IBU','M','42',SOURCE_ROLE] if why=='known_identity_missing_history' else None})
   self.assertEqual(entries[0]['known_local_key'],['IBU','M','42',SOURCE_ROLE])
   return {'status':'failed','identity':{'resolved':0,'unresolved':4},'registry_identity':{'intake_required':entries}}
  self.caller.adapt_additive_results.side_effect=actual_identity_stage
  with self.assertRaisesRegex(IBUContractError,'adaptation did not pass'):self.run_registry(aliases_path=aliases)
  counts=json.loads((self.root/'output/report.json').read_text())['identity_readiness']['counts']
  self.assertEqual(counts,dict(resolved=0,unknown_identity=2,identity_conflict=1,known_identity_missing_history=1))
  self.caller.build_candidates.assert_not_called();self.caller.apply_promotion.assert_not_called()
 def test_default_route_keeps_adapter_call_and_report_shape(self):
  out=self.caller.run_update(**self.kw);call=self.caller.adapt_additive_results.call_args.kwargs
  self.assertNotIn('athlete_registry_path',call);self.assertNotIn('identity_source_role',call)
  self.assertNotIn('registry_identity_authority',out);self.assertNotIn('identity_readiness',out)
 def test_missing_history_is_known_and_stops_before_math(self):
  entry={'identity_state':'known_identity_missing_history','known_local_key':['IBU','M','42',SOURCE_ROLE]}
  self.caller.adapt_additive_results.return_value={'status':'failed','identity':{'resolved':0,'unresolved':1},'registry_identity':{'intake_required':[entry]}}
  with self.assertRaisesRegex(IBUContractError,'adaptation did not pass'):self.run_registry()
  out=json.loads((self.root/'output/report.json').read_text())
  self.assertEqual(out['identity_readiness']['counts']['known_identity_missing_history'],1)
  self.assertEqual(out['identity_readiness']['counts']['unknown_identity'],0)
  self.caller.build_candidates.assert_not_called();self.caller.apply_promotion.assert_not_called()
 def test_unknown_and_conflict_counts_do_not_seed_or_skip(self):
  entries=[{'identity_state':x} for x in ['provider_only_intake_required','untracked_provider_intake_required','registry_source_sex_conflict']]
  self.caller.adapt_additive_results.return_value={'status':'failed','identity':{'resolved':0,'unresolved':3},'registry_identity':{'intake_required':entries}}
  with self.assertRaises(IBUContractError):self.run_registry()
  counts=json.loads((self.root/'output/report.json').read_text())['identity_readiness']['counts']
  self.assertEqual(counts,dict(resolved=0,unknown_identity=2,identity_conflict=1,known_identity_missing_history=0))
  self.caller.build_candidates.assert_not_called();self.caller.apply_promotion.assert_not_called()
 def test_arg_pairs_and_wrong_role_reject_before_acquisition(self):
  for kw in [dict(identity_source_role=None),dict(athlete_registry_path=None),dict(identity_source_role='raw')]:
   with self.subTest(kw=kw),self.assertRaises(IBUContractError):self.run_registry(**kw)
  self.caller.audit_gaps.assert_not_called();self.assertFalse((self.root/'output').exists())
 def test_noop_checks_authority_without_constructing_resolver_or_state(self):
  self.caller.audit_gaps.return_value={'status':'passed','summary':{'schedule_missing':0,'final_results_missing':0}}
  out=self.run_registry();self.assertEqual(out['status'],'no_op');self.assertNotIn('identity_readiness',out)
  self.caller.adapt_additive_results.assert_not_called();self.caller.build_candidates.assert_not_called()
 def test_authority_drift_before_adapter_or_before_math_holds(self):
  for stage in ['audit_gaps','capture_final_results','adapt_additive_results','build_candidates','build_promotion']:
   with self.subTest(stage=stage),tempfile.TemporaryDirectory() as d:
    self.registry.write_text('original')
    mock=getattr(self.caller,stage);old=mock.return_value
    def drift(*args,**kwargs):self.registry.write_text('changed');return old
    mock.side_effect=drift
    try:
     with self.assertRaisesRegex(IBUContractError,'authority changed'):
      self.run_registry(output_root=Path(d)/'output',apply=True)
     self.caller.apply_promotion.assert_not_called()
    finally:mock.side_effect=None
 def test_unknown_reason_and_count_mismatch_fail_closed(self):
  for method,count in [('unexpected_future_reason',1),('known_identity_missing_history',2)]:
   report={'identity':{'resolved':0,'unresolved':count},'registry_identity':{'intake_required':[{'identity_state':method}]}}
   with self.subTest(method=method),self.assertRaises(IBUContractError):self.caller._identity_readiness(report)
 def test_cli_pair_validation_precedes_key_discovery(self):
  from unittest.mock import patch
  with patch.object(sys,'argv',['biathlon_results_update.py','--allow-network','--output-root',str(self.root/'output'),'--athlete-registry',str(self.registry)]),patch.object(self.caller,'discover_public_api_key') as discover:
   self.assertEqual(self.caller.main(),1);discover.assert_not_called()
 def test_cli_forwards_flags_without_changing_apply_default(self):
  from unittest.mock import patch
  argv=['biathlon_results_update.py','--allow-network','--output-root',str(self.root/'output'),'--athlete-registry',str(self.registry),'--identity-source-role',SOURCE_ROLE,'--as-of','2026-12-17']
  with patch.object(sys,'argv',argv),patch.object(self.caller,'discover_public_api_key',return_value='fictional'),patch.object(self.caller,'IBUClient'),patch.object(self.caller,'run_update',return_value={'status':'candidate'}) as run:
   self.assertEqual(self.caller.main(),0);kw=run.call_args.kwargs
   self.assertEqual(kw['athlete_registry_path'],self.registry);self.assertEqual(kw['identity_source_role'],SOURCE_ROLE);self.assertFalse(kw['apply'])

if __name__=='__main__':unittest.main()
