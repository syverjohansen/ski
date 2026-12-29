"""Guarded normal-updater participation adapter and atomic local staging.

No provider client or independent rating formula. All generated products are
staged together; the normal publisher commits that exact set as one Git change.
Initial use requires a separately pinned bootstrap authority. Later uses require
an intact producer/input/output-bound checkpoint, including no-change builds.
"""
from __future__ import annotations
import argparse,csv,hashlib,io,json,math,os,tempfile,shutil,subprocess
from pathlib import Path
from collections import Counter
from bs4 import BeautifulSoup
from dataclasses import asdict
from datetime import date,timedelta
from alpine_results_elo_replay import STREAMS,PREVIOUS_COLUMNS,BASE_ELO,ROLLOVER_DISCOUNT,_age_on
from alpine_results_gap import MissingRace,load_schedule
from alpine_results_backfill import validate_page_identity,parse_classified_results,validate_results_url,_classified_container
from alpine_two_run_results import parse_two_run_results,scoped_athlete_id
from alpine_two_run_incremental import advance_cohort,append_classified_csv,BOUNDARY,TECHNICAL,IncrementalError
from alpine_results_identity import map_identities,IdentityError
from alpine_reference_metadata import load_reference_bundle,validate_reference_descriptors,reference_starting_state
import alpine_athlete_intake as intake

SCHEMA='nordicnumbers.alpine-participation-state/v1'
PRODUCTS=('men_chrono.csv','ladies_chrono.csv','alpine_participation_observations.jsonl','alpine_participation_transitions.jsonl','alpine_participation_state.json')
STATE=PRODUCTS[-1];OBS=PRODUCTS[2];TRANS=PRODUCTS[3]
SOURCE_FILES=('alpine_result_observations.py','alpine_provider_readiness.py','alpine_results_participation.py','alpine_two_run_incremental.py','alpine_results_update.py','alpine_results_identity.py','alpine_results_elo_replay.py','alpine_two_run_results.py','alpine_results_backfill.py','alpine_results_gap.py','alpine_reference_metadata.py','alpine_athlete_intake.py','alpine_registry_queue.py','../../ski/polars/athlete_identity_queue.py','../../ski/polars/cross_country_athlete_registry.py','../../ski/polars/cross_country_prediction_sources.py')

def require(value,message):
 if not value:raise IncrementalError(message)
def encoded(value):return (json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()
def digest(raw):return hashlib.sha256(raw).hexdigest()
_PRODUCER_CACHE=None
def producer():
 global _PRODUCER_CACHE
 paths={n:Path(__file__).parent/n for n in SOURCE_FILES}
 signatures={n:(p.stat().st_dev,p.stat().st_ino,p.stat().st_size,p.stat().st_mtime_ns) for n,p in paths.items()}
 if _PRODUCER_CACHE is None:
  value=digest(encoded({n:digest(p.read_bytes()) for n,p in paths.items()}))
  require(signatures=={n:(p.stat().st_dev,p.stat().st_ino,p.stat().st_size,p.stat().st_mtime_ns) for n,p in paths.items()},'producer changed during source fingerprint')
  _PRODUCER_CACHE=(signatures,value)
 require(signatures==_PRODUCER_CACHE[0],'producer source changed after import; restart with reviewed source')
 return _PRODUCER_CACHE[1]
def read_json(raw):return json.loads(raw,parse_constant=lambda value:(_ for _ in ()).throw(IncrementalError('nonfinite JSON')))
def sha(value):return isinstance(value,str) and len(value)==64 and all(c in '0123456789abcdef' for c in value)
def snapshot(path):return digest(path.read_bytes()) if path.exists() else None

# Exact predecessor only: new intake retains the original rating/K/parser laws.
# Accepted Git provenance and all checkpoint hashes remain mandatory.
LEGACY_INTAKE_PREDECESSOR='3af06e4acffe7e4dcd93dfbe7b945f8b066c476767363afe1dcd9c7244a2c310'
LEGACY_MATH_PINS={
 'alpine_results_elo_replay.py':'51655f393eb6c522c452a2cfb2be33bfa32a8f9d792e35103bde3f7ce4856b70',
 'alpine_two_run_incremental.py':'ccf256d8c4f6bf6a8666c3154a911d00e943ff7952e9de12f8b39b3c21a20d9c',
 'alpine_two_run_results.py':'330ed749eb31ccacddf4d3eca029358e4d96988ebfbd0841de5c01c5c8bf7e94',
 'alpine_results_gap.py':'399559a36dd376d1b3e9153a95d6b1c4fd804a81088cd26681ce0b7e10fb5f0f'}
REGISTRY_INTAKE_PREDECESSOR='2630a05ca8fca849a36b907e31cc75dca27e8bd7a15460629f54de41672c3eda'
# Exact accepted Dec23 producer; provider readiness changes admission only, not laws.
PROVIDER_READINESS_PREDECESSOR='ad3d279fa332cc92c17252b3e6efcdc9adf2b6bacad8412d64701d22bfeb37e3'
# Exact accepted provider/readiness producer; causal failure reporting changes no law.
CAUSAL_FAILURE_PREDECESSOR='affc52401404b3618664f7b2aaa638ac3dd1b7c357f5d9503eee7650976471f3'
NORMAL_RESULT_PREDECESSOR='d614ffe32839efaa33254a505cb44c4dc5d88c536595a0baeb779922461bf12f'
BACKFILL_UNCHANGED_SOURCE_AST='10a609922ed1007080977d712955ab2cd218ab1e70bf6b0cf1cd5b96061021a1'
def _unchanged_backfill_source():
 import ast
 tree=ast.parse(Path(__file__).with_name('alpine_results_backfill.py').read_bytes())
 tree.body=[n for n in tree.body if not isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)) or n.name!='acquire_backfill']
 return digest(ast.dump(tree,include_attributes=False).encode())==BACKFILL_UNCHANGED_SOURCE_AST
def compatible_checkpoint_producer(value):
 if value==producer():return True
 return value in {LEGACY_INTAKE_PREDECESSOR,REGISTRY_INTAKE_PREDECESSOR,PROVIDER_READINESS_PREDECESSOR,CAUSAL_FAILURE_PREDECESSOR,NORMAL_RESULT_PREDECESSOR} and _unchanged_backfill_source() and all(snapshot(Path(__file__).with_name(n))==pin for n,pin in LEGACY_MATH_PINS.items())

def normal_paths(men,ladies):
 require(men.parent.resolve()==ladies.parent.resolve() and men.name==PRODUCTS[0] and ladies.name==PRODUCTS[1],'participation requires ordinary accepted chronology paths')
 return men.parent

def _history(raw,sex,cutoff):
 text=io.StringIO(raw.decode('utf-8-sig'));reader=csv.DictReader(text);fields=reader.fieldnames;require(fields and len(set(fields))==len(fields),'history header')
 require({'Date','Event','ID','Skier','Nation','Sex','Season','Race','Distance','Birthday','Exp',*STREAMS,*PREVIOUS_COLUMNS.values()}<=set(fields),'history schema')
 latest={};catalogue={};counts=Counter();metadata=[]
 for ordinal,row in enumerate(reader,2):
  require(None not in row and row['ID'] and row['Sex']==sex,'invalid history row')
  day=date.fromisoformat(row['Date'][:10]);require(str(day)==row['Date'][:10],'history date')
  season=int(row['Season']);race=int(row['Race']);key=(sex,season,row['Date'][:10],race)
  if row['Event']!='Offseason':
   require(day<cutoff,'accepted event is not strict prior to new cohort')
   e=catalogue.setdefault(key,dict(sex=sex,season=season,date=row['Date'][:10],race=race,shapes=[],members=[]))
   shape=[row['Distance'],row.get('City',''),row.get('Country','')]
   if shape not in e['shapes']:e['shapes'].append(shape)
   if row['ID'] not in e['members']:e['members'].append(row['ID'])
   counts[(season,row['Distance'],row['Event'])]+=1
  if day<cutoff:metadata.append({k:row[k] for k in ['Date','ID','Skier','Nation']})
  if day<cutoff:
   order=(row['Date'],season,race,ordinal)
   if row['ID'] not in latest or order>latest[row['ID']][0]:latest[row['ID']]=(order,row,ordinal)
 return fields,latest,list(catalogue.values()),[dict(Season=s,Distance=d,Event=e,count=n) for (s,d,e),n in counts.items()],metadata

def _state_check(states):
 require(isinstance(states,list),'checkpoint state collection')
 out={}
 for item in states:
  key=(item['sex'],item['canonical_athlete_id']);s=item['state'];require(key not in out and key[0] in {'M','L'} and isinstance(key[1],str) and key[1],'duplicate/invalid checkpoint actor')
  require(set(s['ratings'])==set(STREAMS) and all(type(v) in (int,float) and math.isfinite(v) for v in s['ratings'].values()),'invalid checkpoint ratings')
  require(type(s['experience']) is int and s['experience']>=0 and isinstance(s['last_event'],dict),'invalid checkpoint provenance/types')
  require(type(s['last_event'].get('season')) is int and type(s['last_event'].get('race')) is int and isinstance(s['last_event'].get('date'),str),'malformed prior event provenance')
  date.fromisoformat(s['last_event']['date'])
  provenance=s.get('prior_provenance');require(isinstance(provenance,dict) and type(provenance.get('source_record_ordinal')) is int and provenance['source_record_ordinal']>=2 and sha(provenance.get('source_row_sha256')),'missing prior source provenance')
  if provenance.get('source_kind') in {'original_historical_reference_initializer',intake.KIND}:
   require(all(sha(provenance.get(k)) for k in ['reference_source_sha256','reference_manifest_sha256','reference_metadata_sha256']) and provenance.get('initializer_policy')=='original_replay_sex_known_historical_reference/v1' and provenance.get('canonical_athlete_id')==key[1] and provenance.get('sex')==key[0],'reference prior provenance differs')
  else:require(sha(provenance.get('source_history_sha256')),'missing primary prior provenance')
  out[key]=s
 return out

def accepted_git_inputs(root,raw_histories):
 env=dict(os.environ,GIT_NO_LAZY_FETCH='1',GIT_NO_REPLACE_OBJECTS='1',GIT_ALLOW_PROTOCOL='',GIT_TERMINAL_PROMPT='0')
 try:
  repository=Path(subprocess.check_output(['git','-C',str(root),'rev-parse','--show-toplevel'],env=env,stderr=subprocess.PIPE).decode().strip())
  revision=subprocess.check_output(['git','-C',str(root),'rev-parse','HEAD'],env=env,stderr=subprocess.PIPE).decode().strip()
  for name,raw in raw_histories.items():
   relative=(root/name).resolve().relative_to(repository.resolve()).as_posix();blob=subprocess.check_output(['git','-C',str(repository),'rev-parse','HEAD:'+relative],env=env,stderr=subprocess.PIPE).decode().strip()
   require(hashlib.sha1(b'blob '+str(len(raw)).encode()+b'\0'+raw).hexdigest()==blob,'initial history differs from accepted Git bytes')
  return revision
 except (subprocess.CalledProcessError,ValueError) as error:raise IncrementalError('accepted history Git provenance unavailable') from error

def validate_checkpoint(root,raw_histories):
 """Always called before normal gap/no-change exit when a checkpoint exists."""
 path=root/STATE
 if not path.exists():
  require(not (root/OBS).exists() and not (root/TRANS).exists(),'missing checkpoint after incremental adoption')
  return None
 raw=path.read_bytes()
 # Accepted Git object is the independent checkpoint authority. Rehashing a
 # modified checkpoint's internal declarations cannot make it accepted.
 env=dict(os.environ,GIT_NO_LAZY_FETCH='1',GIT_NO_REPLACE_OBJECTS='1',GIT_ALLOW_PROTOCOL='',GIT_TERMINAL_PROMPT='0')
 try:
  repository=Path(subprocess.check_output(['git','-C',str(root),'rev-parse','--show-toplevel'],env=env,stderr=subprocess.PIPE).decode().strip())
  relative=path.resolve().relative_to(repository.resolve()).as_posix()
  accepted_blob=subprocess.check_output(['git','-C',str(repository),'rev-parse','HEAD:'+relative],env=env,stderr=subprocess.PIPE).decode().strip()
 except (subprocess.CalledProcessError,ValueError):raise IncrementalError('checkpoint lacks accepted Git provenance')
 require(hashlib.sha1(b'blob '+str(len(raw)).encode()+b'\0'+raw).hexdigest()==accepted_blob,'checkpoint accepted Git bytes mismatch')
 cp=read_json(raw)
 require(cp.get('schema')==SCHEMA and cp.get('boundary')==BOUNDARY and compatible_checkpoint_producer(cp.get('producer_sha256')),'checkpoint schema/producer mismatch')
 require(set(cp.get('accepted_outputs',{}))==set(PRODUCTS[:-1]),'incomplete checkpoint product inventory')
 for name in PRODUCTS[:-1]:
  data=raw_histories[name] if name in raw_histories else (root/name).read_bytes()
  require(digest(data)==cp['accepted_outputs'][name],'checkpoint accepted output hash mismatch: '+name)
 require(cp.get('generation')==0 and cp.get('parent_checkpoint_sha256') is None or type(cp.get('generation')) is int and cp['generation']>0 and sha(cp.get('parent_checkpoint_sha256')),'invalid checkpoint transition parent')
 require(all(sha(v) for v in cp.get('consumed_inputs',{}).values()),'invalid checkpoint input hashes')
 require(isinstance(cp.get('events'),list) and isinstance(cp.get('count_history'),dict),'missing checkpoint event/count membership')
 require(sha(cp.get('bootstrap_sha256')),'missing checkpoint bootstrap provenance')
 require(cp.get('state_sha256')==digest(encoded(cp.get('states'))),'checkpoint state hash mismatch')
 require(cp.get('count_sha256')==digest(encoded(cp.get('count_history'))),'checkpoint count hash mismatch')
 require(cp.get('events_sha256')==digest(encoded(cp.get('events'))),'checkpoint event membership hash mismatch')
 keys=[]
 for e in cp['events']:
  require(e.get('sex') in {'M','L'} and type(e.get('season')) is int and type(e.get('race')) is int and e['race']>0,'invalid accepted event catalogue types')
  date.fromisoformat(e['date']);keys.append((e['sex'],e['season'],e['date'],e['race']))
  require(isinstance(e.get('members'),list) and len(e['members'])==len(set(e['members'])),'accepted event membership differs')
 require(len(keys)==len(set(keys)),'duplicate accepted event catalogue key')
 for name in PRODUCTS[:2]:
  size=cp['consumed_history_bytes'][name]
  require(type(size) is int and size>0 and digest(raw_histories[name][:size])==cp['consumed_inputs'][name],'checkpoint prior input prefix differs')
 for sex,rows in cp['count_history'].items():
  require(sex in {'M','L'} and isinstance(rows,list),'invalid count namespace')
  for r in rows:require(type(r.get('Season')) is int and type(r.get('count')) is int and r['count']>0 and isinstance(r.get('Distance'),str) and isinstance(r.get('Event'),str) and r['Event']!='Offseason','invalid accepted count types')
 accepted_states=_state_check(cp.get('states'))
 for event in cp['events']:
  if event.get('event_id'):require(all((event['sex'],cid) in accepted_states for cid in event['members']),'accepted event member lacks persistent state')
 reference_actors={(r['sex'],r['canonical_athlete_id']):r for r in cp.get('reference_initializers',[])}
 for key,state in accepted_states.items():
  provenance=state['prior_provenance']
  if provenance.get('source_kind')=='original_historical_reference_initializer':
   descriptor=reference_actors.get(key);require(descriptor and provenance['reference_manifest_sha256']==cp.get('reference_manifest_sha256') and provenance['reference_metadata_sha256']==cp['consumed_inputs'].get('reference_metadata') and provenance['fis_competitor_id']==descriptor['fis_competitor_id'] and provenance['fis_code']==descriptor['fis_code'],'accepted reference state scope/binding differs')
 intake.validate_checkpoint_receipts(cp)
 cp['_consumed_checkpoint_sha256']=digest(raw)
 return cp

def check_normal_checkpoint(men,ladies):
 root=men.parent
 if not (root/STATE).exists():
  env=dict(os.environ,GIT_NO_LAZY_FETCH='1',GIT_NO_REPLACE_OBJECTS='1',GIT_ALLOW_PROTOCOL='',GIT_TERMINAL_PROMPT='0')
  tracked=subprocess.run(['git','-C',str(root),'ls-files','--error-unmatch','--',STATE],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
  require(tracked.returncode!=0,'tracked participation checkpoint is missing')
 if (root/STATE).exists() or (root/OBS).exists() or (root/TRANS).exists():
  return validate_checkpoint(root,{PRODUCTS[0]:men.read_bytes(),PRODUCTS[1]:ladies.read_bytes()})
 return None

def prior_season_provenance(row,target_season):
 # This records the ORIGINAL load_starting_states condition, not an inferred
 # claim that prepared_for_season itself proves initialization.
 source_season=int(row['Season']);decay=row['Event']=='Offseason' and source_season==target_season-1
 return dict(source_event=row['Event'],source_season=source_season,source_date=row['Date'],source_race=int(row['Race']),target_season=target_season,source_function='alpine_results_elo_replay.load_starting_states',condition='Offseason AND source_season == target_season - 1',condition_satisfied=decay,operation='once_legacy_prior_season_Pelo_0.85_plus1300_0.15' if decay else 'direct_accepted_Elo_no_added_decay',source_columns=dict(PREVIOUS_COLUMNS) if decay else {k:k for k in STREAMS})

def _initial_state(*,sex,cid,row,ordinal,history_sha,season,blank_rules):
 ratings={};used=[]
 prior=dict(date=row['Date'][:10],season=int(row['Season']),race=int(row['Race']))
 for stream,prev in PREVIOUS_COLUMNS.items():
  decay=row['Event']=='Offseason' and int(row['Season'])==season-1;column=prev if decay else stream;text=row[column].strip()
  if not text:
   key=(sex,cid,stream);rule=blank_rules.get(key)
   require(rule and rule==dict(sex=sex,canonical_athlete_id=cid,stream=stream,source_row_sha256=digest(encoded(row)),source_column=column,source_raw='',operation='legacy_blank_BASE1300'),'unapproved blank prior: '+str(key));v=BASE_ELO;used.append(key)
  else:
   try:v=float(text)
   except (ValueError,TypeError):raise IncrementalError('malformed prior scalar')
   require(math.isfinite(v),'nonfinite prior scalar')
  ratings[stream]=v*ROLLOVER_DISCOUNT+BASE_ELO*(1-ROLLOVER_DISCOUNT) if decay else v
 try:exp=float(row['Exp'])
 except (ValueError,TypeError):raise IncrementalError('malformed source experience literal')
 require(math.isfinite(exp) and exp>=0 and exp.is_integer(),'invalid source experience')
 return dict(ratings=ratings,experience=int(exp),last_event=prior,prepared_for_season=season,prior_provenance=dict(source_history_sha256=history_sha,source_row_sha256=digest(encoded(row)),source_record_ordinal=ordinal,rollover='once_legacy_prior_season_Pelo' if row['Event']=='Offseason' and int(row['Season'])==season-1 else 'existing_current_Elo',season_initialization=prior_season_provenance(row,season))),used

def cached_acquisition_fetcher(root,expected_report_sha256):
 """Exact retained result-source cache; unknown URL NEVER falls back to HTTP."""
 report_raw=(root/'report.json').read_bytes();require(digest(report_raw)==expected_report_sha256,'cached acquisition report hash mismatch');report=read_json(report_raw);sources={}
 for r in report['races']:
  native=validate_results_url(r['source_url']);require(r['source_file']==f'raw/{native}-final.html','nonclosed cached raw path')
  require(r['source_url'] not in sources,'duplicate cached source URL');sources[r['source_url']]=r
 def fetch(url):
  require(url in sources,'source missing from exact cache; no HTTP fallback');r=sources[url];path=root/r['source_file'];require(root.resolve() in path.resolve().parents and not path.is_symlink(),'cached source path escapes')
  raw=path.read_bytes();require(len(raw)<=2*1024*1024 and digest(raw)==r['source_sha256'],'cached raw source hash/cap differs');return raw
 return fetch

def build_participation_candidate(*,acquisition_root,expected_missing,men_chrono,ladies_chrono,aliases,as_of,output_root,bootstrap=None,bootstrap_sha256=None,registry=None,schedule=None,preflight_only=False,reference_manifest=None,reference_manifest_sha256=None,men_reference=None,ladies_reference=None,registry_queue=None,normalize_source_observations=False,source_result_resolutions=None):
 root=normal_paths(men_chrono,ladies_chrono);build_producer=producer();out=output_root.resolve();require(root.resolve()!=out and root.resolve() not in out.parents,'candidate inside accepted source');out.mkdir(parents=True,exist_ok=True)
 require(not (out/'promotion/report.json').exists(),'candidate already exists')
 require(schedule is not None,'source schedule authority missing')
 identity_inputs_before={'aliases':snapshot(aliases),'schedule':snapshot(schedule)}
 if registry:identity_inputs_before['athlete_registry']=snapshot(registry)
 raw_histories={PRODUCTS[0]:men_chrono.read_bytes(),PRODUCTS[1]:ladies_chrono.read_bytes()};input_revision=accepted_git_inputs(root,raw_histories);cp=validate_checkpoint(root,raw_histories)
 report_raw=(acquisition_root/'report.json').read_bytes();report=read_json(report_raw);require(report.get('schema_version')=='nordicnumbers.alpine-results-backfill/v1' and report.get('as_of')==as_of.isoformat(),'acquisition schema/cutoff differs');races=report['races'];require(type(report.get('acquired_result_rows')) is int and report['acquired_result_rows']==sum(r['result_rows'] for r in races),'acquisition row accounting differs');wanted={tuple(asdict(g)[k] for k in ['sex','season','date','race']):g for g in expected_missing};require(len(wanted)==len(expected_missing) and wanted,'empty/duplicate expected cohort')
 require(report['acquired_race_count']==len(wanted) and len(races)==len(wanted),'acquisition incomplete event membership')
 first=min(date.fromisoformat(g.date) for g in expected_missing);require(all(first<=date.fromisoformat(g.date)<=as_of for g in expected_missing),'cohort cutoff')
 contexts={};catalogue=[];counts={};metadata={}
 for sex,name in [('M',PRODUCTS[0]),('L',PRODUCTS[1])]:
  fields,latest,events,count_rows,meta=_history(raw_histories[name],sex,min((date.fromisoformat(g.date) for g in expected_missing if g.sex==sex),default=as_of+timedelta(days=1)));contexts[sex]=(fields,latest);catalogue.extend(events);counts[sex]=count_rows;metadata[sex]=meta
 if cp:
  # The checkpoint includes no-finisher events absent from the performance CSV.
  catalogue=cp['events'];counts=cp['count_history']
 known={(e['sex'],e['season'],e['date'],e['race']) for e in catalogue}
 require(not known&set(wanted),'already accepted event cannot be partially appended')
 require(not {(e['sex'],e['season'],e['race']) for e in catalogue}&{(k[0],k[1],k[3]) for k in wanted},'accepted local event key reused')
 scheduled={tuple(asdict(g)[k] for k in ['sex','season','date','race']):g for _,g in load_schedule(schedule,as_of)}
 expected_pending={k:asdict(g) for k,g in scheduled.items() if k not in known}
 require(expected_pending=={k:asdict(g) for k,g in wanted.items()},'whole scheduled event cohort membership differs')
 boot=None;blank_rules={}
 if cp is None:
  require(bootstrap is not None and sha(bootstrap_sha256),'initial participation bootstrap authority missing')
  boot_raw=bootstrap.read_bytes();require(digest(boot_raw)==bootstrap_sha256,'bootstrap input hash mismatch');boot=read_json(boot_raw)
  require(boot.get('schema')=='nordicnumbers.alpine-incremental-bootstrap/v1' and boot.get('boundary')==BOUNDARY and boot.get('producer_sha256')==producer(),'bootstrap producer/policy differs')
  require(preflight_only or (boot.get('purpose')=='numerical_candidate' and boot.get('execution_authorized') is True),'PREFLIGHT-ONLY/unreleased bootstrap cannot initialize ratings')
  require(boot.get('accepted_histories')=={k:digest(v) for k,v in raw_histories.items()},'bootstrap accepted preimage differs')
  require(boot.get('identity_inputs')==identity_inputs_before,'bootstrap identity/schedule source preimage differs')
  require(boot.get('source_pages')=={r['source_url']:r['source_sha256'] for r in races},'bootstrap exact source page membership differs')
  require(boot.get('cohort_keys')==[list(k) for k in sorted(wanted)],'bootstrap exact cohort differs')
  for r in boot.get('blank_prior_rules',[]):
   k=(r['sex'],r['canonical_athlete_id'],r['stream']);require(k not in blank_rules,'duplicate bootstrap prior rule');blank_rules[k]=r
 reference_bundle=None;reference_seeds={};authority=cp if cp else boot
 reference_descriptors=authority.get('reference_initializers',[])
 expected_reference=authority.get('reference_manifest_sha256')
 if expected_reference or reference_manifest is not None or reference_descriptors:
  require(reference_manifest is not None and reference_manifest_sha256==expected_reference and sha(expected_reference),'exact reference manifest authority missing')
  reference_bundle=load_reference_bundle(reference_manifest,expected_reference)
  reference_seeds=validate_reference_descriptors(reference_bundle,reference_descriptors)
  accepted_state_keys={(r['sex'],r['canonical_athlete_id']) for r in cp['states']} if cp else set()
  for key in reference_seeds:require(key[1] not in contexts[key[0]][1] or key in accepted_state_keys,'initializer descriptor attempts to reset accepted primary actor')
 events=[];observations=[];source_inputs={};seen=set();known_natives={e['event_id'] for e in catalogue if 'event_id' in e}
 for race in races:
  key=tuple(race[k] for k in ['sex','season','date','race']);require(key in wanted and key not in seen,'acquisition wrong/repeated event');seen.add(key);g=wanted[key]
  require(race['source_url']==g.results_url,'acquisition own URL differs');native=validate_results_url(g.results_url);require(race['source_file']==f'raw/{native}-final.html','nonclosed acquisition raw member');body_path=acquisition_root/race['source_file'];require(acquisition_root.resolve() in body_path.resolve().parents,'raw source escapes acquisition');require(not body_path.is_symlink() and body_path.stat().st_size<=2*1024*1024,'raw source cap/symlink');body=body_path.read_bytes();require(digest(body)==race['source_sha256'],'raw source hash differs');validate_page_identity(body,g)
  require(f'FIS:AL:{native}' not in known_natives,'already accepted native event cannot be renumbered')
  e=dict(event_id=f'FIS:AL:{native}',source_namespace='FIS:AL',source_event_id=native,stage='final',category='WC',sex=g.sex,season=g.season,date=g.date,race=g.race,discipline=g.distance,city=g.city,country=g.country,source_url=g.results_url,source_sha256=digest(body),observation_policy='two_run_full_selected_final' if g.distance in TECHNICAL else 'legacy_single_run_classified_only');events.append(e);source_inputs[race['source_file']]=digest(body)
  normalization=None
  if normalize_source_observations:
   require(cp is not None and registry_queue is not None,'normalization needs adopted checkpoint/shared queue')
   from alpine_result_observations import normalize_final_source,held_observations,attach_occurrences
   parser_body,normalization=normalize_final_source(body,g)
   e['source_normalization']={k:normalization[k] for k in ('schema','profile','status','source_sha256','reason_codes','source_occurrence_count','selected_final_logical_observation_count','selected_final_occurrence_count','other_phase_occurrence_count','logical_observation_count','exact_duplicate_occurrences','no_numeric_projection')}
   e['source_normalization']['report_sha256']=digest(encoded(normalization))
   e['source_result_hold']=normalization['status']=='held'
  else:parser_body=body
  if parser_body is None:
   rows=held_observations(normalization)
  elif g.distance in TECHNICAL:
   view=parse_two_run_results(parser_body,g);rows=[{**r,'source_official_place':r['official_place'],'official_place':r['official_place'] if r['result_status']=='FINISHED' else None} for r in view['observations']];require(view['classified_performance']==parse_classified_results(parser_body),'source classified projection differs')
  else:
   rows=[];previous=None;order=0
   classified=parse_classified_results(parser_body);container,_=_classified_container(BeautifulSoup(parser_body,'html.parser'));native_rows=[scoped_athlete_id(node) for node in container.select('.table-row')]
   require(len(native_rows)==len(classified) and set(native_rows)=={r['fis_competitor_id'] for r in classified},'classified speed native field differs')
   for i,r in enumerate(sorted(classified,key=lambda r:r['place']),1):
    if previous!=r['place']:order=i
    previous=r['place'];rows.append(dict(fis_competitor_id=r['fis_competitor_id'],fis_code=r['fis_code'],name=r['name'],nation=r['nation'],official_place=r['place'],elo_order=order,elo_group=1,result_status='FINISHED',elo_eligible=True,placing_points_eligible=True))
  if parser_body is not None:
   require(sum(r['result_status']=='FINISHED' for r in rows)==race['result_rows'],'classified source row membership differs')
   if normalization is not None:rows=attach_occurrences(rows,normalization)
  else:require(race['result_rows']==0,'held event cannot have numeric acquisition rows')
  observations.extend({**r,**e} for r in rows)
 events.sort(key=lambda e:(e['date'],e['sex'],e['race']))
 # Reuse the existing identity adapter on a metadata-only history projection.
 context_dir=out/'identity-history';context_dir.mkdir(exist_ok=True)
 for sex,name in [('M','men'),('L','ladies')]:
  with (context_dir/(name+'.csv')).open('w',newline='') as f:
   w=csv.DictWriter(f,fieldnames=['Date','ID','Skier','Nation']);w.writeheader();w.writerows(metadata[sex])
 intake_plan=dict(requests=[],new_entries={},all_entries={},source_inputs={})
 if cp is not None:
  intake_plan=intake.prepare_intake(observations=[r for r in observations if r['elo_eligible']],aliases_path=aliases,registry=registry,references={'M':men_reference,'L':ladies_reference},root=root,revision=input_revision,primary_keys={(sex,cid) for sex in ['M','L'] for cid in contexts[sex][1]},persisted_keys={(r['sex'],r['canonical_athlete_id']) for r in cp['states']},reviewed_reference_keys=set(reference_seeds),previous_receipts=cp.get('intake_receipts',[]))
 intake.write_report(out,intake_plan)
 queue_bindings=None;queue_report=None
 if registry_queue is not None:
  import alpine_registry_queue as shared_intake
  checkpoint_states={(r['sex'],r['canonical_athlete_id']):r['state'] for r in cp['states']}
  ready=set()
  candidates={(sex,cid) for sex in ['M','L'] for cid in contexts[sex][1]}|set(checkpoint_states)|set(reference_seeds)|set(intake_plan['all_entries'])
  for sex,cid in candidates:
   for target_season in {e['season'] for e in events if e['sex']==sex}:
    state=checkpoint_states.get((sex,cid))
    if state is not None:
     prior=state['last_event'];first_event=min((e for e in events if e['sex']==sex and e['season']==target_season),key=lambda e:(e['date'],e['race']))
     if not ((prior['date'],prior['race'])<(first_event['date'],first_event['race']) and (prior['season']==target_season or prior['season']<target_season and state.get('prepared_for_season')==target_season)):continue
    ready.add((sex,cid,target_season))
  name_index={sex:{} for sex in ['M','L']}
  from alpine_results_identity import normalized_name
  for sex in ['M','L']:
   for row in metadata[sex]:name_index[sex].setdefault(normalized_name(row['Skier']),set()).add(row['ID'])
  suggestions={(r['sex'],r['fis_competitor_id']):sorted(name_index[r['sex']].get(normalized_name(r['name']),set())) for r in observations}
  names={key:value[1] for key,value in reference_seeds.items()}
  names.update({key:intake.receipt_seed(value) for key,value in intake_plan['all_entries'].items()})
  names.update({(sex,cid):data[1] for sex in ['M','L'] for cid,data in contexts[sex][1].items()})
  canonical_names={}
  for sex in ['M','L']:
   for row in metadata[sex]:canonical_names.setdefault((sex,row['ID']),set()).add(row['Skier'])
  if reference_bundle:
   for key,rows in reference_bundle['rows'].items():canonical_names.setdefault(key,set()).update(row['Skier'] for row in rows)
  for key,value in names.items():canonical_names.setdefault(key,set()).add(value['Skier'])
  queue_report,queue_bindings,allowed=shared_intake.stage(source_result_resolutions=source_result_resolutions,expected_revision=input_revision,out=out/'registry-intake',events=events,observations=observations,queue_path=registry_queue,ledger_path=root/'raw_result_contexts.json',aliases=aliases,registry=registry,ready_actors=ready,cutoff=as_of.isoformat(),accepted_root=root,canonical_metadata=names,review_candidates=suggestions,canonical_names=canonical_names,history_membership={(sex,cid) for sex in ['M','L'] for cid in contexts[sex][1]},source_pins=[{'path':str(acquisition_root/'report.json'),'sha256':digest(report_raw)},{'path':str(schedule),'sha256':identity_inputs_before['schedule']},*({'path':str(acquisition_root/name),'sha256':value} for name,value in source_inputs.items())])
  if not allowed:
   return dict(schema='nordicnumbers.alpine-participation-promotion/v1',status='source_result_pending' if any(e.get('source_result_hold') for e in events) or (normalize_source_observations and any(e.get('withheld_reason')=='source_context_conflict' for e in queue_report['events'])) else 'identity_pending',event_count=0,transitions=0,observations=0,registry_intake='registry-intake/report.json',registry_intake_sha256=shared_intake.snapshot_report(out/'registry-intake/report.json'))
  events=[e for e in events if e['event_id'] in allowed]
  observations=[r for r in observations if r['event_id'] in allowed]
  eligible_sexes={e['sex'] for e in events}
  intake_plan['all_entries']={k:v for k,v in intake_plan['all_entries'].items() if k[0] in eligible_sexes or k in {(x['sex'],x['canonical_athlete_id']) for x in cp['states']}}
 reference_arguments={}
 if reference_bundle or intake_plan['all_entries']:
  for sex,name in [('M','men'),('L','ladies')]:
   path=context_dir/(name+'-reference.csv')
   with path.open('w',newline='') as f:
    w=csv.DictWriter(f,fieldnames=['Date','ID','Skier','Nation','Birthday','Sex']);w.writeheader()
    if reference_bundle:w.writerows({k:r[k] for k in w.fieldnames} for key,rows in reference_bundle['rows'].items() if key[0]==sex for r in rows)
    w.writerows({k:intake.receipt_seed(entry)[k] for k in w.fieldnames} for key,entry in intake_plan['all_entries'].items() if key[0]==sex)
   reference_arguments['men_reference' if sex=='M' else 'ladies_reference']=path
 eligible=[r for r in observations if r['elo_eligible']];identity_input=context_dir/'identity-input.csv'
 with identity_input.open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=['sex','fis_competitor_id','fis_code','name','nation']);w.writeheader();w.writerows({k:r[k] for k in w.fieldnames} for r in eligible)
 try:
  identity=map_identities(results=identity_input,men_chrono=context_dir/'men.csv',ladies_chrono=context_dir/'ladies.csv',aliases_path=aliases,output_dir=out/'identity',athlete_registry_path=registry,exact_queue_bindings=queue_bindings,review_names_only=registry_queue is not None,**reference_arguments)
 except IdentityError:
  identity=read_json((out/'identity/report.json').read_bytes())
  intake.write_report(out,intake_plan,identity=identity)
  if not preflight_only:raise
 intake.write_report(out,intake_plan,identity=identity)
 require(snapshot(aliases)==identity_inputs_before['aliases'] and (registry is None or snapshot(registry)==identity_inputs_before['athlete_registry']),'identity input changed while mapping')
 with (out/'identity'/('identity_map.csv' if preflight_only else 'mapped_results.csv')).open() as f:mapped=list(csv.DictReader(f))
 bindings={};canonical_meta={}
 for r in mapped:
  key=(r['sex'],r['fis_competitor_id']);value=dict(fis_code=r['fis_code'],canonical_athlete_id=r['canonical_athlete_id']);require(key not in bindings or bindings[key]==value,'conflicting mapped identity');bindings[key]=value;canonical_meta[(r['sex'],r['canonical_athlete_id'])]=r
 states=_state_check(cp['states']) if cp else {}
 for request in intake_plan['requests']:
  binding=bindings.get((request['sex'],request['native']))
  if binding:
   request['canonical_athlete_id']=binding['canonical_athlete_id']
   retained=intake_plan['all_entries'].get((request['sex'],binding['canonical_athlete_id']))
   if retained:
    identity_binding=retained['receipt']['identity']
    if request['native']!=identity_binding['native'] or binding['fis_code']!=identity_binding['fis_code']:
     request.update(state='REVIEW_IDENTITY_CONFLICT',reason='provider native/code differs from retained intake identity; name matching cannot transfer a saved state')
     intake.write_report(out,intake_plan,identity=identity)
     raise IdentityError(request['reason'])
 for key,(descriptor,seed) in reference_seeds.items():
  if key in states:continue
  matching=[r for r in eligible if r['sex']==key[0] and r['fis_competitor_id']==descriptor['fis_competitor_id']]
  require(matching and all(r['fis_code']==descriptor['fis_code'] for r in matching),'initializer exact native/code/source membership differs')
  first_event=min(matching,key=lambda r:(r['date'],r['race']))
  require(first_event['date']==descriptor['first_event_date'] and first_event['event_id']==descriptor['first_event_id'],'initializer first event/cutoff differs')
  binding=bindings.get((key[0],descriptor['fis_competitor_id']));require(binding and binding['canonical_athlete_id']==key[1] and binding['fis_code']==descriptor['fis_code'],'initializer exact identity mapping differs')

 for key,entry in intake_plan['all_entries'].items():
  if key in states:continue
  require(key[1] not in contexts[key[0]][1],'intake cannot reset an accepted primary actor')
  receipt=entry['receipt'];native=receipt['identity']['native'];matching=[r for r in eligible if r['sex']==key[0] and r['fis_competitor_id']==native]
  require(matching and all(r['fis_code']==receipt['identity']['fis_code'] for r in matching),'intake exact native/code/source membership differs')
  first_event=min(matching,key=lambda r:(r['date'],r['race']))
  require(first_event['date']==receipt['first_event_date'] and first_event['event_id']==receipt['first_event_id'],'intake first event/cutoff differs')
  binding=bindings.get((key[0],native));require(binding and binding['canonical_athlete_id']==key[1],'intake mapped local actor differs')
 if cp is not None:
  for sex,cid in set(canonical_meta)-set(states):
   last=contexts[sex][1].get(cid)
   if last is not None:
    blank_rules.update(intake.primary_blank_rules(sex=sex,cid=cid,row=last[1],season=next(e['season'] for e in events if e['sex']==sex)))
 intake.write_report(out,intake_plan,identity=identity,primary_rules=blank_rules.values())
 if preflight_only:
  records=[];rules=[]
  for sex,cid in sorted(canonical_meta):
   if (sex,cid) in states:
    records.append(dict(sex=sex,canonical_athlete_id=cid,prior_kind='accepted_participation_checkpoint',checkpoint_sha256=cp['_consumed_checkpoint_sha256'],state=states[(sex,cid)]));continue
   last=contexts[sex][1].get(cid)
   if last is None:
    if (sex,cid) in reference_seeds:
     descriptor,seed=reference_seeds[(sex,cid)];records.append(dict(sex=sex,canonical_athlete_id=cid,prior_kind='qualified_original_historical_reference_metadata_only',descriptor=descriptor,seed_metadata={k:seed[k] for k in ['ID','Skier','Nation','Date','Sex','source_record_ordinal','source_raw_row_sha256']},reference_manifest_sha256=reference_bundle['manifest_sha256'],state_constructed=False));continue
    if (sex,cid) in intake_plan['all_entries']:
     entry=intake_plan['all_entries'][(sex,cid)];records.append(dict(sex=sex,canonical_athlete_id=cid,prior_kind='accepted_git_historical_metadata_only',receipt_sha256=entry['sha256'],state_constructed=False));continue
    records.append(dict(sex=sex,canonical_athlete_id=cid,hold='NO_ACCEPTED_PRIMARY_PRIOR_REQUIRES_REVIEWED_INITIALIZER'));continue
   order,row,ordinal=last;season=next(e['season'] for e in events if e['sex']==sex);decay=row['Event']=='Offseason' and int(row['Season'])==season-1;cells={}
   for stream,previous in PREVIOUS_COLUMNS.items():
    column=previous if decay else stream;raw=row[column].strip();cells[stream]=dict(source_column=column,source_raw=raw,operation='once_legacy_decay_0.85_to1300' if decay else 'direct_accepted_value')
    if not raw:rules.append(dict(sex=sex,canonical_athlete_id=cid,stream=stream,source_row_sha256=digest(encoded(row)),source_column=column,source_raw='',operation='legacy_blank_BASE1300'))
   records.append(dict(sex=sex,canonical_athlete_id=cid,prior_kind='accepted_primary_row',source_history_sha256=digest(raw_histories[PRODUCTS[0] if sex=='M' else PRODUCTS[1]]),source_row_sha256=digest(encoded(row)),source_record_ordinal=ordinal,prior_event=dict(date=row['Date'][:10],season=int(row['Season']),race=int(row['Race'])),experience_source_raw=row['Exp'],season_initialization=prior_season_provenance(row,season),strict_source_prior_cutoff=min(e['date'] for e in events if e['sex']==sex),streams=cells))
  preflight=dict(schema='nordicnumbers.alpine-participation-preflight/v1',status='preflight',source_producer_sha256=build_producer,accepted_input_revision=input_revision,bootstrap_sha256=bootstrap_sha256,accepted_histories={k:digest(v) for k,v in raw_histories.items()},events=events,identity=identity,actor_priors=records,proposed_blank_prior_rules=rules,count_history=counts,rating_generation_performed=False,prior_initialization_performed=False,execution_authorized=False)
  path=out/'preflight.json';path.write_bytes(encoded(preflight));os.chmod(path,0o600);return preflight
 used_rules=set();prior_holds=[]
 for sex,cid in set(canonical_meta)-set(states):
  latest=contexts[sex][1].get(cid)
  if latest is None:
   if (sex,cid) in reference_seeds:
    descriptor,seed=reference_seeds[(sex,cid)];require(seed['Skier']==canonical_meta[(sex,cid)]['canonical_name'] and seed['Nation']==canonical_meta[(sex,cid)]['canonical_nation'],'reference seed/canonical metadata differs')
    states[(sex,cid)]=reference_starting_state(reference_bundle,descriptor,seed,next(e['season'] for e in events if e['sex']==sex));continue
   if (sex,cid) in intake_plan['all_entries']:
    entry=intake_plan['all_entries'][(sex,cid)];seed=intake.receipt_seed(entry);require(seed['Skier']==canonical_meta[(sex,cid)]['canonical_name'] and seed['Nation']==canonical_meta[(sex,cid)]['canonical_nation'],'intake seed/canonical metadata differs');states[(sex,cid)]=intake.construct_reference_state(entry,next(e['season'] for e in events if e['sex']==sex));continue
   prior_holds.append(dict(sex=sex,canonical_athlete_id=cid,reason='no accepted primary prior; separately reviewed initializer required'));continue
  order,row,ordinal=latest
  require(row['Skier']==canonical_meta[(sex,cid)]['canonical_name'] and row['Nation']==canonical_meta[(sex,cid)]['canonical_nation'],'prior/identity metadata conflict')
  try:
   s,used=_initial_state(sex=sex,cid=cid,row=row,ordinal=ordinal,history_sha=digest(raw_histories[PRODUCTS[0] if sex=='M' else PRODUCTS[1]]),season=next(e['season'] for e in events if e['sex']==sex),blank_rules=blank_rules);states[(sex,cid)]=s;used_rules.update(used)
   if used:s['prior_provenance']['blank_prior_rules']=[blank_rules[k] for k in used]
  except IncrementalError as error:prior_holds.append(dict(sex=sex,canonical_athlete_id=cid,reason=str(error)))
 if prior_holds:
  intake.write_report(out,intake_plan,identity=identity,primary_rules=blank_rules.values(),prior_holds=prior_holds)
  (out/'prior-holds.json').write_bytes(encoded(prior_holds));raise IncrementalError('unclosed explicit actor priors; see prior-holds.json')
 require(not blank_rules or used_rules==set(blank_rules),'unused or wrong-cohort prior authority')
 count_rows={s:[{k:v for k,v in row.items() if k!='count'} for row in counts[s] for _ in range(row['count'])] for s in ['M','L']}
 result=advance_cohort(events=events,observations=observations,bindings=bindings,states=states,count_history=count_rows,boundary=BOUNDARY)
 payload={};by_event={e['event_id']:e for e in events}
 for sex,name in [('M',PRODUCTS[0]),('L',PRODUCTS[1])]:
  subset={**result,'classified_performance':[p for p in result['classified_performance'] if p['sex']==sex]};legacy={}
  for p in subset['classified_performance']:
   e=by_event[p['event_id']];cid=p['canonical_athlete_id'];old=contexts[sex][1][cid][1] if cid in contexts[sex][1] else reference_seeds[(sex,cid)][1] if (sex,cid) in reference_seeds else intake.receipt_seed(intake_plan['all_entries'][(sex,cid)]);row={k:'' for k in contexts[sex][0]};row.update({k:old[k] for k in ['ID','Skier','Nation','Birthday']});row.update(Date=e['date'],City=e['city'],Country=e['country'],Sex=sex,Season=str(e['season']),Race=str(e['race']),Distance=e['discipline'],Place=str(p['official_place']),Event='World Cup',MS='0',Technique='N/A');row.update({'Age':_age_on(row['Birthday'],e['date'])} if 'Age' in row else {});legacy[(p['event_id'],sex,cid)]=row
  payload[name]=append_classified_csv(accepted_bytes=raw_histories[name],expected_sha256=digest(raw_histories[name]),result=subset,events=events,legacy_rows=legacy,fields=contexts[sex][0])
 oldobs=(root/OBS).read_bytes() if cp else b'';oldtrans=(root/TRANS).read_bytes() if cp else b''
 payload[OBS]=oldobs+b''.join(encoded(r) for r in result['observations']);payload[TRANS]=oldtrans+b''.join(encoded(r) for r in result['rating_transitions'])
 count_counter={s:Counter({(r['Season'],r['Distance'],r['Event']):r['count'] for r in counts[s]}) for s in ['M','L']}
 for r in result['observations']:
  if r['elo_eligible']:count_counter[r['sex']][(r['season'],r['discipline'],'World Cup')]+=1
 for e in events:
  catalogue.append(dict(**{k:e[k] for k in ['sex','season','date','race','event_id','source_url','source_sha256']},shapes=[[e['discipline'],e['city'],e['country']]],members=sorted({r['canonical_athlete_id'] for r in result['observations'] if r['event_id']==e['event_id'] and r['elo_eligible']})))
 inputs={**{k:digest(v) for k,v in raw_histories.items()},'acquisition/report.json':digest(report_raw),'aliases':snapshot(aliases),'schedule':identity_inputs_before['schedule'],**source_inputs}
 if registry:inputs['athlete_registry']=snapshot(registry)
 if queue_report is not None:inputs['registry_intake_report']=shared_intake.snapshot_report(out/'registry-intake/report.json')
 if reference_bundle:
  require(snapshot(reference_manifest)==reference_bundle['manifest_sha256'],'reference manifest changed during build');again=load_reference_bundle(reference_manifest,reference_bundle['manifest_sha256']);require(again['metadata_sha256']==reference_bundle['metadata_sha256'],'reference metadata changed during build');inputs.update(reference_manifest=reference_bundle['manifest_sha256'],reference_metadata=reference_bundle['metadata_sha256'])
 for path,expected in intake_plan['source_inputs'].items():
  require(snapshot(Path(path))==expected,'intake historical metadata source changed during build')
  inputs['intake_source:'+Path(path).name]=expected
 require(producer()==build_producer,'producer changed during build')
 require(snapshot(schedule)==identity_inputs_before['schedule'] and snapshot(aliases)==identity_inputs_before['aliases'] and (registry is None or snapshot(registry)==identity_inputs_before['athlete_registry']),'schedule or identity input changed during build')
 checkpoint=dict(schema=SCHEMA,accepted_input_revision=input_revision,logical_cutoff=as_of.isoformat(),boundary=BOUNDARY,historical_participation_corrected=False,single_run_policy='legacy_classified_only',producer_sha256=build_producer,generation=cp['generation']+1 if cp else 0,parent_checkpoint_sha256=cp['_consumed_checkpoint_sha256'] if cp else None,bootstrap_sha256=cp['bootstrap_sha256'] if cp else bootstrap_sha256,accepted_outputs={k:digest(v) for k,v in payload.items()},consumed_inputs=inputs,events=catalogue,count_history={s:[dict(Season=a,Distance=b,Event=c,count=n) for (a,b,c),n in count_counter[s].items()] for s in ['M','L']},states=[dict(sex=s,canonical_athlete_id=i,state=v) for (s,i),v in sorted(result['latest_rating_state'].items())])
 checkpoint['intake_receipts']=[entry for key,entry in sorted(intake_plan['all_entries'].items())]
 checkpoint['producer_parent_sha256']=cp['producer_sha256'] if cp else None
 checkpoint['reference_initializers']=reference_descriptors;checkpoint['reference_manifest_sha256']=expected_reference
 checkpoint['consumed_history_bytes']={k:len(v) for k,v in raw_histories.items()}
 checkpoint['state_sha256']=digest(encoded(checkpoint['states']));checkpoint['count_sha256']=digest(encoded(checkpoint['count_history']));checkpoint['events_sha256']=digest(encoded(checkpoint['events']))
 _state_check(checkpoint['states']);intake.validate_checkpoint_receipts(checkpoint);payload[STATE]=encoded(checkpoint)
 require(accepted_git_inputs(root,raw_histories)==input_revision,'accepted Git revision changed during candidate build')
 require(all(snapshot(root/name)==digest(raw) for name,raw in raw_histories.items()),'accepted histories changed during candidate build')
 require(snapshot(root/STATE)==(cp['_consumed_checkpoint_sha256'] if cp else None),'accepted checkpoint changed during build')
 if cp:validate_checkpoint(root,raw_histories)
 stage=out/'promotion';stage.mkdir();before={n:snapshot(root/n) for n in PRODUCTS}
 if queue_report is not None:
  shared_intake.validate_rating_payload(queue_report,payload,{n:(root/n).read_bytes() if (root/n).exists() else None for n in PRODUCTS})
 for name,data in payload.items():(stage/name).write_bytes(data)
 inventory=[dict(target=n,preimage_sha256=before[n],candidate_sha256=digest(payload[n]),bytes=len(payload[n])) for n in PRODUCTS]
 report_out=dict(schema='nordicnumbers.alpine-participation-promotion/v1',status='candidate',boundary=BOUNDARY,producer_sha256=producer(),inventory=inventory,identity=identity,event_keys=[list(k) for k in sorted(set(wanted)&{(e['sex'],e['season'],e['date'],e['race']) for e in events})],event_count=len(events),classified_rows=len(result['classified_performance']),transitions=len(result['rating_transitions']),observations=len(result['observations']),parent_checkpoint_sha256=checkpoint['parent_checkpoint_sha256'])
 if queue_report is not None:report_out.update(registry_intake='registry-intake/report.json',registry_intake_sha256=shared_intake.snapshot_report(out/'registry-intake/report.json'),registry_withheld_events=sum(e['withheld_from_rating'] for e in queue_report['events']),registry_source_event_keys=[list(k) for k in sorted(wanted)])
 (stage/'report.json').write_bytes(encoded(report_out));return report_out

def apply_candidate(*,promotion,accepted,expected_report_sha256):
 """Atomic local transaction: validate every target first, rollback every write.

    Git publication remains the existing workflow's one commit/push after this.
    """
 raw=(promotion/'report.json').read_bytes();require(digest(raw)==expected_report_sha256,'promotion report hash mismatch');report=read_json(raw)
 require(report.get('schema')=='nordicnumbers.alpine-participation-promotion/v1' and report.get('producer_sha256')==producer(),'promotion source/schema mismatch')
 inventory=report['inventory'];require(len(inventory)==len(PRODUCTS) and {r['target'] for r in inventory}==set(PRODUCTS),'incomplete/duplicate promotion inventory')
 require(accepted.resolve()!=promotion.resolve() and accepted.resolve() not in promotion.resolve().parents,'promotion overlaps accepted')
 backups={};data={}
 for r in inventory:
  name=r['target'];require(not (accepted/name).is_symlink() and not (promotion/name).is_symlink(),'symlink product rejected');require(snapshot(accepted/name)==r['preimage_sha256'],'accepted preimage changed: '+name);raw=(promotion/name).read_bytes();require(len(raw)==r['bytes'] and digest(raw)==r['candidate_sha256'],'candidate changed: '+name);data[name]=raw;backups[name]=(accepted/name).read_bytes() if (accepted/name).exists() else None
 cp=read_json(data[STATE]);require(cp.get('schema')==SCHEMA and cp.get('boundary')==BOUNDARY and cp.get('producer_sha256')==producer(),'candidate checkpoint source/schema mismatch');require(cp.get('state_sha256')==digest(encoded(cp.get('states'))) and cp.get('count_sha256')==digest(encoded(cp.get('count_history'))) and cp.get('events_sha256')==digest(encoded(cp.get('events'))),'candidate checkpoint state/count/event hash differs');require(cp['accepted_outputs']=={k:digest(data[k]) for k in PRODUCTS[:-1]},'candidate checkpoint/product mismatch');_state_check(cp['states']);intake.validate_checkpoint_receipts(cp)
 if backups[STATE] is not None:
  oldcp=read_json(backups[STATE]);require(cp['parent_checkpoint_sha256']==digest(backups[STATE]),'old/new checkpoint parent differs')
  require(cp['generation']==oldcp['generation']+1 and cp['bootstrap_sha256']==oldcp['bootstrap_sha256'],'checkpoint generation/bootstrap mismatch')
 else:
  require(cp['generation']==0 and cp['parent_checkpoint_sha256'] is None,'invalid initial checkpoint')
  require(backups[OBS] is None and backups[TRANS] is None,'initial promotion has orphaned products')
 for name in PRODUCTS[:2]:require(cp['consumed_inputs'][name]==digest(backups[name]) and cp['consumed_history_bytes'][name]==len(backups[name]),'new checkpoint input/preimage mismatch')
 for name in PRODUCTS[:2]:require(data[name].startswith(backups[name]),'accepted chronology prefix was rewritten')
 require(accepted_git_inputs(accepted,{n:backups[n] for n in PRODUCTS[:2]})==cp['accepted_input_revision'],'accepted Git revision/preimages changed before apply')
 tmp=Path(tempfile.mkdtemp(prefix='.alpine-participation-',dir=accepted));replaced=[]
 try:
  for name,raw in data.items():(tmp/name).write_bytes(raw)
  for name in PRODUCTS:
   os.replace(tmp/name,accepted/name);replaced.append(name)
 except BaseException:
  for name in reversed(replaced):
   if backups[name] is None:(accepted/name).unlink(missing_ok=True)
   else:
    restored=tmp/(name+'.rollback');restored.write_bytes(backups[name]);os.replace(restored,accepted/name)
  raise
 finally:shutil.rmtree(tmp)
 return dict(status='applied',targets=list(PRODUCTS),report_sha256=expected_report_sha256)

def main():
 p=argparse.ArgumentParser();mode=p.add_mutually_exclusive_group(required=True);mode.add_argument('--apply',type=Path);mode.add_argument('--validate-accepted',action='store_true');p.add_argument('--accepted',required=True,type=Path);p.add_argument('--expected-report-sha256');a=p.parse_args()
 if a.validate_accepted:
  cp=check_normal_checkpoint(a.accepted/PRODUCTS[0],a.accepted/PRODUCTS[1]);require(cp is not None,'participation checkpoint missing');print(json.dumps(dict(status='valid',generation=cp['generation'])))
 else:
  require(sha(a.expected_report_sha256),'independent promotion report SHA required');print(json.dumps(apply_candidate(promotion=a.apply,accepted=a.accepted,expected_report_sha256=a.expected_report_sha256)))
if __name__=='__main__':main()
