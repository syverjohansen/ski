"""PRIVATE reconstruction from retained source order; NOT recorded WC anchors.

No file discovery, model fitting, provider, official-history mutation or defaults.
Source planning is complete before arithmetic. All source rows are accounted for.
Quarantine is a deliberate WHOLE-EVENT no-update law, not an outcome repair.
"""
from collections import Counter,defaultdict
from datetime import date
import hashlib,json,math
import numpy as np
from alpine_private_reconstruction_kernels import calc_Evec,calc_Svec,calc_Evec_partial,calc_Svec_partial

VERSION='alpine-private-reconstructed-reference/v1'
FEATURES='alpine-private-reconstructed-prior-date-features/v1'
STREAMS={'Elo':None,'Downhill_Elo':{'Downhill'},'Super G_Elo':{'Super G'},'Giant Slalom_Elo':{'Giant Slalom'},'Slalom_Elo':{'Slalom'},'Combined_Elo':{'Combined'},'Tech_Elo':{'Slalom','Giant Slalom'},'Speed_Elo':{'Downhill','Super G'}}
CONTEXT=('Date','City','Country','Sex','Distance','Event','Season','Race')
NATIVE_DOMAINS=('native_event_domain','source_event_domain','event_domain','native_namespace','source_namespace')
PHASE=('result_phase','run_phase','phase','run','team_position','leg','slot')
NATIVE=('native_event_id','source_event_id','event_id','race_id','native_event_domain','source_event_domain','event_domain','native_namespace','source_namespace')
EVENT_SEMANTICS=('MS','Technique')
CORE=CONTEXT+('ID','Place','Skier','Nation')
FEATURE_COLUMNS=['ReconstructedPrior_'+s for s in STREAMS]
BASE=1300.0

def encoded(value):return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
def digest(value):return hashlib.sha256(encoded(value)).hexdigest()
def require(v,code):
 if not v:raise ValueError(code)
def private_season(day):
 d=date.fromisoformat(day);return d.year+int(d.month>=5)
def applies(stream,discipline):return STREAMS[stream] is None or discipline in STREAMS[stream]
def major(label):
 if not isinstance(label,str):return False
 value=' '.join(label.casefold().split())
 return any(term in value for term in ('world cup','world championship','olympic'))


def plan_sources(sources,hashes,cutoff,official_overlay=None):
 """Full row dictionaries are hashed, selected metadata stored; originals stay external.

 Hash-bound original files+ordinal+full logical row digest preserve ALL fields,
 not just fields selected for event identity. No outcome is selected from a
 conflicting alternative. phase/team observations remain separately referenced.
 """
 require(set(sources)==set(hashes)=={'raw','primary'},'EXACT_SOURCE_ROLES')
 events={};families=defaultdict(set);counts=Counter();index=[];global_holds=[];actors_seen=set()
 overlay=official_overlay or {'entries':[]};targets={};matched=set()
 if overlay['entries']:
  require(overlay['input_raw_sha256']==hashes['raw'],'OFFICIAL_RAW_PREIMAGE_SHA')
  for item in overlay['entries']:
   for ordinal,preimage in zip(item['input_record_indices'],item['exact_structural_preimages']):
    require(ordinal not in targets,'DUPLICATE_OFFICIAL_LOCATOR');targets[ordinal]=(preimage,item)
 for role,rows in sources.items():
  require(type(hashes[role]) is str and len(hashes[role])==64,'SOURCE_SHA_REQUIRED')
  for ordinal,row in enumerate(rows,1):
   counts[role+'_source_rows']+=1;full_sha=digest(row)
   require(set(CORE)<=set(row),'SOURCE_REQUIRED_FIELDS')
   try:
    d=date.fromisoformat(row['Date']);cid=str(int(row['ID']));season=int(row['Season']);race=int(row['Race']);place=int(row['Place'])
   except (ValueError,TypeError):raise ValueError('UNASSIGNABLE_SOURCE_KEY') from None
   require(row['Sex']=='M' and int(cid)>0,'MALE_POSITIVE_ID_REQUIRED')
   loc={'role':role,'record':ordinal,'row_sha256':full_sha}
   if d>=date.fromisoformat(cutoff):index.append({**loc,'kind':'AT_OR_AFTER_CUTOFF'});counts['at_or_after_cutoff']+=1;continue
   actors_seen.add(cid)
   if row['Event']=='Offseason':index.append({**loc,'kind':'RETAINED_OFFSEASON_NOT_REPLAYED'});counts['offseason_source_rows']+=1;continue
   require(race>0 and place>0,'NONPOSITIVE_COMPETITIVE_KEY')
   context={k:row[k] for k in CONTEXT};native={k:row[k] for k in NATIVE if k in row};event_key=digest({'role':role,'sha256':hashes[role],'context':context,'native':native})
   e=events.setdefault(event_key,{'key':event_key,'role':role,'context':context,'date':row['Date'],'season':private_season(row['Date']),'race':race,'discipline':row['Distance'],'native_identity':native,'event_semantics':{k:row[k] for k in EVENT_SEMANTICS if k in row},'observations':{},'quarantine':set(),'warnings':set(),'source_events':[event_key]})
   semantic_values={k:row[k] for k in EVENT_SEMANTICS if k in row}
   e.setdefault('event_semantic_variants',{})[digest(semantic_values)]=semantic_values
   if len(e['event_semantic_variants'])>1:
    e['event_semantics']=None;e['quarantine'].add('INCONSISTENT_SOURCE_EVENT_SEMANTICS')
   families[(role,row['Sex'],season,race)].add(event_key)
   if native and not any(native.get(k) not in (None,'') for k in NATIVE_DOMAINS):e['quarantine'].add('UNQUALIFIED_PROVIDED_NATIVE_IDENTITY')
   phase={k:row[k] for k in PHASE if k in row};observation_key=digest({'id':cid,'phase_position':phase})
   ob=e['observations'].setdefault(observation_key,{'id':cid,'phase_position':phase,'alternatives':{}})
   variant=ob['alternatives'].setdefault(full_sha,{'row_sha256':full_sha,'core':{k:row[k] for k in CORE},'locators':[]});variant['locators'].append(loc)
   index.append({**loc,'kind':'COMPETITIVE_SOURCE','event':event_key,'observation':observation_key})
   if phase and any(v not in (None,'') for v in phase.values()):e['quarantine'].add('UNSUPPORTED_PHASE_OR_TEAM_POSITION')
   if any(not row[k] for k in ('City','Country','Distance','Event','Skier','Nation')):e['quarantine'].add('MISSING_SOURCE_CONTEXT_OR_IDENTITY_TEXT')
   if row['Distance'] not in set().union(*(v or set() for v in STREAMS.values())):e['quarantine'].add('UNSUPPORTED_DISCIPLINE')
   if season!=e['season']:e['quarantine'].add('RECORDED_SEASON_DATE_MISMATCH')
   if any(row.get(k) not in (None,'','FINISHED') for k in ('result_status','Status','status')):e['quarantine'].add('EXPLICIT_NONFINISHED_SOURCE_STATUS')
   if role=='raw' and ordinal in targets:
    preimage,item=targets[ordinal]
    require(all(str(row[k])==str(v['value']) for k,v in preimage.items()),'OFFICIAL_TYPED_PREIMAGE_MISMATCH')
    require(item['canonical_place'] is None and item['rating_admission']=='HOLD','OFFICIAL_NONRATED_ONLY')
    e['quarantine'].add('OFFICIAL_STATUS_ONLY_UNRESOLVED_SOURCE_PHASE');variant['official_annotation']={k:item[k] for k in ('official_event_id','official_source_sha256','canonical_status','canonical_place')};matched.add(ordinal)
 require(matched==set(targets),'OFFICIAL_LOCATOR_COVERAGE')
 for keys in families.values():
  if len(keys)>1:
   by_day=defaultdict(list)
   for key in keys:
    events[key]['warnings'].add('SOURCE_ORDINAL_REUSE_DISAMBIGUATED_BY_CONTEXT_DATE');by_day[events[key]['date']].append(key)
   for same_day in by_day.values():
    if len(same_day)>1:
     for key in same_day:events[key]['quarantine'].add('SOURCE_LOCAL_ORDINAL_SAME_DATE_CONTEXT_COLLISION')
 for e in events.values():
  per_actor=Counter(o['id'] for o in e['observations'].values());e['actors']=set(per_actor)
  if any(n>1 for n in per_actor.values()):e['quarantine'].add('MULTIPLE_PHASE_OBSERVATIONS_PER_ACTOR')
  for ob in e['observations'].values():
   if len(ob['alternatives'])>1:e['quarantine'].add('CONFLICTING_ACTOR_OBSERVATIONS')
  # Exact typed source-result fingerprint, not a native event identity claim.
  rows=[]
  if not ({'UNQUALIFIED_PROVIDED_NATIVE_IDENTITY','INCONSISTENT_SOURCE_EVENT_SEMANTICS'}&e['quarantine']) and not any(len(o['alternatives'])!=1 for o in e['observations'].values()) and all(n==1 for n in per_actor.values()):
   for ob in e['observations'].values():
    r=next(iter(ob['alternatives'].values()))['core'];rows.append((ob['id'],int(r['Place']),r['Skier'],r['Nation']))
   c={k:e['context'][k] for k in CONTEXT if k!='Race'};e['fingerprint']=digest([c,e['native_identity'],e['event_semantics'],sorted(rows)])
  else:e['fingerprint']=None
 pfp=defaultdict(list);rfp=defaultdict(list);pcontext=defaultdict(list)
 def loose(e):return tuple(e['context'][k] for k in ('Date','City','Country','Sex','Distance','Season'))
 for e in events.values():
  if e['role']=='primary':
   if e['fingerprint']:pfp[e['fingerprint']].append(e)
   pcontext[loose(e)].append(e)
  elif e['fingerprint']:rfp[e['fingerprint']].append(e)
 aliases={};active=[];counterparts=defaultdict(set)
 # Loose-context/shared-actor candidates are fully accounted separately from
 # exact aliases. No candidate match is evidence of native identity equality.
 for raw_event in events.values():
  if raw_event['role']!='raw':continue
  for primary_event in pcontext[loose(raw_event)]:
   if raw_event['actors']&primary_event['actors']:
    counterparts[raw_event['key']].add(primary_event['key']);counterparts[primary_event['key']].add(raw_event['key'])
 for e in events.values():
  if e['role']=='primary':active.append(e);continue
  matches=pfp.get(e['fingerprint'],[]) if e['fingerprint'] else []
  if len(matches)==1 and len(rfp[e['fingerprint']])==1:
   target=matches[0];aliases[e['key']]=target['key'];target['source_events'].append(e['key']);target['quarantine'].update(e['quarantine']);continue
  if matches:
   e['quarantine'].add('AMBIGUOUS_CROSS_SOURCE_FINGERPRINT')
   for target in matches:target['quarantine'].add('AMBIGUOUS_CROSS_SOURCE_FINGERPRINT')
  for target in pcontext[loose(e)]:
   if e['actors']&target['actors']:
    e['quarantine'].add('UNRECONCILED_CROSS_SOURCE_COHORT');target['quarantine'].add('UNRECONCILED_CROSS_SOURCE_COHORT')
  if major(e['context']['Event']):e['quarantine'].add('SUPPLEMENTAL_MAJOR_EVENT_WITHOUT_REFERENCE')
  active.append(e)
 # Any same-day mixed-source connected component is quarantined as WHOLE events.
 by_date=defaultdict(list)
 for e in active:by_date[e['date']].append(e)
 for day in by_date.values():
  parent=list(range(len(day)))
  def find(i):
   while parent[i]!=i:parent[i]=parent[parent[i]];i=parent[i]
   return i
  owner={}
  for i,e in enumerate(day):
   for actor in e['actors']:
    if actor in owner:parent[find(i)]=find(owner[actor])
    else:owner[actor]=i
  components=defaultdict(list)
  for i,e in enumerate(day):components[find(i)].append(e)
  for component in components.values():
   if len({e['role'] for e in component})>1:
    for e in component:e['quarantine'].add('INCOMPARABLE_SAME_DAY_SOURCE_DOMAINS')
 active.sort(key=lambda e:(e['date'],e['role'],e['race'],e['key']))
 for number,e in enumerate(active,1):e['number']=number
 correspondence=[]
 reverse_aliases=defaultdict(list)
 for key,target in aliases.items():reverse_aliases[target].append(key)
 for key,e in events.items():
  if key in aliases:kind='EXACT_RAW_ALIAS'
  elif reverse_aliases[key]:kind='PRIMARY_WITH_EXACT_RAW_ALIAS'
  elif counterparts[key]:kind='UNALIASED_SHARED_ACTOR_CONTEXT_CANDIDATE'
  else:kind='PRIMARY_ONLY_REFERENCE' if e['role']=='primary' else 'RAW_WITHOUT_COUNTERPART'
  effective=events[aliases.get(key,key)]
  correspondence.append({'source_event':key,'role':e['role'],'classification':kind,'counterpart_candidates':sorted(counterparts[key]),'alias_target':aliases.get(key),'alias_sources':sorted(reverse_aliases[key]),'native_identity':e['native_identity'],'event_semantics':e['event_semantics'],'event_semantic_variants':e['event_semantic_variants'],'source_records':[loc['record'] for ob in e['observations'].values() for v in ob['alternatives'].values() for loc in v['locators']],'disposition':'WHOLE_EVENT_QUARANTINE' if effective['quarantine'] else ('REFERENCE' if effective['role']=='primary' else 'SUPPLEMENTAL'),'reasons':sorted(effective['quarantine'])})
 require(len(correspondence)==len(events) and len({c['source_event'] for c in correspondence})==len(events),'SOURCE_EVENT_DISPOSITION_ACCOUNTING')
 counts['correspondence_classes']=dict(Counter(c['classification'] for c in correspondence))
 counts['loose_shared_actor_context_pairs']=sum(len(counterparts[k]) for k,e in events.items() if e['role']=='raw')
 counts['nonexact_shared_actor_context_pairs']=sum(aliases.get(k)!=target for k,e in events.items() if e['role']=='raw' for target in counterparts[k])
 counts['source_event_count_by_role']=dict(Counter(e['role'] for e in events.values()))
 counts['private_event_count']=len(active);counts['exact_cross_source_aliases']=len(aliases)
 counts['quarantined_events']=sum(bool(e['quarantine']) for e in active)
 counts['applied_reference_events']=sum(e['role']=='primary' and not e['quarantine'] for e in active)
 counts['applied_supplemental_events']=sum(e['role']=='raw' and not e['quarantine'] for e in active)
 counts['all_source_rows_accounted']=len(index)
 counts['maximum_event_actors']=max((len(e['actors']) for e in active),default=0)
 counts['quarantine_reason_events']=dict(Counter(reason for e in active for reason in e['quarantine']))
 counts['warning_reason_events']=dict(Counter(reason for e in active for reason in e['warnings']))
 counts['warning_reason_all_source_events']=dict(Counter(reason for e in events.values() for reason in e['warnings']))
 counts['identical_logical_extra_occurrences']=sum(len(v['locators'])-1 for e in events.values() for o in e['observations'].values() for v in o['alternatives'].values())
 require(sum(counts[r+'_source_rows'] for r in sources)==len(index),'SOURCE_ROW_ACCOUNTING')
 if any(len(e['actors'])>2048 and not e['quarantine'] for e in active):global_holds.append('EVENT_EXCEEDS_QUADRATIC_KERNEL_RESOURCE_BOUND_2048')
 if not counts['applied_reference_events']:global_holds.append('NO_USABLE_PRIVATE_REFERENCE_EVENTS')
 if not counts['applied_supplemental_events']:global_holds.append('NO_USABLE_SUPPLEMENTAL_EVENTS')
 return {'version':VERSION,'feature_contract':FEATURES,'events':active,'all_source_events':events,'aliases':aliases,'correspondence_ledger':correspondence,'correspondence_contract':'all competitive pre-cutoff source events; loose Date/City/Country/Sex/Distance/Season plus shared actor candidates, not proven contradictions; legacy PROFILE191 is prior candidate definition, not asserted equal to current count','source_index':index,'pre_cutoff_source_actor_ids':sorted(actors_seen),'counts':dict(counts),'global_holds':global_holds,'construction_pass':not global_holds,'quarantine_policy':'whole event no result update; deterministic calendar rollover still applies; ALL source rows and actor membership retained','official_recorded_anchors_used':False,'model_adoption_authorized':False}


def roll(value,from_season,to_season):return BASE+(value-BASE)*.85**max(0,to_season-from_season)
def query_features(daily_states,actor,target_date):
 """Same contract for TRAIN and query: latest strictly PRIOR DATE end-state."""
 eligible=[r for r in daily_states if r['id']==actor and r['date']<target_date]
 if not eligible:return {s:BASE for s in STREAMS}
 last=max(eligible,key=lambda r:r['date']);season=private_season(target_date)
 return {s:roll(last['states'][s],last['season'],season) for s in STREAMS}


def reconstruct(plan,sink):
 """Streaming arithmetic entrypoint; caller must bind reviewed plan/authority.

 sink.stream(name,tuple), sink.feature(event,actor,dict), sink.daily(dict).
 No official state is loaded or modified. Sink can write incrementally, so a
 real implementation need not retain full per-stream output in RAM.
 """
 require(plan['version']==VERSION and plan['construction_pass'],'PLAN_CONSTRUCTION_HOLD')
 reference={s:{} for s in STREAMS};supplemental={s:{} for s in STREAMS};seasons={};a_members={s:set() for s in STREAMS};counts={s:Counter() for s in STREAMS};taint=Counter()
 by_date=defaultdict(list)
 for e in plan['events']:by_date[e['date']].append(e)
 for when,day in sorted(by_date.items()):
  season=private_season(when);actors=set().union(*(e['actors'] for e in day))
  for actor in actors:
   old=seasons.get(actor,season)
   for stream in STREAMS:
    reference[stream][actor]=roll(reference[stream].get(actor,BASE),old,season)
    supplemental[stream][actor]=roll(supplemental[stream].get(actor,BASE),old,season)
   seasons[actor]=season
  prior_a={s:set(a_members[s]) for s in STREAMS}
  # Snapshots are made BEFORE any event that date. No ever-future membership,
  # same-day post-reference, future-season K or post-event TRAIN feature leaks.
  a_before={s:{a:reference[s].get(a,BASE) for a in actors} for s in STREAMS}
  features={a:{s:(a_before[s][a] if a in prior_a[s] else supplemental[s][a]) for s in STREAMS} for a in actors}
  ks={s:min(5.0,max(1.0,max(counts[s].values(),default=0)/counts[s][season])) if counts[s][season] else 5.0 for s in STREAMS}
  pending_counts=Counter();new_a={s:set() for s in STREAMS}
  for e in day:
   if e['quarantine']:
    for actor in e['actors']:taint[actor]+=1
   if e['role']!='primary':continue
   for stream in STREAMS:
    if not applies(stream,e['discipline']):continue
    ids=sorted(e['actors']);before={a:reference[stream][a] for a in ids};after=dict(before)
    if not e['quarantine']:
     observations=[]
     for ob in e['observations'].values():
      variant=next(iter(ob['alternatives'].values()));observations.append((int(variant['core']['Place']),ob['id']))
     observations.sort();ordered=[a for p,a in observations];places=[p for p,a in observations]
     values=np.array([before[a] for a in ordered]);k=ks[stream]*(.8 if e['discipline']=='Combined' else 1.0)
     updated=values+k*(calc_Svec(np.array(places))-calc_Evec(values))
     for actor,value in zip(ordered,updated):after[actor]=float(value)
     pending_counts[stream]+=len(ids);new_a[stream].update(ids)
    for actor in ids:
     reference[stream][actor]=after[actor];sink.stream('reference_'+stream,(e['number'],actor,before[actor],after[actor],not bool(e['quarantine'])))
  for e in day:
   for actor in sorted(e['actors']):sink.feature(e['number'],actor,dict(features[actor]))
   if e['role']!='raw':continue
   for stream in STREAMS:
    if not applies(stream,e['discipline']):continue
    ids=sorted(e['actors']);before={a:(a_before[stream][a] if a in prior_a[stream] else supplemental[stream][a]) for a in ids};after=dict(before)
    if not e['quarantine']:
     observations=[]
     for ob in e['observations'].values():
      variant=next(iter(ob['alternatives'].values()));observations.append((int(variant['core']['Place']),ob['id']))
     observations.sort();ordered=[a for p,a in observations];places=np.array([p for p,a in observations]);mask=np.array([a in prior_a[stream] for a in ordered]);values=np.array([before[a] for a in ordered]);k=ks[stream]*(.8 if e['discipline']=='Combined' else 1.0)
     updated=values+k*(calc_Svec_partial(places,mask)-calc_Evec_partial(values,mask))
     for actor,value,fixed in zip(ordered,updated,mask):
      if not fixed:after[actor]=float(value)
    for actor in ids:
     if actor not in prior_a[stream]:supplemental[stream][actor]=after[actor]
     sink.stream('supplemental_'+stream,(e['number'],actor,before[actor],after[actor],not bool(e['quarantine'])))
  for stream,n in pending_counts.items():counts[stream][season]+=n
  for stream in STREAMS:a_members[stream].update(new_a[stream])
  for actor in sorted(actors):
   states={s:(reference[s][actor] if actor in a_members[s] else supplemental[s][actor]) for s in STREAMS}
   require(all(math.isfinite(x) for x in states.values()),'NONFINITE_RECONSTRUCTED_STATE')
   sink.daily({'date':when,'season':season,'id':actor,'states':states,'quarantined_events_to_date':taint[actor],'private_reference_member':any(actor in a_members[s] for s in STREAMS),'private_reference_stream_membership':{s:actor in a_members[s] for s in STREAMS}})
 return {'version':VERSION,'feature_contract':FEATURES,'completed':True,'official_ratings_unchanged':True,'construction_not_model_admission':True}
