"""Pure caller-owned census. No I/O, admission rewrite, ratings or K application."""
import hashlib,json,re
from datetime import date
from collections import defaultdict,Counter
from cross_country_frequency_k import STREAMS,STREAM_TO_ELO,counts_from_admitted


def _sha(x):
 if type(x)is not str or re.fullmatch('[0-9a-f]{64}',x)is None:raise ValueError('explicit SHA256 authority')
 return x

def _digest(x):
 return hashlib.sha256(json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()

def _number(x,positive=False):
 if type(x)is str:
  if re.fullmatch('0|[1-9][0-9]*',x)is None:raise ValueError('canonical native numeric key')
  x=int(x)
 if type(x)is not int or x<(1 if positive else 0):raise ValueError('typed native integer')
 return x

def _day(x):
 if type(x)is not str:raise ValueError('source date string required')
 if re.fullmatch('[0-9]{8}',x):return date(int(x[:4]),int(x[4:6]),int(x[6:])).isoformat()
 if re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}',x):return date.fromisoformat(x).isoformat()
 raise ValueError('only explicit native YYYYMMDD or ISO day supported')

def _authority(sex,horizon,container_sha256,selector_sha256):
 if sex not in ('L','M') or type(horizon)not in (tuple,list) or len(horizon)!=2:raise ValueError('explicit sex and half-open source horizon')
 start,end=map(_day,horizon)
 if start>=end:raise ValueError('ordered source horizon')
 return dict(sex=sex,start=start,end_exclusive=end,container_sha256=_sha(container_sha256),selector_sha256=_sha(selector_sha256))

def _row(r,a):
 if not isinstance(r,dict) or not {'Sex','Season','Race','Date','ID','Event','Distance','Technique'}<=r.keys():raise ValueError('admitted metadata fields required; no defaults')
 if r['Sex']!=a['sex']:raise ValueError('mixed source sex')
 day=_day(r['Date'])
 if not a['start']<=day<a['end_exclusive']:raise ValueError('admitted metadata outside declared horizon')
 for k in ('Event','Distance','Technique'):
  if type(r[k])is not str:raise ValueError('actual typed source format/event metadata required')
 extra={k:r[k] for k in ('City','MS') if k in r}
 if 'City' in extra and type(extra['City'])is not str:raise ValueError('typed City')
 if 'MS' in extra:extra['MS']=_number(extra['MS'])
 return dict(sex=r['Sex'],season=_number(r['Season'],True),race=_number(r['Race']),day=day,ID=str(_number(r['ID'],True)),meta=dict(Event=r['Event'],Distance=r['Distance'],Technique=r['Technique'],**extra))

def _groups(rows,a):
 if not isinstance(rows,(tuple,list)):raise ValueError('already-loaded metadata sequence only')
 groups={}
 for r in rows:
  v=_row(r,a);key=(v['season'],v['race']);g=groups.setdefault(key,dict(day=v['day'],meta=v['meta'],members=Counter()))
  if g['day']!=v['day'] or g['meta']!=v['meta']:raise ValueError('conflicting source context date/format')
  g['members'][v['ID']]+=1 # Preserve original source entry-row multiplicity; never dedup.
 return groups

def _assemble(views,a,selector_id,extra_receipt):
 overall=views['Overall']
 for stream in STREAMS:
  for key,g in views[stream].items():
   if key not in overall:raise ValueError('parent Overall census missing; never infer it from a narrow view')
   ref=overall[key]
   if g['day']!=ref['day'] or g['meta']!=ref['meta'] or g['members']!=ref['members']:raise ValueError('view not the same whole admitted field')
 seasons=defaultdict(list);proof=defaultdict(list)
 for (year,race),g in sorted(overall.items()):
  identity=dict(sex=a['sex'],season=year,race=race,day=g['day']);key=_digest(identity);streams=[s for s in STREAMS if (year,race) in views[s]]
  seasons[year].append(dict(context_key=key,sex=a['sex'],season=year,day=g['day'],entries=sum(g['members'].values()),streams=streams))
  proof[year].append(dict(identity=identity,context_key=key,metadata=g['meta'],member_bag_sha256=_digest(sorted(g['members'].items())),distinct_native_members=len(g['members']),repeated_members={ID:n for ID,n in g['members'].items() if n>1},entries=sum(g['members'].values()),streams=streams))
 snapshots=[];bindings=[]
 for year,records in sorted(seasons.items()):
  payload=dict(schema='caller-admitted-season-census/v2-occurrence-counts',sex=a['sex'],season=year,selector_id=selector_id,selector_sha256=a['selector_sha256'],reference_horizon=dict(start=a['start'],end_exclusive=a['end_exclusive']),contexts=proof[year]);digest=_digest(payload)
  snapshot=counts_from_admitted(records,sex=a['sex'],season=year,selector_id=selector_id,source_sha256=digest);snapshots.append(snapshot)
  for s in STREAMS:
   expected=[g for k,g in views[s].items() if k[0]==year]
   if snapshot.contexts[s]!=len(expected) or snapshot.entries[s]!=sum(sum(g['members'].values()) for g in expected):raise ValueError('entry/context total closure')
  bindings.append(dict(content_sha256=digest,payload=payload))
 receipt=dict(status='STRUCTURAL_CENSUS_PASS' if snapshots else 'UNSUPPORTED_EMPTY_CENSUS',selector_id=selector_id,reference_horizon=a,reference_seasons=sorted(seasons),season_content_bindings=bindings,
  count_summary=[dict(sex=c.sex,season=c.season,last_result_day=c.last_result_day,entries=dict(c.entries),contexts=dict(c.contexts),source_sha256=c.source_sha256) for c in snapshots],
  entry_reference_max_by_stream={s:max(c.entries[s] for c in snapshots) for s in STREAMS} if snapshots else None,
  content_binding_rule='sha256 canonical payload before embedding digest; NOT container/file SHA',container_binding_role='caller-asserted already-authenticated input identity; adapter does not open/verify a file',
  context_key_rule='sha256 canonical sex/season/native Race/normalized day; not native calendar proof',study_selector_transfer_validated=False,
  counting_rule='source entry rows preserved; unique contexts; distinct native members separate; all9 member-multiset closure',
  raw_record_provenance='UNAVAILABLE in current metadata-only caller API; never invent original row ordinal/raw hash. Research occurrence checkpoint binds those separately.',
  date_normalization='explicit YYYYMMDD or ISO day only; invalid dates fail',new_rating_or_K_application_calls=0,K_application_allowed=False,**extra_receipt)
 return dict(seasons=tuple(snapshots),receipt=receipt)


def historical_view_census(views,*,sex,horizon,container_sha256,selector_sha256):
 """Parent supplies ALL9 already-filtered PRE-elo views; never infer Overall."""
 a=_authority(sex,horizon,container_sha256,selector_sha256)
 if not isinstance(views,dict) or set(views)!=set(STREAMS):raise ValueError('parent exact all9 admitted views required')
 # Offseason is generated by elo AFTER this seam. Reject wrong-stage input;
 # do not silently subtract rows from a historical caller's admitted dataframe.
 if any(not isinstance(rows,(list,tuple)) or any(not isinstance(r,dict) for r in rows) for rows in views.values()):raise ValueError('already-loaded view metadata mappings')
 if any(r.get('Event')=='Offseason' for rows in views.values() for r in rows):raise ValueError('synthetic output passed to pre-elo census; wrong source stage')
 grouped={s:_groups(views[s],a) for s in STREAMS}
 return _assemble(grouped,a,'legacy_filtered_elo_v1',dict(caller_seam='post-filter/pre-elo',admission='parent views unchanged; no selector invoked or replaced',synthetic_rule='no subtraction; wrong-stage Offseason input rejected'))


def incremental_prior_census(history,*,sex,target_season,query_day,horizon,container_sha256,selector_sha256,stream_includes):
 """Use caller's ACTUAL helper on loaded PRIOR history, never candidates."""
 a=_authority(sex,horizon,container_sha256,selector_sha256);target=_number(target_season,True);query=_day(query_day)
 if not isinstance(history,(list,tuple)) or not callable(stream_includes):raise ValueError('loaded history and actual caller selector required')
 prior=[];offseason=current=0
 for r in history:
  if not isinstance(r,dict):raise ValueError('metadata row mapping')
  if r.get('Event')=='Offseason':offseason+=1;continue # literal caller rule, before synthetic-date parsing
  if not {'Sex','Season'}<=r.keys():raise ValueError('actual sex/season authority required')
  if r.get('Sex')!=sex:raise ValueError('mixed source sex')
  if _number(r['Season'],True)>=target:current+=1;continue
  v=_row(r,a)
  if v['day']>=query:raise ValueError('prior season reaches query day/future')
  prior.append(r)
 grouped=_groups(prior,a);views={s:{} for s in STREAMS}
 for key,g in grouped.items():
  for s in STREAMS:
   admitted=stream_includes(STREAM_TO_ELO[s],g['meta']['Distance'],g['meta']['Technique'])
   if type(admitted)is not bool:raise ValueError('actual selector must return bool')
   if admitted:views[s][key]=g
 return _assemble(views,a,'accepted_incremental_v1',dict(caller_seam='already-loaded history beside calculate_k_factors',admission='actual passed stream_includes; no copied selector',target_season=target,query_day=query,
  excluded_Offseason_marker_rows=offseason,excluded_current_or_future_rows=current,candidate_rows_consumed=0,synthetic_rule='exact Event == Offseason exclusion, unchanged caller rule'))
