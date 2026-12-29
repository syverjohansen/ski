"""Opt-in NORMAL selected-final observation normalization, never rating repair.

Identity is qualified provider/sport/event/sex/native athlete/explicit phase.
Every physical occurrence remains recorded. Conflicts have no chosen outcome;
only a separately reviewed complete corrected source can clear their hold.
"""
from __future__ import annotations
import hashlib,json
from collections import defaultdict
from bs4 import BeautifulSoup

SCHEMA='nordicnumbers.alpine-result-observations/v1'
RESOLUTIONS='nordicnumbers.alpine-result-source-resolutions/v1'
PHASE='selected_final'
PROFILE='nordicnumbers.alpine-normalized-result-admission/v1'

def enc(value):return (json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()
def digest(raw):return hashlib.sha256(raw).hexdigest()
def need(value,reason):
 if not value:raise ValueError(reason)
def _same(values):return next(iter(values)) if len(values)==1 else ''

def normalize_final_source(html,gap):
 """Return derived parser bytes or a full-event hold plus retained alternatives.

 Original HTML is NEVER modified. Qualification records retain their separately
 bound phase/event and are not folded into the selected final. Unsupported row
 phase/team annotations fail closed; they cannot silently become final rows.
 """
 from alpine_results_backfill import _classified_container,validate_page_identity,validate_results_url
 from alpine_two_run_results import STATUS_LABELS,QUALIFICATION_LABELS,_qualification_binding,is_sanction_record,scoped_athlete_id,seconds
 validate_page_identity(html,gap);native=validate_results_url(gap.results_url)
 event={'sport':'AL','source_namespace':'FIS:AL','source_event_id':native,'event_id':'FIS:AL:'+native,'sex':gap.sex,'date':gap.date,'discipline':gap.distance,'phase':PHASE}
 soup=BeautifulSoup(html,'html.parser');container,columns=_classified_container(soup);section=container.find_parent('section');need(section is not None,'RESULT_PHASE_SCOPE_REQUIRED')
 groups={};nodes=defaultdict(list);holds=[];appearances=0;source_sha=digest(html)
 for row in section.select('.table-row'):
  if is_sanction_record(row):continue
  appearances+=1;aid=scoped_athlete_id(row);grid=row.select_one('.g-row.justify-sb');cells=grid.find_all('div',recursive=False) if grid else []
  need(len(cells)>=6,'RESULT_OBSERVATION_INCOMPLETE');values=[c.get_text(' ',strip=True) for c in cells]
  code=values[2];need(code.isdigit(),'RESULT_NATIVE_CODE_REQUIRED')
  explicit={k:row[k] for k in ('data-phase','data-result-phase','data-run','data-leg','data-slot','data-team-position') if row.has_attr(k)}
  if explicit and explicit not in ({'data-phase':'final'},{'data-result-phase':'final'}):holds.append('unsupported_result_phase')
  if container in row.parents:phase=PHASE;phase_event=native;label='FINISHED';status='FINISHED'
  else:
   body=row.find_parent(class_='table__body');table=row.find_parent(class_='table');header=body.find_previous_sibling() if body else None
   need(body is not None and table is not None and body.parent is table and header is not None and header.parent is table and 'table__head' in header.get('class',[]) and row.find_previous(class_='table__head') is header,'RESULT_UNSCOPED_PHASE')
   label=header.get_text(' ',strip=True)
   if label in QUALIFICATION_LABELS:
    binding=_qualification_binding(soup,gap);phase='qualification';phase_event=binding['source_event_id'];status=QUALIFICATION_LABELS[label]
   else:need(label in STATUS_LABELS,'RESULT_UNKNOWN_PHASE');phase=PHASE;phase_event=native;status=STATUS_LABELS[label]
  native_fields={k:row[k] for k in ('data-event-id','data-eventid','data-race-id','data-raceid') if row.has_attr(k)}
  if any(str(v)!=str(phase_event) for v in native_fields.values()):holds.append('source_event_binding_conflict')
  name=row.select_one('.athlete-name') or cells[3];nation=row.select_one('.country__name-short')
  identity={'fis_competitor_id':aid,'fis_code':code,'name':name.get_text(' ',strip=True),'nation':nation.get_text(strip=True) if nation else '', 'source_year':values[4]}
  rank=values[0];need(not rank or rank.isdigit() and int(rank)>0,'RESULT_RANK_LITERAL')
  # Times are validated by the original parser before admission. At this layer
  # the strict accepted seconds parser only canonicalizes present time values.
  times=[str(seconds(values[c]).normalize()) if c<len(values) and values[c] else None for c in columns]
  outcome={'result_status':status,'source_rank_literal':rank,'source_bib':values[1],'official_place':int(rank) if status in {'FINISHED','COMPLETE'} and rank else None,'times':times,'explicit_phase':explicit}
  key=('AL','FIS:AL',phase_event,gap.sex,aid,phase)
  group=groups.setdefault(key,{'key':list(key),'phase':phase,'event_id':'FIS:AL:'+phase_event,'variants':{}})
  semantic={'identity':identity,'outcome':outcome,'source_fields':values,'native_event_fields':native_fields};vkey=digest(enc(semantic));variant=group['variants'].setdefault(vkey,{'observation':semantic,'source_occurrences':[]})
  variant['source_occurrences'].append({'source_sha256':source_sha,'source_record':appearances,'row_sha256':digest(str(row).encode()),'source_header':label,'source_fields':values,'source_row_attributes':dict(row.attrs)})
  nodes[key].append((row,vkey))
 for key,g in groups.items():
  if len(g['variants'])>1:holds.append('result_observation_conflict')
 # Code collisions retain distinct native athletes; never use code/name/rank as
 # a deduplication key or collapse peers onto a guessed existing identity.
 codes=defaultdict(set)
 for key,g in groups.items():
  for v in g['variants'].values():codes[(key[2],key[3],key[5],v['observation']['identity']['fis_code'])].add(key[4])
 if any(len(v)>1 for v in codes.values()):holds.append('provider_code_collision')
 ready=not holds
 if ready:
  for key,items in nodes.items():
   # All variants equal; choose no alternative outcome. The sole logical value
   # is unchanged, with EVERY source occurrence retained in the report.
   for row,_ in items[1:]:row.decompose()
 report={'schema':SCHEMA,'profile':PROFILE,'selected_final_logical_observation_count':sum(g['phase']==PHASE for g in groups.values()),'selected_final_occurrence_count':sum(len(v['source_occurrences']) for g in groups.values() if g['phase']==PHASE for v in g['variants'].values()),'other_phase_occurrence_count':sum(len(v['source_occurrences']) for g in groups.values() if g['phase']!=PHASE for v in g['variants'].values()),'event':event,'source_sha256':source_sha,'status':'ready' if ready else 'held','reason_codes':sorted(set(holds)),'source_occurrence_count':appearances,'logical_observation_count':len(groups),'exact_duplicate_occurrences':sum(len(v['source_occurrences'])-1 for g in groups.values() for v in g['variants'].values()),'groups':list(groups.values()),'no_numeric_projection':not ready}
 return (str(soup).encode() if ready else None),report

def attach_occurrences(rows,report):
 groups={g['key'][4]:g for g in report['groups'] if g['phase']==PHASE}
 result=[]
 for row in rows:
  g=groups[row['fis_competitor_id']];need(len(g['variants'])==1,'CONFLICT_CANNOT_ENTER_PARSER_VIEW')
  variant=next(iter(g['variants'].values()))
  result.append({**row,'observation_profile':PROFILE,'outcome_resolution':'resolved','source_alternative_count':1,'result_phase':PHASE,'source_semantic_observation':variant['observation'],'source_occurrences':variant['source_occurrences']})
 return result

def held_observations(report):
 """Metadata-only logical rows. No conflicted outcome/rank is manufactured."""
 rows=[]
 for g in report['groups']:
  if g['phase']!=PHASE:continue
  variants=list(g['variants'].values());identities=[v['observation']['identity'] for v in variants]
  common={k:_same({i[k] for i in identities}) for k in ('fis_competitor_id','fis_code','name','nation')}
  outcome=variants[0]['observation']['outcome'] if len(variants)==1 else None
  status=outcome['result_status'] if outcome else 'UNRESOLVED_SOURCE_RESULT'
  rows.append({**common,'observation_profile':PROFILE,'outcome_resolution':'resolved' if outcome else 'unresolved','source_alternative_count':len(variants),'result_phase':PHASE,'official_place':outcome['official_place'] if outcome else None,'result_status':status,'run1_status':'UNADMITTED','run2_status':'UNADMITTED','run1_time':'','run2_time':'','total_time':'','elo_order':'','elo_group':'','elo_eligible':outcome is not None and status!='DNS1','placing_points_eligible':outcome is not None and status=='FINISHED','source_unadmitted':True,'result_alternatives':variants,'source_occurrences':[o for v in variants for o in v['source_occurrences']]})
 return rows

def validated_resolutions(value,*,events,ledger):
 """Only complete corrected-source receipts; no Place/row/identity choices.

 The decisions file must be accepted Git input, enforced by queue.stage. This
 function does not provide review authority and never mutates a source result.
 """
 if value is None:return {}
 need(type(value) is dict and value.get('schema')==RESOLUTIONS and type(value.get('decisions')) is list,'RESULT_RESOLUTION_SCHEMA')
 out={};event_by_id={e['event_id']:e for e in events}
 fields={'event_id','phase','held_source_sha256s','corrected_source_sha256','reviewer','reason','evidence','decision'}
 for d in value['decisions']:
  need(type(d) is dict and set(d)==fields,'RESULT_RESOLUTION_FIELDS_NO_OUTCOME_CHOICE')
  need(d['decision']=='accept_complete_corrected_source' and d['phase']==PHASE and d['reviewer'] and d['reason'] and type(d['evidence']) is list and d['evidence'],'RESULT_RESOLUTION_REVIEW_REQUIRED')
  e=event_by_id.get(d['event_id']);need(e is not None and not e.get('source_result_hold') and e.get('source_normalization',{}).get('status')=='ready' and e['source_normalization'].get('profile')==PROFILE,'RESULT_RESOLUTION_REQUIRES_VALIDATED_COMPLETE_SOURCE')
  old=[c for c in ledger['contexts'] if c['event']['event_id']==d['event_id']]
  need(old and any(c['event'].get('source_result_hold') for c in old) and any(c['event_id']==d['event_id'] for c in ledger.get('pending',[])),'RESULT_RESOLUTION_ONLY_UNACCEPTED_RESULT_HOLDS')
  need(all(all(c['event'][k]==e[k] for k in ('event_id','source_namespace','source_event_id','sex','season','date','race','discipline','city','country')) for c in old),'RESULT_RESOLUTION_EVENT_CONTEXT_CHANGED')
  hashes=sorted({c['source_sha256'] for c in old})
  conflicted={c['source_sha256'] for c in old if c['event'].get('source_result_hold')}
  need(d['held_source_sha256s']==hashes and e['source_sha256']==d['corrected_source_sha256'] and d['corrected_source_sha256'] not in conflicted,'RESULT_RESOLUTION_SOURCE_PREIMAGES')
  need(d['event_id'] not in out,'RESULT_RESOLUTION_DUPLICATE_EVENT');out[d['event_id']]=d
 return out


def context_rows(rows):
 """Compare logical typed values, retaining physical locators in raw contexts.

 A repeated equal observation changes provenance, not its event outcome. Full
 cell semantics remain in source_semantic_observation; no Bib/year/phase field
 is erased merely because it is not used in the numerical update.
 """
 physical={'source_sha256','source_occurrences','source_normalization'}
 return [{k:v for k,v in row.items() if k not in physical} for row in rows]


def validate_profile_row(row):
 """Strict normalized admission flags; unresolved is not an official status.

 elo_eligible means eligibility of a proven numeric input outcome, never proof
 of a start or an actually applied transition. The whole-event gate still wins.
 """
 need(row.get('observation_profile')==PROFILE and row.get('result_phase')==PHASE,'RESULT_ACCOUNTING_PROFILE')
 resolution=row.get('outcome_resolution');count=row.get('source_alternative_count')
 need(resolution in {'resolved','unresolved'} and type(count) is int and count>=1,'RESULT_ACCOUNTING_RESOLUTION')
 need(type(row.get('elo_eligible')) is bool and type(row.get('placing_points_eligible')) is bool,'RESULT_ACCOUNTING_BOOL_FLAGS')
 if row.get('source_unadmitted'):
  need(type(row.get('result_alternatives')) is list and len(row['result_alternatives'])==count,'RESULT_ACCOUNTING_ALTERNATIVES')
 if resolution=='unresolved':
  need(count>1 and row['result_status']=='UNRESOLVED_SOURCE_RESULT' and row['official_place'] is None and not row['elo_eligible'] and not row['placing_points_eligible'],'RESULT_ACCOUNTING_UNRESOLVED_NO_NUMERIC')
 else:
  status=row['result_status']
  need(count==1 and status in {'FINISHED','DNQ','DNF1','DNF2','DNS1','DNS2','DSQ1','DSQ2'},'RESULT_ACCOUNTING_RESOLVED_STATUS')
  need(row['elo_eligible']==(status!='DNS1') and row['placing_points_eligible']==(status=='FINISHED'),'RESULT_ACCOUNTING_RESOLVED_FLAGS')
  need((type(row['official_place']) is int and row['official_place']>0) if status=='FINISHED' else row['official_place'] is None,'RESULT_ACCOUNTING_RANK')
