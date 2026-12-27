"""Typed provider readiness and native-keyed history admission, never rating law.

A not-final page is a wait only after its complete requested event matches.
Observed calendar ordinals never renumber an admitted historical event.
"""
from __future__ import annotations
import argparse,csv,hashlib,io,json,os,re,subprocess,tempfile
from dataclasses import asdict
from datetime import date,datetime,timezone
from pathlib import Path
from urllib.error import HTTPError,URLError
from bs4 import BeautifulSoup
from alpine_results_gap import load_schedule
from alpine_results_backfill import (BackfillError,_normalized,_event_kind,validate_results_url,
                                    validate_page_identity,parse_classified_results,fetch_html)

SCHEMA='nordicnumbers.provider-result-readiness/v1'
STATES={'final','not_final','unavailable','invalid'}
CAP=2*1024*1024
class ReadinessError(BackfillError):pass

def require(value,message):
 if not value:raise ReadinessError(message)
def sha(raw):return hashlib.sha256(raw).hexdigest()
def encoded(value):return (json.dumps(value,sort_keys=True,indent=2,allow_nan=False)+'\n').encode()
def write(path,raw):
 path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
 with tempfile.NamedTemporaryFile('wb',dir=path.parent,delete=False) as f:
  f.write(raw);f.flush();os.fsync(f.fileno());name=Path(f.name)
 os.replace(name,path)
def git(root,*args):
 return subprocess.check_output(['git','-C',str(root),*args],stderr=subprocess.PIPE,env=dict(os.environ,GIT_NO_LAZY_FETCH='1',GIT_NO_REPLACE_OBJECTS='1',GIT_ALLOW_PROTOCOL='',GIT_TERMINAL_PROMPT='0'))
def native(gap):return validate_results_url(gap.results_url)
def key(gap):return (gap.sex,gap.season,gap.date,gap.race)

def classify(html,gap):
 """Validate native/date/sex/kind/place/season before allowing a pending label."""
 require(type(html) is bytes and 0<len(html)<=CAP,'invalid provider body size/type')
 requested=native(gap);soup=BeautifulSoup(html,'html.parser')
 title=soup.title.get_text(' ',strip=True) if soup.title else ''
 require(gap.city and _normalized(gap.city) in _normalized(title)
         and f'{gap.season-1}/{gap.season}' in title,'provider city/season identity mismatch')
 selected=soup.select('select#raceid option[selected]')
 require(len(selected)==1 and selected[0].get('value')==requested,'provider selected native identity mismatch')
 label=selected[0].get_text(' ',strip=True)
 match=re.fullmatch(r'(\d{2}\.\d{2}\.\d{4}) - (.+?) \| (WC|WSC|OWG)',label)
 require(match is not None,'provider selected event schema invalid')
 try:observed=datetime.strptime(match[1],'%d.%m.%Y').date().isoformat()
 except ValueError as exc:raise ReadinessError('provider event date invalid') from exc
 expected=_normalized(_event_kind(gap.sex,gap.distance));header=soup.select_one('.event-header__kind')
 dates={n.get('data-date') for n in soup.select('.event-header__date [data-date]')}
 require(observed==gap.date and _normalized(match[2])==expected and header is not None
         and _normalized(header.get_text(' ',strip=True))==expected and dates=={gap.date},
         'provider date/sex/discipline identity mismatch')
 proof=dict(native_id=requested,date=observed,sex=gap.sex,discipline=gap.distance,
            city=gap.city,season=gap.season,context_matched=True)
 if re.search(r'start\s*list|qualification|training|trial|provisional|unofficial|(?:first|1st)\s*run|run\s*1\b',title,re.I):
  return dict(state='not_final',reason='verified_event_not_final',context=proof,title=title,classified_rows=None)
 # Keep the original final validator/parser as the final authority; a final-looking
 # title with a missing/corrupt official table is invalid, never a wait.
 validate_page_identity(html,gap);rows=parse_classified_results(html)
 return dict(state='final',reason='verified_official_classification',context=proof,title=title,classified_rows=len(rows))

def baseline(root,schedule):
 repository=Path(git(root,'rev-parse','--show-toplevel').decode().strip()).resolve()
 revision=git(repository,'rev-parse','HEAD').decode().strip()
 path=Path(schedule).resolve();require(path==Path(root).resolve()/'races.csv','normal schedule role differs')
 roles={}
 for name in ['races.csv','weekends.csv']:
  relative=(Path(root).resolve()/name).relative_to(repository).as_posix()
  raw=git(repository,'show',revision+':'+relative)
  roles[name]=dict(path=relative,bytes=raw,sha256=sha(raw),git_blob=git(repository,'rev-parse',revision+':'+relative).decode().strip())
 return repository,revision,roles

def admission(observed,accepted_rows,checkpoint,*,calendar_rows):
 """Full-calendar authority scopes the prefix, even with zero elapsed rows.

 A future-only active calendar cannot erase accepted elapsed events. An explicit
 new-season calendar still excludes older seasons intentionally; an empty source
 falls back to the accepted calendar rather than manufacturing empty authority.
 """
 if not checkpoint:return list(observed),[],[]
 seasons={g.season for g in (calendar_rows or accepted_rows)}
 require(seasons,'calendar season authority missing')
 require(not calendar_rows or not accepted_rows or max(g.season for g in calendar_rows)>=max(g.season for g in accepted_rows),
         'observed calendar season authority regressed')
 prior=[e for e in checkpoint['events'] if e['season'] in seasons];bindings={};holds=[];notes=[]
 require(len({(g.sex,native(g)) for g in calendar_rows})==len(calendar_rows),'duplicate observed native event')
 for event in prior:
  candidates=[g for g in accepted_rows if (g.sex,g.season,g.date,g.race)==(event['sex'],event['season'],event['date'],event['race'])
              and [g.distance,g.city,g.country] in event['shapes']]
  event_id=event.get('event_id')
  if event_id:
   require(event_id.startswith('FIS:AL:'),'unsupported accepted event namespace')
   identifier=event_id.removeprefix('FIS:AL:')
   require(len(candidates)==1 and native(candidates[0])==identifier,'accepted native/calendar source conflict')
  else:
   require(len(candidates)==1,'accepted legacy event/native calendar binding missing/ambiguous')
   identifier=native(candidates[0])
  pair=(event['sex'],identifier);require(pair not in bindings,'duplicate accepted native event')
  bindings[pair]=event
 observed_native={(g.sex,native(g)):g for g in calendar_rows}
 for pair,old in bindings.items():
  g=observed_native.get(pair)
  if g is None:
   holds.append(dict(sex=old['sex'],season=old['season'],reason='accepted_native_missing_from_observed_calendar',native_id=pair[1]))
   notes.append(dict(source_native_id=pair[1],admitted_event=old,state='accepted_history_retained_source_calendar_omission_pending'))
   continue
  require(old['date']==g.date and old['season']==g.season and [g.distance,g.city,g.country] in old['shapes'],
          'accepted native event context changed')
  if old['race']!=g.race:
   holds.append(dict(sex=g.sex,season=g.season,reason='accepted_prefix_ordinal_changed',native_id=pair[1]))
   notes.append(dict(event=asdict(g),source_native_id=pair[1],observed_ordinal=g.race,admitted_ordinal=old['race'],state='accepted_history_unchanged_schedule_observation_pending'))
 pending=[]
 for g in observed:
  identifier=native(g);old=bindings.get((g.sex,identifier))
  if old:continue
  pending.append(g)
  latest=max((e['date'] for e in prior if e['sex']==g.sex and e['season']==g.season),default='')
  if g.date<=latest:
   holds.append(dict(sex=g.sex,season=g.season,reason='new_historical_native_event',native_id=identifier))
   notes.append(dict(event=asdict(g),source_native_id=identifier,observed_ordinal=g.race,admitted_ordinal=None,state='new_source_event_retained_history_admission_pending'))
 return pending,holds,notes

def prepare(*,schedule,accepted_root,checkpoint,missing,as_of,output,fetcher=None,expected_revision=None):
 output=Path(output);output.mkdir(parents=True,exist_ok=False)
 repository,revision,roles=baseline(accepted_root,schedule)
 require(expected_revision is None or revision==expected_revision,
         "accepted revision changed after checkpoint validation")
 observed_raw=Path(schedule).read_bytes();write(output/'observed_schedule.csv',observed_raw)
 observed_weekends=(Path(accepted_root)/'weekends.csv').read_bytes();write(output/'observed_weekends.csv',observed_weekends)
 write(output/'accepted_schedule.csv',roles['races.csv']['bytes'])
 write(output/'accepted_weekends.csv',roles['weekends.csv']['bytes'])
 # Parse full authority before applying the operational cutoff. Otherwise a
 # missing elapsed prefix could turn the very scope check into an empty set.
 full_observed=[g for _,g in load_schedule(schedule,date.max)]
 observed=[g for g in full_observed if g.date<=as_of.isoformat()]
 accepted_path=output/'accepted_schedule.csv';accepted=[g for _,g in load_schedule(accepted_path,date.max)]
 report=dict(schema_version=SCHEMA,sport='alpine',as_of=as_of.isoformat(),accepted_input_revision=revision,
             producer=dict(readiness_source_sha256=sha(Path(__file__).read_bytes()),
                           final_validator_source_sha256=sha(Path(validate_page_identity.__code__.co_filename).read_bytes()),
                           policy='native_context_before_nonfinal_v1',rating_law_changed=False),
             source_rows=[],schedule_observations=[],rating_components=[],calendar_promotion_ready=True,
             calendar_scope_seasons=sorted({g.season for g in (full_observed or accepted)}),
             calendar_scope_authority='full_observed_calendar_or_accepted_when_empty',
             observed_calendar_events=len(full_observed),observed_elapsed_events=len(observed),
             calendar=dict(repository=str(repository),root=str(Path(accepted_root).resolve()),
                           observed_sha256=sha(observed_raw),observed_file='observed_schedule.csv',
                           accepted_sha256=roles['races.csv']['sha256'],accepted_file='accepted_schedule.csv',
                           accepted_weekends_sha256=roles['weekends.csv']['sha256'],accepted_weekends_file='accepted_weekends.csv',
                           observed_weekends_sha256=sha(observed_weekends),observed_weekends_file='observed_weekends.csv',
                           roles={n:{k:v for k,v in d.items() if k!='bytes'} for n,d in roles.items()}))
 def save():write(output/'report.json',encoded(report))
 try:pending,holds,notes=admission(observed,accepted,checkpoint,calendar_rows=full_observed)
 except (ValueError,BackfillError) as exc:
  report.update(outcome='blocked',fatal=True,failure_class='invalid',error=str(exc));save();raise
 if not checkpoint:pending=list(missing)
 report['schedule_observations']=notes;report['calendar_promotion_ready']=not holds
 accepted_native={(g.sex,native(g)) for g in accepted}
 # A calendar containing a historical insertion is retained in full as evidence.
 # Until reviewed, only already-scheduled independent events may update history;
 # accepted calendar rows and admitted historical ordinals are not rewritten.
 if holds:
  for g in pending:
   if (g.sex,native(g)) not in accepted_native:
    holds.append(dict(sex=g.sex,season=g.season,reason='schedule_history_boundary_pending',native_id=native(g)))
 cache={}
 for g in pending:
  entry=dict(event=asdict(g),source_native_id=native(g),source_url=g.results_url,
             state=None,source_sha256=None,source_file=None,observed_at=datetime.now(timezone.utc).isoformat())
  try:
   html=(fetcher or fetch_html)(g.results_url)
  except (HTTPError,URLError,TimeoutError) as exc:
   html=None
   entry.update(state='unavailable',reason='provider_transport_unavailable',context=dict(context_matched=False),error=str(exc))
  except BackfillError as exc:
   if not isinstance(exc.__cause__,(HTTPError,URLError,TimeoutError)):raise
   html=None
   entry.update(state='unavailable',reason='provider_transport_unavailable',context=dict(context_matched=False),error=str(exc))
  if html is not None:
   # Persistence failure is fatal, never reclassified as provider unavailability.
   require(type(html)is bytes and 0<len(html)<=CAP,'provider body cap/type invalid')
   filename='raw/'+native(g)+'.html';write(output/filename,html)
   entry.update(source_sha256=sha(html),source_file=filename)
   try:
    entry.update(classify(html,g));cache[g.results_url]=html
   except (BackfillError,ValueError) as exc:
    entry.update(state='invalid',reason='provider_identity_or_schema_invalid',context=dict(context_matched=False),error=str(exc))
  require(entry['state'] in STATES,'provider readiness state invalid')
  report['source_rows'].append(entry)
  if entry['state']=='invalid':
   report.update(outcome='blocked',fatal=True,failure_class='invalid');save();raise ReadinessError('invalid provider event/schema: '+native(g))
  if entry['state']!='final':holds.append(dict(sex=g.sex,season=g.season,reason=entry['state'],native_id=native(g)))
 if holds and not checkpoint:
  holds.extend(dict(sex=g.sex,season=g.season,reason='accepted_component_authority_unavailable') for g in pending)
 allowed=[]
 for g in pending:
  blockers=[h for h in holds if h['sex']==g.sex and h['season']<=g.season]
  if not blockers:allowed.append(g)
  report['rating_components'].append(dict(source_native_id=native(g),sex=g.sex,season=g.season,
                                        state='withheld' if blockers else 'ready',reasons=sorted({h['reason'] for h in blockers})))
 report.update(outcome='ready' if not holds else 'partial' if allowed else 'waiting_for_results',
               rating_pending=bool(holds),blocked_rating_components=[dict(sex=sex,season=season,reasons=sorted({h['reason'] for h in holds if h['sex']==sex and h['season']==season})) for sex,season in sorted({(h['sex'],h['season']) for h in holds})],
               fatal=False,source_count=len(pending),rating_ready_events=len(allowed),rating_withheld_events=len(pending)-len(allowed),
               failure_class='schedule_history_boundary_pending' if not report['calendar_promotion_ready'] else 'not_final' if any(r['state']=='not_final' for r in report['source_rows']) else 'unavailable' if holds else None,
               history_ordinal_policy='accepted_prefix_authoritative_pending_source_retained_no_renumber')
 report['rating_schedule']=rating_schedule(observed_raw,roles['races.csv']['bytes'],checkpoint,allowed,as_of,output)
 report['checkpoint_projection_sha256']=sha(encoded(checkpoint))
 save()
 if (git(repository,'rev-parse','HEAD').decode().strip()!=revision
     or sha(Path(schedule).read_bytes())!=report['calendar']['observed_sha256']
     or sha((Path(accepted_root)/'weekends.csv').read_bytes())!=report['calendar']['observed_weekends_sha256']):
  report.update(outcome='blocked',fatal=True,failure_class='invalid',error='accepted or consumed calendar changed during readiness');save()
  raise ReadinessError(report['error'])
 def cached(url):
  require(url in cache,'unqualified readiness source request');return cache[url]
 return report,allowed,cached

def rating_schedule(observed_raw,accepted_raw,checkpoint,allowed,as_of,output):
 """Explicit scientific cohort: original accepted prefix plus whole ready components.

 The full observed calendar is a separate immutable observation. A newly observed
 historical insertion is NOT assigned an accepted ordinal or silently discarded.
 """
 observed_reader=csv.DictReader(io.StringIO(observed_raw.decode('utf-8-sig')))
 observed_fields=observed_reader.fieldnames;observed_rows=list(observed_reader)
 accepted_reader=csv.DictReader(io.StringIO(accepted_raw.decode('utf-8-sig')))
 require(observed_fields==accepted_reader.fieldnames,'observed/accepted calendar schema differs')
 accepted_rows=list(accepted_reader)
 wanted={(g.sex,g.season,g.date,g.race):g for g in allowed}
 known={(e['sex'],e['season'],e['date'],e['race']):e for e in (checkpoint or {}).get('events',[])}
 def row_key(row):
  from alpine_results_gap import season_for_race
  d=datetime.strptime(row['Date'],'%m/%d/%Y').date()
  return row['Sex'],season_for_race(d),d.isoformat(),int(row['Race'])
 selected={}
 for row in accepted_rows:
  k=row_key(row)
  if k in known:
   event=known[k]
   require([row['Distance'],row['City'],row['Country']] in event['shapes'],'accepted schedule/checkpoint shape changed')
   require(k not in selected,'duplicate accepted scientific event')
   selected[k]=row
 for row in observed_rows:
  k=row_key(row)
  if k not in wanted:continue
  g=wanted[k]
  require([row['Distance'],row['City'],row['Country'],row['Startlist']]==[g.distance,g.city,g.country,g.results_url], 'ready scientific event source differs')
  require(k not in selected,'accepted event repeated as new ready event')
  selected[k]=row
 require(set(wanted)<=set(selected),'ready event missing from scientific schedule')
 rows=[r for k,r in sorted(selected.items()) if k[2]<=as_of.isoformat()]
 buf=io.StringIO(newline='');writer=csv.DictWriter(buf,fieldnames=observed_fields,lineterminator='\n');writer.writeheader();writer.writerows(rows)
 raw=buf.getvalue().encode();write(Path(output)/'rating_schedule.csv',raw)
 return dict(file='rating_schedule.csv',sha256=sha(raw),accepted_prefix_events=len(rows)-len(wanted),ready_events=len(wanted),
             policy='checkpoint_native_bound_prefix_plus_whole_ready_components',
             observed_schedule_sha256=sha(observed_raw),accepted_schedule_sha256=sha(accepted_raw))

def restore_calendar(report_path,expected_sha):
 path=Path(report_path);raw=path.read_bytes();require(sha(raw)==expected_sha,'readiness report changed');r=json.loads(raw)
 require(r['schema_version']==SCHEMA and r['fatal'] is False,'invalid readiness authority')
 if r['calendar_promotion_ready']:return dict(status='unchanged')
 c=r['calendar'];root=Path(c['root']).resolve();repository=Path(c['repository']).resolve()
 require(set(c['roles'])=={'races.csv','weekends.csv'},'closed accepted calendar pair required')
 require(Path(git(root,'rev-parse','--show-toplevel').decode().strip()).resolve()==repository,'calendar repository role changed')
 for name,role in c['roles'].items():
  require(not (root/name).is_symlink() and role['path']==(root/name).relative_to(repository).as_posix(),'calendar target role changed')
 from promote_schedule import promotion_lock
 with promotion_lock(root):
  require(git(repository,'rev-parse','HEAD').decode().strip()==r['accepted_input_revision'],'calendar accepted revision changed')
  require(sha((root/'races.csv').read_bytes())==c['observed_sha256'] and sha((root/'weekends.csv').read_bytes())==c['observed_weekends_sha256'],'observed calendar changed before boundary protection')
  before={n:(root/n).read_bytes() for n in c['roles']};data={}
  for name,role in c['roles'].items():
   source=path.parent/('accepted_schedule.csv' if name=='races.csv' else 'accepted_weekends.csv')
   b=source.read_bytes();require(sha(b)==role['sha256'] and git(repository,'rev-parse','HEAD:'+role['path']).decode().strip()==role['git_blob'],'accepted calendar authority changed');data[name]=b
  try:
   for name,b in data.items():write(root/name,b)
  except BaseException:
   for name,b in before.items():write(root/name,b)
   raise
 return dict(status='accepted_calendar_preserved',pending_observed_calendar_sha256=c['observed_sha256'],accepted_calendar_sha256=c['accepted_sha256'])

def main():
 p=argparse.ArgumentParser();p.add_argument('mode',choices=['restore-calendar']);p.add_argument('--report',type=Path,required=True);p.add_argument('--expected-report-sha256',required=True);a=p.parse_args();print(json.dumps(restore_calendar(a.report,a.expected_report_sha256)))
if __name__=='__main__':main()
