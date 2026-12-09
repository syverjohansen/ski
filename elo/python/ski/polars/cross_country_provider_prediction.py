"""Provider-qualified prediction-only fixed-anchor ledger. No acquisition or adoption.

The qualification SHA must be supplied independently after review; this module
verifies its closed bindings, never creates or approves identity evidence.
"""
from __future__ import annotations
import argparse,csv,hashlib,io,json,math,re
from datetime import date
from pathlib import Path
from urllib.parse import parse_qs,urlparse
from cross_country_fis_prediction_replay import _updated_rating
from cross_country_results_elo_replay import BASE_ELO,STREAMS,regress_rating,stream_includes
from cross_country_prediction_capture import SCHEMA as CAPTURE_SCHEMA,FIELDS as CAPTURE_FIELDS,non_a_catalog,parse_source_url

QUAL_SCHEMA='nordicnumbers.xc-provider-prediction-qualification/v1'
QUAL_SCHEMA_V2='nordicnumbers.xc-provider-prediction-qualification/v2'
LEDGER_SCHEMA='nordicnumbers.xc-provider-fixed-anchor-ledger/v1'
REPORT_SCHEMA='nordicnumbers.xc-provider-fixed-anchor-report/v1'
A_CATEGORIES={'OWG','SWC','WC','WSC'}
class ProviderPredictionError(ValueError):pass

def sha(raw):return hashlib.sha256(raw).hexdigest()
def fail(message):raise ProviderPredictionError(message)
def closed(value,keys):
    if not isinstance(value,dict) or set(value)!=set(keys):fail('closed object fields differ')
def iso(value):
    if not isinstance(value,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',value):fail('ISO date required')
    return date.fromisoformat(value)
def hash_value(value):
    if not isinstance(value,str) or not re.fullmatch('[0-9a-f]{64}',value):fail('SHA256 required')
    return value

def json_bytes(raw):
    def pairs(items):
        obj={}
        for key,value in items:
            if key in obj:fail('duplicate JSON field')
            obj[key]=value
        return obj
    def floating(s):
        v=float(s)
        if not math.isfinite(v):fail('nonfinite JSON')
        return v
    return json.loads(raw,object_pairs_hook=pairs,parse_float=floating,parse_constant=lambda _:fail('nonfinite JSON'))
def read_file(path,expected,cap=16000000):
    hash_value(expected)
    if path.is_symlink() or not path.is_file():fail('regular nonsymlink input required')
    with path.open('rb') as stream:raw=stream.read(cap+1)
    if len(raw)>cap or sha(raw)!=expected:fail('input cap/hash differs')
    return raw

def key(value):
    closed(value,('provider','sex','source_athlete_id'))
    provider,sex,native=(value[k] for k in ('provider','sex','source_athlete_id'))
    prefix={'fis':'fis:cc:competitor:','flgr':'flgr:'}.get(provider)
    if sex not in ('M','L') or prefix is None or not isinstance(native,str) or not re.fullmatch(re.escape(prefix)+r'[0-9]+',native):fail('provider/sex/native identity scope')
    return provider,sex,native

def identity_obj(k):return dict(zip(('provider','sex','source_athlete_id'),k))
def numeric_streams(value):
    closed(value,STREAMS)
    if any(type(v) not in (int,float) or not math.isfinite(v) for v in value.values()):fail('finite nine-stream state required')
    return dict(value)

def anchor_streams(value,allow_missing):
    if not allow_missing:return numeric_streams(value)
    closed(value,STREAMS)
    if any(v is not None and (type(v) not in (int,float) or not math.isfinite(v)) for v in value.values()):fail('anchor stream must be finite or explicit null')
    return dict(value)

def required_anchor_streams(anchor,active):
    values=anchor['previous'] if anchor['event']=='Offseason' else anchor['ratings']
    if any(type(values[s]) not in (int,float) or not math.isfinite(values[s]) for s in active):fail('missing finite event-applicable anchor stream')
    return {s:values[s] for s in active}

def build_provider_ledger(*,capture_report,capture_sha256,observations,qualification,qualification_sha256,policy,policy_sha256,output_dir):
    # Once-consumed snapshots. External pins are required, not inferred from bodies.
    report_raw=read_file(capture_report,capture_sha256);report=json_bytes(report_raw)
    policy_raw=read_file(policy,policy_sha256);p=json_bytes(policy_raw)
    qual_raw=read_file(qualification,qualification_sha256);q=json_bytes(qual_raw)
    closed(q,('schema_version','issuer','status','capture_report_sha256','policy_sha256','as_of','events','identities','anchors'))
    partial=q['schema_version']==QUAL_SCHEMA_V2
    version='v2' if partial else 'v1'
    if q['schema_version'] not in (QUAL_SCHEMA,QUAL_SCHEMA_V2) or q['issuer']!='root' or q['status']!='reviewed_prediction_inputs_only' or q['capture_report_sha256']!=capture_sha256 or q['policy_sha256']!=policy_sha256:fail('qualification binding')
    cutoff=iso(q['as_of'])
    pp=p['prediction_elo'];sources=p['provider_prediction_sources']
    if type(pp['selected_k_factor']) not in (int,float) or pp['selected_k_factor']!=4 or pp['initial_prior']!=1300 or BASE_ELO!=1300:fail('exact K4/prior policy required')
    if sources!={'schema_version':'nordicnumbers.xc-provider-prediction-sources/v1','fis_categories':'consumed_CC_catalog_minus_A_tier','fis_excluded_categories':['OWG','SWC','WC','WSC'],'flgr':'reviewed_provider_crosswalk_only','accepted_history_target':False}:fail('provider source policy')
    if report.get('schema_version')!=CAPTURE_SCHEMA or report.get('status')!='captured_evidence_not_numeric_ledger' or report.get('numeric_prediction_ledger') is not None or report.get('canonical_mapping_applied') is not False or report.get('accepted_history_modified') is not False or report.get('publication_eligible') is not False or report.get('as_of')!=q['as_of']:fail('capture status/asof scope')
    obs_raw=read_file(observations,report['source_observations_sha256']);reader=csv.DictReader(io.StringIO(obs_raw.decode('utf-8')))
    if tuple(reader.fieldnames or ())!=CAPTURE_FIELDS:fail('closed capture observation schema')
    rows=list(reader)
    if type(report.get('source_rows')) is not int or report['source_rows']!=len(rows):fail('capture observation count')
    pages={};catalog=None;consumed=0
    if not isinstance(report['pages'],list) or len(report['pages'])>16:fail('capture page cap')
    for page in report['pages']:
        relative=Path(page['file'])
        if relative.is_absolute() or len(relative.parts)!=1:fail('closed raw member path')
        raw=read_file(capture_report.parent/relative,page['sha256'],2000000)
        if type(page['bytes']) is not int or len(raw)!=page['bytes'] or page['url'] in pages:fail('raw descriptor')
        consumed+=len(raw)
        if consumed>16000000:fail('capture total bytes cap')
        pages[page['url']]=page
        if page['provider']=='fis' and '/calendar-results.html?' in page['url']:catalog=non_a_catalog(raw)
    if type(report.get('bytes_consumed')) is not int or report['bytes_consumed']!=consumed:fail('capture byte count')
    events={}
    for event in q['events']:
        closed(event,('provider','source_event_id','date','sex','category','distance','technique','source_sha256','format','evidence_sha256'))
        ek=(event['provider'],event['source_event_id'],event['date'],event['sex'])
        if ek in events or iso(event['date'])>=cutoff or event['sex'] not in ('M','L') or event['format']!='individual_snow_classified':fail('event scope/date/format')
        hash_value(event['evidence_sha256']);hash_value(event['source_sha256'])
        if event['distance'] not in ('Sprint','Distance') or event['technique'] not in ('C','F'):fail('qualified stream metadata required')
        if event['provider']=='fis':
            if not re.fullmatch(r'fis:cc:[0-9]+',event['source_event_id']) or catalog is None or event['category'] in A_CATEGORIES or event['category'] not in catalog['non_a_categories']:fail('non-A FIS catalog guard')
        elif event['provider']=='flgr':
            if not re.fullmatch(r'flgr:[0-9]+:[0-9]+',event['source_event_id']) or event['category']!='FLGR':fail('FLGR event scope')
        else:fail('unknown provider')
        # The capture already parsed each selected body; bind exact event to it.
        matched=[]
        for race in report['races']:
            if race['provider']=='fis':eid='fis:cc:'+parse_qs(urlparse(race['source_url']).query)['raceid'][0]
            else:eid=parse_source_url(race['source_url']).event_id
            if (race['provider'],eid,race['date'],race['sex'])==ek:matched.append(race)
        if len(matched)!=1 or matched[0]['status']!='captured_source_candidate_only' or matched[0]['source_sha256']!=event['source_sha256'] or matched[0]['category']!=event['category']:fail('event differs from capture')
        if any(matched[0].get(flag,False) is not False for flag in ('roller','team_label','qualification_label')):fail('unsupported format cannot become numeric')
        events[ek]=event
    identities={};forecast_subjects=set()
    for item in q['identities']:
        closed(item,('identity','role','canonical_id','first_a_tier_date','forecast_identity','evidence_sha256'))
        k=key(item['identity']);hash_value(item['evidence_sha256'])
        if k in identities or item['role'] not in ('anchor','pre_debut'):fail('duplicate/invalid qualified identity')
        if item['first_a_tier_date'] is not None:iso(item['first_a_tier_date'])
        if item['role']=='anchor':
            if not isinstance(item['canonical_id'],str) or not item['canonical_id'] or item['first_a_tier_date'] is None or item['forecast_identity'] is not None:fail('anchor identity evidence')
        else:
            fk=key(item['forecast_identity'])
            if fk[0]!='fis' or fk[1]!=k[1] or fk in forecast_subjects:fail('explicit unique FIS forecast crosswalk required')
            if k[0]=='fis' and fk!=k:fail('FIS target identity cannot be relabeled')
            forecast_subjects.add(fk)
            if item['canonical_id'] is not None:fail('pre-debut canonical adoption forbidden')
        identities[k]=item
    anchors={}
    for a in q['anchors']:
        closed(a,('canonical_id','sex','date','season','event','ratings','previous','evidence_sha256'))
        ak=(a['sex'],a['canonical_id'],a['date']);iso(a['date']);hash_value(a['evidence_sha256']);anchor_streams(a['ratings'],partial);anchor_streams(a['previous'],partial)
        if type(a['season']) is not int or a['season']!=iso(a['date']).year+int(iso(a['date']).month>=7) or a['event'] not in ('A_tier_race','Offseason'):fail('anchor season/event metadata')
        if a['sex'] not in ('M','L') or not isinstance(a['canonical_id'],str) or not a['canonical_id'] or ak in anchors:fail('anchor duplicate/scope')
        anchors[ak]=a
    grouped={};seen=set();warnings=[]
    for row in rows:
        k=key({f:row[f] for f in ('provider','sex','source_athlete_id')});ek=(k[0],row['source_event_id'],row['date'],k[1])
        rk=(*ek,k[2])
        if rk in seen:fail('duplicate event athlete')
        seen.add(rk)
        if row['canonical_athlete_id']:fail('capture must not adopt canonical identity')
        if ek not in events:fail('observation event lacks qualified format evidence')
        e=events[ek]
        if row['source_sha256']!=e['source_sha256'] or row['category']!=e['category'] or row['source_url'] not in pages or pages[row['source_url']]['sha256']!=e['source_sha256']:fail('row source differs')
        if not re.fullmatch('[1-9][0-9]*',row['place']):fail('positive classified place required')
        grouped.setdefault(ek,[]).append((k,row))
    if set(grouped)!=set(events):fail('qualified event must match exact captured event set')
    states={};ledger=[];comparisons=[]
    for ek in sorted(grouped,key=lambda x:(x[2],x[0],x[1],x[3])):
        e=events[ek];race=grouped[ek];race_anchors=[];canonical_seen=set()
        active=tuple(s for s in STREAMS if stream_includes(s,e['distance'],e['technique']))
        for k,row in race:
            item=identities.get(k)
            if item is None:
                warnings.append(dict(identity=identity_obj(k),source_event_id=ek[1],reason='unqualified_identity_candidate_only'));continue
            first=item['first_a_tier_date']
            if item['role']=='anchor':
                if iso(first)>=iso(ek[2]):fail('anchor debut is not strictly prior')
                options=[a for (sex,cid,day),a in anchors.items() if sex==k[1] and cid==item['canonical_id'] and iso(day)<iso(ek[2])]
                if not options:fail('missing strictly prior immutable anchor')
                a=max(options,key=lambda x:x['date'])
                if a['date']<first or item['canonical_id'] in canonical_seen:fail('anchor chronology/duplicate canonical')
                required_anchor_streams(a,active)
                canonical_seen.add(item['canonical_id']);race_anchors.append((row,item,a))
        for k,row in race:
            item=identities.get(k)
            if item is None or item['role']=='anchor':continue
            if item['first_a_tier_date'] is not None and iso(item['first_a_tier_date'])<=iso(ek[2]):
                warnings.append(dict(identity=identity_obj(k),source_event_id=ek[1],reason='recorded_A_tier_path_required'));continue
            season=iso(ek[2]).year+int(iso(ek[2]).month>=7)
            old=states.get(k)
            previous={s:BASE_ELO for s in STREAMS} if old is None else {s:regress_rating(v,season-old['season']) for s,v in old['ratings'].items()}
            evidence=[]
            for ar,ai,a in race_anchors:
                score=1.0 if int(row['place'])<int(ar['place']) else 0.0 if int(row['place'])>int(ar['place']) else 0.5
                anchor_values=required_anchor_streams(a,active)
                anchor_values={s:regress_rating(v,max(0,season-a['season'])) for s,v in anchor_values.items()}
                evidence.append({'score':score,**{'anchor_'+s:anchor_values[s] for s in active}})
                comparisons.append(dict(identity=identity_obj(k),source_event_id=ek[1],date=ek[2],anchor_canonical_id=ai['canonical_id'],anchor_date=a['date'],anchor_evidence_sha256=a['evidence_sha256'],score=score))
            current={s:_updated_rating(previous[s],evidence,s,4.0) if evidence and stream_includes(s,e['distance'],e['technique']) else previous[s] for s in STREAMS}
            numeric_streams(current);states[k]=dict(season=season,ratings=current)
            ledger.append(dict(identity=identity_obj(k),forecast_identity=item['forecast_identity'],source_event_id=ek[1],date=ek[2],season=season,category=e['category'],distance=e['distance'],technique=e['technique'],place=int(row['place']),source_sha256=e['source_sha256'],identity_evidence_sha256=item['evidence_sha256'],event_evidence_sha256=e['evidence_sha256'],k_factor=4.0,anchor_comparisons=len(evidence),update_status='updated_from_fixed_anchors' if evidence else 'anchor_free_no_update',previous=previous,ratings=current))
    if not ledger:fail('no usable qualified pre-debut pool')
    result=dict(schema_version=LEDGER_SCHEMA.replace('/v1','/'+version),as_of=q['as_of'],source_sha256=dict(capture=capture_sha256,observations=sha(obs_raw),qualification=qualification_sha256,policy=policy_sha256),rows=ledger,comparisons=comparisons,omissions=warnings)
    out=output_dir.expanduser().absolute()
    if out.exists() or any(a.is_symlink() for a in (out,*out.parents)):fail('new nonsymlink output required')
    for source in (capture_report,observations):
        if source.resolve().parent==out or source.resolve().parent in out.parents:fail('output overlaps evidence')
    out.mkdir(parents=True,exist_ok=False)
    payload=(json.dumps(result,sort_keys=True,indent=2,allow_nan=False)+'\n').encode()
    with (out/'provider-prediction-ledger.json').open('xb') as stream:stream.write(payload)
    final=dict(schema_version=REPORT_SCHEMA.replace('/v1','/'+version),status='prediction_only_ledger_ready',ledger_sha256=sha(payload),ledger_rows=len(ledger),omissions=len(warnings),k_factor=4.0,verified_anchor_updates=0,unknown_vs_unknown_comparisons=0,accepted_history_modified=False,publication_authorized=False,source_sha256=result['source_sha256'])
    with (out/'report.json').open('x') as stream:json.dump(final,stream,sort_keys=True,indent=2);stream.write('\n')
    return final

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for field in ('capture','qualification','policy'):
        parser.add_argument('--'+field,required=True,type=Path);parser.add_argument('--'+field+'-sha256',required=True)
    parser.add_argument('--observations',required=True,type=Path);parser.add_argument('--output-dir',required=True,type=Path)
    a=parser.parse_args();print(json.dumps(build_provider_ledger(capture_report=a.capture,capture_sha256=a.capture_sha256,observations=a.observations,qualification=a.qualification,qualification_sha256=a.qualification_sha256,policy=a.policy,policy_sha256=a.policy_sha256,output_dir=a.output_dir),sort_keys=True))
if __name__=='__main__':main()
