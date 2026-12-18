"""Routine Alpine intake from accepted identity and metadata sources.

No identity allocation, fuzzy joins, provider requests, B-rating imports or new
rating formula. Numeric initialization stays in the original replay functions.
"""
from __future__ import annotations
import csv
import hashlib
import io
import json
import os
import re
from pathlib import Path
import subprocess
from datetime import date
from alpine_results_identity import normalized_name, _unified_bindings
from alpine_results_elo_replay import historical_newcomer_seed, PREVIOUS_COLUMNS
from alpine_reference_metadata import reference_starting_state
from alpine_two_run_incremental import IncrementalError

SCHEMA='nordicnumbers.alpine-routine-intake/v1'
RECEIPT_SCHEMA='nordicnumbers.alpine-historical-metadata-intake/v1'
POLICY='original_replay_sex_known_historical_reference/v1'
KIND='accepted_historical_metadata_intake/v1'
META=('Date','ID','Skier','Nation','Birthday','Sex','Season','Race')

def need(value,message):
    if not value:raise IncrementalError(message)
def encoded(value):return (json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()
def digest(raw):return hashlib.sha256(raw).hexdigest()
def hexsha(value):return isinstance(value,str) and len(value)==64 and all(c in '0123456789abcdef' for c in value)
def case_key(sex,native):return 'AL:'+sex+':FIS:'+native

def _git_source(path,root,revision,sex):
    path=Path(path);root=Path(root)
    expected='all_men_scrape.csv' if sex=='M' else 'all_ladies_scrape.csv'
    need(path.name==expected and path.parent.resolve()==root.resolve() and not path.is_symlink(),'historical metadata source role/path differs')
    env=dict(os.environ,GIT_NO_LAZY_FETCH='1',GIT_NO_REPLACE_OBJECTS='1',GIT_ALLOW_PROTOCOL='',GIT_TERMINAL_PROMPT='0')
    try:
        repository=Path(subprocess.check_output(['git','-C',str(root),'rev-parse','--show-toplevel'],env=env,stderr=subprocess.PIPE).decode().strip())
        actual=subprocess.check_output(['git','-C',str(root),'rev-parse','HEAD'],env=env,stderr=subprocess.PIPE).decode().strip()
        need(actual==revision,'metadata source Git revision changed')
        relative=path.resolve().relative_to(repository.resolve()).as_posix()
        blob=subprocess.check_output(['git','-C',str(root),'rev-parse','HEAD:'+relative],env=env,stderr=subprocess.PIPE).decode().strip()
    except (subprocess.CalledProcessError,ValueError) as exc:raise IncrementalError('accepted historical metadata Git authority missing') from exc
    return relative,blob


def project_metadata(path,*,root,revision,sex,cutoffs):
    """One full, source-verified CSV pass; retain only selected prior metadata.

    Model values are not retained or used. Raw record hashes and byte offsets
    survive quoted newlines. Source bytes must match the accepted Git object.
    """
    relative,blob=_git_source(path,root,revision,sex)
    need(len(cutoffs)<=500,'bounded intake actor count')
    selected={cid:[] for cid in cutoffs}
    path=Path(path)
    with path.open('rb') as stream:
        st=os.fstat(stream.fileno());need(0<st.st_size<=128*1024*1024,'historical metadata source size cap')
        fingerprint=(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)
        h=hashlib.sha256();git=hashlib.sha1(b'blob '+str(st.st_size).encode()+b'\0')
        class Lines:
            def __init__(self):self.offset=0;self.parts=[]
            def __iter__(self):return self
            def __next__(self):
                raw=stream.readline()
                if not raw:raise StopIteration
                self.parts.append(raw);h.update(raw);git.update(raw);first=self.offset==0;self.offset+=len(raw)
                return raw.decode('utf-8-sig' if first else 'utf-8')
        lines=Lines();reader=csv.reader(lines,strict=True);fields=next(reader,None)
        need(fields and len(fields)==len(set(fields)) and set(META)<=set(fields),'historical metadata header differs')
        lines.parts.clear();ordinal=1
        while True:
            start=lines.offset
            try:values=next(reader)
            except StopIteration:break
            ordinal+=1;need(len(values)==len(fields),'historical metadata record width differs')
            row=dict(zip(fields,values));raw=b''.join(lines.parts);lines.parts.clear();cid=row['ID']
            if cid not in cutoffs:continue
            need(row['Sex']==sex,'selected historical metadata sex differs')
            day=date.fromisoformat(row['Date'][:10]).isoformat()
            if day>=cutoffs[cid]:continue
            metadata={k:row[k] for k in META};metadata['Date']=day
            metadata.update(source_record_ordinal=ordinal,source_byte_offset=start,source_raw_row_sha256=digest(raw))
            selected[cid].append(metadata)
            need(len(selected[cid])<=10000,'selected historical metadata row cap')
        end=os.fstat(stream.fileno());after=path.stat()
        need(fingerprint==(end.st_dev,end.st_ino,end.st_size,end.st_mtime_ns,end.st_ctime_ns)==(after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns),'historical metadata source changed during scan')
        need(lines.offset==st.st_size and git.hexdigest()==blob,'historical metadata differs from accepted Git bytes')
    return selected,dict(role='accepted_historical_metadata_only',repository_revision=revision,path=relative,blob=blob,sha256=h.hexdigest(),bytes=st.st_size,EOF=True)


def _identity_requests(observations,aliases_path,registry):
    unified=_unified_bindings(registry)
    alias_sha=digest(Path(aliases_path).read_bytes());registry_sha=digest(Path(registry).read_bytes()) if registry else None
    with Path(aliases_path).open(newline='',encoding='utf-8-sig') as f:aliases={(r['sex'],r['fis_competitor_id']):r for r in csv.DictReader(f)}
    requests={}
    for row in sorted(observations,key=lambda r:(r['date'],r['race'],r['sex'],r['fis_competitor_id'])):
        key=(row['sex'],row['fis_competitor_id'])
        if key in requests:continue
        request=dict(case_id=case_key(*key),sex=key[0],native=key[1],fis_code=row['fis_code'],event_id=row['event_id'],day=row['date'])
        alias=aliases.get(key);binding=unified.get(key[1])
        if alias:
            if alias['fis_code']!=row['fis_code'] or alias['fis_name']!=row['name']:
                request.update(state='REVIEW_IDENTITY_CONFLICT',reason='reviewed alias differs from observed native/code/name');requests[key]=request;continue
            request.update(canonical_athlete_id=alias['canonical_id'],expected_name=alias['canonical_name'],identity_method='reviewed_alias',identity_source_sha256=alias_sha)
        elif binding:
            request.update(canonical_athlete_id=binding['canonical_athlete_id'],expected_name=binding.get('display_name',''),identity_method='unified_provider_binding',identity_source_sha256=registry_sha)
        if binding:
            if binding['sex']!=key[0] or binding['fis_code']!=row['fis_code'] or (alias and alias['canonical_id']!=binding['canonical_athlete_id']):
                request.update(state='REVIEW_IDENTITY_CONFLICT',reason='registry conjunction differs from observed native/code/sex/local ID');requests[key]=request;continue
            request.update(expected_nation=binding.get('country',''),expected_birthday=binding.get('birthday',''),expected_birthday_precision='year' if 'Birthday YEAR-only Jan1 precision placeholder' in [v.strip() for v in binding.get('notes','').split(';')] else 'day')
        if 'canonical_athlete_id' not in request:request.update(state='IDENTITY_LOOKUP_REQUIRED',reason='existing identity mapper must resolve or queue this provider identity')
        requests[key]=request
    return requests


def prepare_intake(*,observations,aliases_path,registry,references,root,revision,primary_keys,persisted_keys,reviewed_reference_keys,previous_receipts=()):
    requests=_identity_requests(observations,aliases_path,registry);entries={};sources={};needed={s:{} for s in ('M','L')}
    previous=validate_receipt_collection(previous_receipts)
    for key,request in requests.items():
        if request.get('state') in {'REVIEW_IDENTITY_CONFLICT','IDENTITY_LOOKUP_REQUIRED'}:continue
        actor=(key[0],request['canonical_athlete_id'])
        if actor in persisted_keys:request['state']='READY_PERSISTED_STATE'
        elif actor in primary_keys:request['state']='READY_ACCEPTED_PRIMARY'
        elif actor in reviewed_reference_keys:request['state']='READY_REVIEWED_REFERENCE'
        elif actor in previous:request['state']='READY_PERSISTED_METADATA'
        else:
            cid=actor[1]
            if cid in needed[key[0]] and needed[key[0]][cid]['native']!=request['native']:
                raise IncrementalError('multiple native identities request one historical local actor')
            needed[key[0]][cid]=request;request['state']='HISTORICAL_METADATA_REQUIRED'
    for sex,group in needed.items():
        if not group:continue
        path=references.get(sex)
        if path is None:
            for request in group.values():request.update(state='REVIEW_REFERENCE_MISSING',reason='accepted metadata source not supplied')
            continue
        rows,source=project_metadata(path,root=root,revision=revision,sex=sex,cutoffs={cid:r['day'] for cid,r in group.items()});sources[str(Path(path).resolve())]=source['sha256']
        for cid,request in group.items():
            selected=rows[cid]
            if not selected:
                request.update(state='REVIEW_REFERENCE_MISSING',reason='no strict-prior row for exact local ID in accepted metadata source');continue
            latest=max(selected,key=lambda r:r['Date'])
            candidate=dict(canonical_athlete_id=cid,canonical_name=latest['Skier'],canonical_nation=latest['Nation'],date=request['day'])
            try:
                # Original age/birthday/typed-ID/cutoff checks; no state is constructed here.
                seed=historical_newcomer_seed(selected,sex=sex,candidate=candidate)
                need(normalized_name(seed['Skier'])==normalized_name(request['expected_name']),'registry/alias name conflicts with selected metadata')
                if request.get('expected_nation'):need(seed['Nation']==request['expected_nation'],'registry nation conflicts with selected metadata')
                if request.get('expected_birthday'):
                    if request['expected_birthday_precision']=='year':
                        need(request['expected_birthday'].endswith('-01-01'),'registry year-only precision marker conflicts with its placeholder')
                        need(seed['Birthday'][:4]==request['expected_birthday'][:4],'registry birth year conflicts with selected metadata')
                    else:need(seed['Birthday'][:10]==request['expected_birthday'][:10],'registry birthday conflicts with selected metadata')
            except (ValueError,RuntimeError) as exc:
                request.update(state='REVIEW_METADATA_CONFLICT',reason=str(exc));continue
            identity={k:request[k] for k in ('sex','native','fis_code','canonical_athlete_id','identity_method','identity_source_sha256')}
            receipt=dict(schema=RECEIPT_SCHEMA,policy=POLICY,identity=identity,first_event_id=request['event_id'],first_event_date=request['day'],source=source,selected_rows=len(selected),metadata_sha256=digest(encoded(selected)),seed=seed,registry_birthday_comparison_precision=request.get('expected_birthday_precision','not_supplied'),no_B_ratings_imported=True,no_B_experience_imported=True)
            entry=dict(sha256=digest(encoded(receipt)),receipt=receipt);entries[(sex,cid)]=entry;request['state']='READY_VERIFIED_HISTORICAL_METADATA'
    allentries={**previous,**entries}
    return dict(requests=list(requests.values()),new_entries=entries,all_entries=allentries,source_inputs=sources)


def validate_receipt_collection(collection):
    need(isinstance(collection,(list,tuple)),'intake receipt collection missing')
    result={}
    for item in collection:
        need(set(item)=={'sha256','receipt'} and hexsha(item['sha256']) and digest(encoded(item['receipt']))==item['sha256'],'intake receipt hash/schema differs')
        r=item['receipt'];need(r.get('schema')==RECEIPT_SCHEMA and r.get('policy')==POLICY,'intake policy differs')
        identity=r['identity'];key=(identity['sex'],identity['canonical_athlete_id']);need(key[0] in {'M','L'} and key[1] and key not in result,'duplicate/invalid intake actor')
        need(identity['native'].isdigit() and identity['fis_code'].isdigit() and identity['identity_method'] in {'reviewed_alias','unified_provider_binding'} and hexsha(identity['identity_source_sha256']),'intake provider/identity authority differs')
        source=r['source'];need(source['role']=='accepted_historical_metadata_only' and source['EOF'] is True and hexsha(source['sha256']) and re.fullmatch('[a-f0-9]{40}',source['blob']) and re.fullmatch('[a-f0-9]{40}',source['repository_revision']),'intake source authority differs')
        need(Path(source['path']).name==('all_men_scrape.csv' if key[0]=='M' else 'all_ladies_scrape.csv'),'intake source sex/role differs')
        need(type(r['selected_rows']) is int and 0<r['selected_rows']<=10000 and hexsha(r['metadata_sha256']),'intake metadata count/hash differs')
        need(r['no_B_ratings_imported'] is True and r['no_B_experience_imported'] is True and r['first_event_id'].startswith('FIS:AL:'),'intake scope differs')
        seed=r['seed'];need(set(seed)==set(META)|{'source_record_ordinal','source_byte_offset','source_raw_row_sha256'},'intake seed cannot contain model/experience fields')
        need(seed['ID']==key[1] and seed['Sex']==key[0] and type(seed['source_record_ordinal']) is int and seed['source_record_ordinal']>=2 and type(seed['source_byte_offset']) is int and seed['source_byte_offset']>=0 and hexsha(seed['source_raw_row_sha256']),'intake seed locator/actor differs')
        need(date.fromisoformat(seed['Date']).isoformat()==seed['Date'] and date.fromisoformat(r['first_event_date']).isoformat()==r['first_event_date'],'intake date precision differs')
        need(int(seed['Season'])>0 and int(seed['Race'])>=0,'intake seed event metadata differs')
        candidate=dict(canonical_athlete_id=key[1],canonical_name=seed['Skier'],canonical_nation=seed['Nation'],date=r['first_event_date']);historical_newcomer_seed([seed],sex=key[0],candidate=candidate)
        result[key]=item
    return result


def receipt_seed(entry):return entry['receipt']['seed']
def construct_reference_state(entry,season):
    r=entry['receipt'];i=r['identity'];seed=r['seed']
    bundle=dict(manifest_sha256=entry['sha256'],metadata_sha256=r['metadata_sha256'],source=r['source'])
    descriptor=dict(sex=i['sex'],canonical_athlete_id=i['canonical_athlete_id'],fis_competitor_id=i['native'],fis_code=i['fis_code'])
    state=reference_starting_state(bundle,descriptor,seed,season)
    state['prior_provenance']['source_kind']=KIND
    return state


def validate_checkpoint_receipts(checkpoint):
    entries=validate_receipt_collection(checkpoint.get('intake_receipts',[]));states={(x['sex'],x['canonical_athlete_id']):x['state'] for x in checkpoint['states']}
    for key,state in states.items():
        p=state['prior_provenance']
        if p.get('source_kind')!=KIND:continue
        need(key in entries,'intake state has no retained receipt');item=entries[key];r=item['receipt'];i=r['identity'];seed=r['seed']
        need(p['reference_manifest_sha256']==item['sha256'] and p['reference_metadata_sha256']==r['metadata_sha256'] and p['reference_source_sha256']==r['source']['sha256'],'intake state/source receipt differs')
        need(p['source_record_ordinal']==seed['source_record_ordinal'] and p['source_row_sha256']==seed['source_raw_row_sha256'] and p['fis_competitor_id']==i['native'] and p['fis_code']==i['fis_code'],'intake state identity/seed differs')
    need(all(key in states and states[key]['prior_provenance'].get('source_kind')==KIND for key in entries),'orphaned intake receipt')
    return entries


def primary_blank_rules(*,sex,cid,row,season):
    """Only literal empty accepted cells get the original BASE1300 fallback."""
    decay=row['Event']=='Offseason' and int(row['Season'])==season-1;rules={}
    for stream,previous in PREVIOUS_COLUMNS.items():
        column=previous if decay else stream
        if not row[column].strip():
            key=(sex,cid,stream);rules[key]=dict(sex=sex,canonical_athlete_id=cid,stream=stream,source_row_sha256=digest(encoded(row)),source_column=column,source_raw='',operation='legacy_blank_BASE1300')
    return rules


def write_report(out,plan,*,identity=None,primary_rules=(),prior_holds=()):
    out=Path(out);requests=[{k:v for k,v in r.items() if k!='expected_birthday'} for r in plan['requests']]
    if identity is not None:
        unresolved={(r['sex'],r['fis_competitor_id']):r for r in identity.get('review_required',[])}
        for r in requests:
            issue=unresolved.get((r['sex'],r['native']))
            if issue:
                if not r['state'].startswith('REVIEW_'):r['state']='REVIEW_IDENTITY_UNRESOLVED'
                r.setdefault('reason',issue['reason'])
            elif r['state']=='IDENTITY_LOOKUP_REQUIRED':r.update(state='READY_EXISTING_IDENTITY',reason='resolved by unchanged accepted identity mapper')
    for hold in prior_holds:
        for r in requests:
            if (r['sex'],r.get('canonical_athlete_id'))==(hold['sex'],hold['canonical_athlete_id']):r.update(state='REVIEW_INVALID_PRIMARY_PRIOR',reason=hold['reason'])
    cases=[r for r in requests if r['state'].startswith('REVIEW_') or r['state']=='IDENTITY_LOOKUP_REQUIRED']
    report=dict(schema=SCHEMA,actors=requests,review_cases=cases,review_count=len(cases),primary_blank_rules=list(primary_rules),policy='reuse accepted state first; original fallback only; no allocation/name-fuzzy links',source_inputs=plan['source_inputs'])
    (out/'athlete-intake.json').write_bytes(encoded(report))
    (out/'intake-review-queue.json').write_bytes(encoded(dict(schema=SCHEMA,cases=cases)))
    return report
