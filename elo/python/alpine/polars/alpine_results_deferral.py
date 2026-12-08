"""Proof of one closed migration gate, never permission to replay or promote."""
from __future__ import annotations
import base64
from collections import Counter
from dataclasses import asdict
from datetime import date
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess

SCHEMA = 'nordicnumbers.alpine-results-migration-deferral/v2'
MODULES = ('alpine_results_update.py','alpine_results_deferral.py','alpine_results_backfill.py','alpine_two_run_results.py','alpine_results_gap.py')
EFFECTS = dict.fromkeys(('accepted_histories_modified','identity_mapping_performed','rating_generation_performed','promotion_performed','publication_ready'), False)

class DeferralEvidenceError(ValueError):
    pass


def snapshot(path, *, capture=False, limit=512*1024*1024):
    """Hash the consumed regular-file snapshot through EOF, without parsing history."""
    path=Path(path)
    if path.is_symlink():raise DeferralEvidenceError('symlink evidence input')
    fd=os.open(path,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0));pieces=[];digest=hashlib.sha256();count=0
    with os.fdopen(fd,'rb') as handle:
        before=os.fstat(handle.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_nlink!=1:raise DeferralEvidenceError('evidence must be regular/nonhardlinked')
        for part in iter(lambda:handle.read(1024*1024),b''):
            count+=len(part)
            if count>limit:raise DeferralEvidenceError('evidence size bound')
            digest.update(part)
            if capture:pieces.append(part)
        after=os.fstat(handle.fileno())
    current=path.stat(follow_symlinks=False)
    signature=lambda s:(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns)
    if signature(before)!=signature(after) or signature(after)!=signature(current) or count!=after.st_size:raise DeferralEvidenceError('evidence changed while consumed')
    result={'bytes':count,'sha256':digest.hexdigest()}
    return (result,b''.join(pieces)) if capture else result


def snapshot_inputs(paths):
    return {role:snapshot(path) for role,path in paths.items()}


def execution_identity():
    names={'repository':'GITHUB_REPOSITORY','workflow_ref':'GITHUB_WORKFLOW_REF','workflow_sha':'GITHUB_SHA','run_id':'GITHUB_RUN_ID','run_attempt':'GITHUB_RUN_ATTEMPT'}
    values={key:os.environ.get(name,'') for key,name in names.items()}
    if (values['repository'] not in {'syverjohansen/blog','syverjohansen/ski'}
            or not values['workflow_ref'].startswith(values['repository']+'/.github/workflows/')
            or '@' not in values['workflow_ref'] or not re.fullmatch('[0-9a-f]{40}',values['workflow_sha'])
            or any(not re.fullmatch('[1-9][0-9]*',values[k]) for k in ('run_id','run_attempt'))):
        raise DeferralEvidenceError('unbound hosted execution identity')
    return values


def _git(*args):
    root=Path(__file__).resolve().parent
    env={k:v for k,v in os.environ.items() if not k.startswith('GIT_')}
    env.update(GIT_ALLOW_PROTOCOL='',GIT_NO_LAZY_FETCH='1',GIT_NO_REPLACE_OBJECTS='1',GIT_TERMINAL_PROMPT='0')
    return subprocess.check_output(['git','--no-replace-objects','-c','protocol.allow=never','-C',str(root),*args],env=env,timeout=5)


def source_identity():
    root=Path(__file__).resolve().parent
    revision=_git('rev-parse','--verify','HEAD^{commit}').decode('ascii').strip()
    if not re.fullmatch('[0-9a-f]{40}',revision):raise DeferralEvidenceError('source revision missing')
    return {'repository':'syverjohansen/ski','revision':revision,'modules':{name:snapshot(root/name)['sha256'] for name in MODULES}}


def _pairs(pairs):
    result={}
    for k,v in pairs:
        if k in result:raise DeferralEvidenceError('duplicate evidence JSON key')
        result[k]=v
    return result


def _json(raw):
    return json.loads(raw.decode('utf-8'),object_pairs_hook=_pairs,parse_constant=lambda _:(_ for _ in ()).throw(DeferralEvidenceError('nonfinite evidence JSON')))


SCHEDULE_PATH = 'elo/python/alpine/polars/excel365/races.csv'


def capture_committed_baseline():
    """Read only the fixed committed schedule, never the mutable staged file."""
    revision=_git('rev-parse','--verify','HEAD^{commit}').decode('ascii').strip()
    if not re.fullmatch('[0-9a-f]{40}',revision):raise DeferralEvidenceError('baseline revision missing')
    subject=revision+':'+SCHEDULE_PATH
    if _git('cat-file','-t',subject).strip()!=b'blob':raise DeferralEvidenceError('baseline schedule not a blob')
    size=int(_git('cat-file','-s',subject))
    if not 0<size<=16*1024*1024:raise DeferralEvidenceError('baseline schedule size bound')
    raw=_git('cat-file','blob',subject)
    if len(raw)!=size:raise DeferralEvidenceError('baseline Git bytes differ')
    blob=hashlib.sha1(b'blob '+str(size).encode('ascii')+b'\0'+raw).hexdigest()
    return {'source_repository':'syverjohansen/ski','source_revision':revision,
            'schedule':{'bytes':size,'sha256':hashlib.sha256(raw).hexdigest(),'git_blob_sha1':blob}}


def validate_committed_baseline(path, before, source):
    if path is None or before is None:raise DeferralEvidenceError('committed baseline unavailable')
    descriptor,raw=snapshot(path,capture=True,limit=4096)
    if descriptor!=before:raise DeferralEvidenceError('committed baseline sidecar changed')
    doc=_json(raw)
    if (not isinstance(doc,dict) or set(doc)!={'source_repository','source_revision','schedule'}
            or not isinstance(doc.get('schedule'),dict) or set(doc['schedule'])!={'bytes','sha256','git_blob_sha1'}
            or type(doc['schedule']['bytes']) is not int or doc['schedule']['bytes']<=0
            or doc['source_repository']!='syverjohansen/ski' or doc['source_revision']!=source['revision']):
        raise DeferralEvidenceError('invalid committed baseline contract')
    if doc!=capture_committed_baseline():raise DeferralEvidenceError('committed baseline differs from local pinned Git bytes')
    return doc


def build_deferral(*, paths, before, acquisition, missing, as_of, output_root, committed_baseline=None, baseline_before=None):
    if before is None or snapshot_inputs(paths)!=before:raise DeferralEvidenceError('accepted/source inputs changed or initial proof unavailable')
    source=source_identity()
    baseline=validate_committed_baseline(committed_baseline,baseline_before,source)
    accepted={k:before[k] for k in ('men_chrono','ladies_chrono')}
    inputs={k:v for k,v in before.items() if k not in accepted}
    root=Path(output_root).resolve();members={};total=0
    def consume(relative,*,capture=False):
        nonlocal total
        path=PurePosixPath(relative)
        if path.is_absolute() or '..' in path.parts or str(path)!=relative or path.parts[0]!='acquisition':raise DeferralEvidenceError('nonclosed acquisition member')
        file=root/relative
        if root not in file.resolve().parents:raise DeferralEvidenceError('acquisition member escapes root')
        descriptor,raw=snapshot(file,capture=True,limit=16*1024*1024) if capture else (snapshot(file,limit=16*1024*1024),None)
        descriptor={'file':relative,**descriptor}
        if relative in members and members[relative]!=descriptor:raise DeferralEvidenceError('inconsistent repeated acquisition member')
        if relative not in members:total+=descriptor['bytes']
        if total>100*1024*1024 or len(members)>1024:raise DeferralEvidenceError('acquisition inventory budget')
        members[relative]=descriptor
        return descriptor,raw
    report,raw=consume('acquisition/report.json',capture=True)
    if len(raw)>2*1024*1024:raise DeferralEvidenceError('acquisition report bound')
    doc=_json(raw)
    if (doc!=acquisition or doc.get('schema_version')!='nordicnumbers.alpine-results-backfill/v1'
            or doc.get('as_of')!=as_of.isoformat() or doc.get('requires_rating_performance_view_migration') is not True
            or doc.get('rating_publication_ready') is not False or doc.get('identity_status')!='unmapped'):
        raise DeferralEvidenceError('not the exact retained expanded acquisition')
    expected=[asdict(g) for g in missing];races=doc.get('races');views=doc.get('two_run_observation_views')
    if (not expected or not isinstance(races,list) or type(doc.get('acquired_race_count')) is not int or doc['acquired_race_count']!=len(races) or len(races)!=len(expected)
            or not isinstance(views,list) or not views):raise DeferralEvidenceError('incomplete acquisition event set')
    key=lambda e:(e['date'],e['sex'],e['season'],e['race'])
    wanted={key(g):g for g in expected};seen=set();race_by={}
    if len(wanted)!=len(expected):raise DeferralEvidenceError('duplicate expected event')
    for race in races:
        k=key(race)
        if (k in race_by or k not in wanted or race['source_url']!=wanted[k]['results_url']
                or type(race.get('result_rows')) is not int or race['result_rows']<1):raise DeferralEvidenceError('acquired event/source differs')
        race_by[k]=race
        raw_source,_=consume('acquisition/'+race['source_file'])
        if raw_source['sha256']!=race['source_sha256']:raise DeferralEvidenceError('raw source hash differs')
        consume('acquisition/'+race['output_file'])
    if type(doc.get('acquired_result_rows')) is not int or doc['acquired_result_rows']!=sum(r['result_rows'] for r in races):raise DeferralEvidenceError('classified acquisition count differs')
    consume('acquisition/results.csv')
    deferred=[]
    for view in views:
        event=view['event'];k=key(event)
        if k in seen or k not in wanted or event!=wanted[k] or event['distance'] not in {'Slalom','Giant Slalom'} or date.fromisoformat(event['date'])>as_of:raise DeferralEvidenceError('view event membership differs')
        seen.add(k);_,body=consume('acquisition/'+view['file'],capture=True);parsed=_json(body)
        if (parsed.get('schema_version')!='nordicnumbers.alpine-two-run-observations/v1' or parsed.get('event')!=event or parsed.get('source_url')!=event['results_url'] or parsed.get('source_sha256')!=race_by[k]['source_sha256']
                or parsed.get('rating_generation_performed') is not False):raise DeferralEvidenceError('view raw/event/effects differs')
        observations=parsed['observations'];rated=parsed['rating_inputs'];classified=parsed['classified_performance']
        if (not all(isinstance(x,list) for x in (observations,rated,classified))
                or any(type(view.get(name)) is not int or view[name]!=count for name,count in [('participation_rows',len(observations)),('elo_eligible_rows',len(rated)),('classified_performance_rows',len(classified))])
                or dict(Counter(row['result_status'] for row in observations))!=view['status_counts'] or parsed['status_counts']!=view['status_counts']
                or len(classified)!=race_by[k]['result_rows']):raise DeferralEvidenceError('view row/status counts differ')
        if (len(observations)<len(rated) or len(rated)<len(classified)
                or any(type(v) is not int or v<0 for v in view['status_counts'].values())
                or any(type(row.get('elo_eligible')) is not bool or row.get('result_status') not in {'FINISHED','DNF1','DNS1','DSQ1','DNF2','DNS2','DSQ2','DNQ'} or row['elo_eligible']!=(row['result_status']!='DNS1') for row in observations)
                or len(rated)!=sum(row['elo_eligible'] for row in observations)
                or len(classified)!=sum(row['result_status']=='FINISHED' for row in observations)):
            raise DeferralEvidenceError('observation eligibility/classified partition differs')
        if len(rated)>len(classified):
            if parsed.get('requires_rating_performance_view_migration') is not True or parsed.get('publication_ready') is not False:raise DeferralEvidenceError('view is not explicitly migration blocked')
            deferred.append(event)
    if not deferred:raise DeferralEvidenceError('no expanded rating field requiring migration')
    result={'schema_version':SCHEMA,'status':'migration_deferred','reason_code':'two_run_rating_performance_view_migration_required','as_of':as_of.isoformat(),
            'source':source,'execution':execution_identity(),'committed_baseline':baseline,'accepted_inputs':accepted,'inputs':inputs,
            'acquisition':{'report':{**report,'content_base64':base64.b64encode(raw).decode('ascii')},'members':[members[k] for k in sorted(members) if k!='acquisition/report.json'],'deferred_events':deferred},
            'effects':dict(EFFECTS),'recap_scope':'accepted_results_only_not_complete_week'}
    if snapshot_inputs(paths)!=before or snapshot(committed_baseline,limit=4096)!=baseline_before:raise DeferralEvidenceError('inputs/baseline changed before deferral seal')
    return result
