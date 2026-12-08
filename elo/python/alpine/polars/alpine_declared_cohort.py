"""External, season-specific cohort evidence for the existing repair engine.

No rating/default/newcomer policy lives here. This first generic adapter accepts
finite observed checkpoints or separately approved actual prior-state records.
Blank cells, ambiguous ties and archive-reference initializers need a separate
reviewed adapter; the old 273-person permissions are not transferable.
"""
from pathlib import Path
from alpine_history_stream import KCountRows
from alpine_repair_common import (require, integer, finite, object_hash, pinned_json,
                                 pinned_bytes, jsonl_bytes, digest, parse_json)

PLAN_SCHEMA = 'nordicnumbers.alpine-declared-cohort-plan/v1'
BUNDLE_SCHEMA = 'nordicnumbers.alpine-declared-cohort-bundle/v1'
AUTHORITY_SCHEMA = 'nordicnumbers.alpine-declared-cohort-authority/v1'
FIELDS = {'schema_version','issuer','phase','season','rating_policy','K_boundary',
          'generation_provenance','histories','events','event_labels','K_count_cohort','identity','identity_map_sha256',
          'state_admissions','state_admission_authority','expected','eligible_keys',
          'checkpoint_sources','predecessor_bundle_sha256','execution_authorized'}
OLD_VARIANTS = ('stream_checkpoint','checkpoint_selection','checkpoint_scope_policy',
                'archive_initialization','identity_reconciliation','newcomer_admission')


def season(plan):
    value=integer(plan['season'],'declared season',1)
    require(type(plan['season']) is int,'declared season must be integer')
    return value


def load(plan, root):
    require(plan['schema_version']==PLAN_SCHEMA,'declared cohort schema required')
    require(all(plan.get(k) is None for k in OLD_VARIANTS),
            'old scoped/reconciliation/initializer authority cannot be reused for declared cohort')
    raw,_=pinned_bytes(plan['cohort_authority'],root)
    authority=parse_json(raw)
    require(set(authority)==FIELDS and authority['schema_version']==AUTHORITY_SCHEMA and
            authority['issuer']=='root' and authority['phase']=='declared_season_cohort' and
            authority['execution_authorized'] is False,'closed external cohort authority required')
    require(type(authority['season']) is int and authority['season']==season(plan) and
            authority['rating_policy']==plan['rating_policy']=='existing_formula_corrected_full_suffix' and
            authority['K_boundary']=='complete_declared_season_suffix' and
            authority['generation_provenance']==plan['generation_provenance'],
            'season/formula/boundary authority mismatch')
    for name in ('histories','events','identity','K_count_cohort','state_admissions','state_admission_authority',
                 'expected','predecessor_bundle_sha256'):
        require(authority[name]==plan[name],f'cohort authority differs: {name}')
    expected=authority['expected']
    require(set(expected)=={'events','observations','rating_eligible','classified_performance'} and
            all(type(v) is int and v>=0 for v in expected.values()),'typed complete cohort counts required')
    require(all(set(r)=={'sex','canonical_athlete_id'} for r in authority['eligible_keys']),'closed eligible key records required')
    keys=[(r['sex'],r['canonical_athlete_id']) for r in authority['eligible_keys']]
    require(keys==sorted(set(keys)) and all(s in ('M','L') and isinstance(cid,str) and cid for s,cid in keys),
            'closed unique eligible identity scope required')
    sources=authority['checkpoint_sources']
    require([(r['sex'],r['canonical_athlete_id']) for r in sources]==sorted({(r['sex'],r['canonical_athlete_id']) for r in sources}),
            'duplicate or unordered checkpoint authority')
    require(set(authority['histories'])=={'M','L'},'complete M/L history sources required')
    for ref in authority['histories'].values():
        require(set(ref)=={'path','sha256'} and Path(ref['path']).is_absolute(),'declared histories require exact absolute externally pinned FILE snapshots')
    for name in ('state_admissions','state_admission_authority'):
        require(Path(authority[name]['path']).is_absolute(),'declared prior evidence needs exact absolute source path')
    def references(value):
        if isinstance(value,dict):
            if set(value)=={'path','sha256'}:
                require(Path(value['path']).is_absolute(),'declared external references must be absolute FILE snapshots')
            else:
                for nested in value.values():references(nested)
        elif isinstance(value,list):
            for nested in value:references(nested)
    references(authority)
    return authority,raw


def source_keys(authority):
    return {(r['sex'],r['canonical_athlete_id']) for r in authority['checkpoint_sources']}


def validate_sources(authority, histories, observations, identity_sha, admissions, streams, previous):
    """Whole-cohort metadata/source proof before the first checkpoint transform."""
    actual={(r['sex'],r['canonical_athlete_id']) for r in observations if r['elo_eligible']}
    approved={(r['sex'],r['canonical_athlete_id']) for r in authority['eligible_keys']}
    require(actual==approved,'eligible field differs from external cohort authority')
    require(identity_sha==authority['identity_map_sha256'],'identity evidence/map vintage differs')
    admitted={(r['sex'],r['canonical_athlete_id']) for r in admissions}
    sources={(r['sex'],r['canonical_athlete_id']):r for r in authority['checkpoint_sources']}
    require(not (admitted & set(sources)) and set(sources)|admitted==approved,
            'checkpoint/admission scope incomplete or overlapping')
    for sex,h in histories.items():
        require(h['sha256']==authority['histories'][sex]['sha256'],'checkpoint history source changed')
        bykey={};updates={};orders=set()
        for record in h['prefix']:
            row=record['row'];key=sex,row['ID']
            if key not in sources:continue
            order=(row['Date'],int(row['Season']),int(row['Race']))
            require((key,order) not in orders,'unreviewed checkpoint source tie requires separate authority')
            orders.add((key,order))
            if key not in bykey or order>bykey[key][0]:bykey[key]=(order,record)
            if row['Event']!='Offseason':
                # Caller passes the unchanged stream predicate, not a new membership rule.
                for stream in streams:
                    if streams[stream](row['Distance']):
                        pointer=key,stream
                        if pointer not in updates or order>updates[pointer][0]:updates[pointer]=(order,record['line'])
        for key,proof in sources.items():
            if key[0]!=sex:continue
            require(key in bykey,'approved checkpoint source absent')
            _,record=bykey[key];row=record['row']
            rollover=row['Event']=='Offseason' and int(row['Season'])==authority['season']-1
            expected={'sex':sex,'canonical_athlete_id':key[1],
                      'history_sha256':h['sha256'],'csv_line':record['line'],
                      'raw_record_sha256':record['sha256'],'full_row_sha256':object_hash(row),
                      'transform':'stored_Pelo*.85+1300*.15_once' if rollover else 'stored_Elo_no_additional_discount',
                      'last_stream_update_keys':{s:updates.get((key,s),(None,None))[1] for s in streams}}
            require(type(proof.get('csv_line')) is int and all(v is None or type(v) is int for v in proof.get('last_stream_update_keys',{}).values()), 'typed checkpoint/stream source lines required')
            require(proof==expected,'checkpoint proof/source/transform/reference differs')
            integer(row['Exp'],'experience')
            for stream in streams:
                finite(row[previous[stream] if rollover else stream],stream)


def checked_admissions(authority, root, identity_sha):
    records,_=pinned_json(authority['state_admissions'],root)
    approval,_=pinned_json(authority['state_admission_authority'],root)
    require(records['schema_version']=='nordicnumbers.alpine-state-admissions/v1' and
            approval['phase']=='state_admission_review' and approval['identity_map_sha256']==identity_sha and
            records['records']==approval['approved_records'],'actual prior-state admission authority mismatch')
    return records['records']


def count_history(authority, root):
    """Use independently approved metadata counts; never choose an implicit K vintage.

    These external count documents require their own source/evidence review.
    They are not declared independently recovered historical generation receipts.
    The unchanged calculate_k_factors iterates the compact count adapter.
    """
    require(set(authority['K_count_cohort'])=={'M','L'},'complete K count source map required')
    result={}
    for sex,ref in authority['K_count_cohort'].items():
        require(set(ref)=={'path','sha256'} and Path(ref['path']).is_absolute(),'exact K metadata file required')
        raw,_=pinned_bytes(ref,root)
        doc=parse_json(raw)
        require(len(raw)<=16*1024*1024 and set(doc)=={'schema_version','sex','basis','source_evidence','counts'} and
                doc['schema_version']=='nordicnumbers.alpine-K-count-cohort/v1' and doc['sex']==sex and
                doc['basis']=='externally_reviewed_complete_stream_counts' and doc['source_evidence'],
                'explicit independently reviewed K cohort metadata required')
        for evidence in doc['source_evidence']:
            pinned_bytes(evidence,root)
        counts={};total=0
        for row in doc['counts']:
            require(set(row)=={'season','distance','event','count'} and type(row['season']) is int and
                    row['season']>0 and isinstance(row['distance'],str) and row['distance'] and
                    isinstance(row['event'],str) and type(row['count']) is int and row['count']>0,
                    'typed K metadata count required')
            key=str(row['season']),row['distance'],row['event']
            require(key not in counts,'duplicate K count group')
            counts[key]=row['count'];total+=row['count']
        require(total<=2000000,'K metadata iteration cap')
        result[sex]=KCountRows(counts)
    return result
