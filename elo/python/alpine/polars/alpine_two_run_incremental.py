"""Isolated participation-state/performance adapter; no I/O or activation.

The caller must authenticate a complete source cohort, identity bindings and
prior-state/count inputs. This adapter never infers a prior or allocates an ID.
The explicit boundary is incremental: accepted prefix is authoritative and K
uses the original formula for the declared NEW batch, not an annual rebuild.
"""
from copy import deepcopy
from collections import Counter
from datetime import date
import math
from alpine_results_elo_replay import STREAMS, calculate_k_factors, stream_includes
from alpine_two_run_results import update_ordered_ratings, seconds

BOUNDARY = 'accepted-prefix-incremental-batch/v1'
TECHNICAL = {'Slalom', 'Giant Slalom'}
SPEED = {'Downhill', 'Super G'}
GROUPS = {'FINISHED':1, 'DNF2':2, 'DNS2':2, 'DSQ2':2, 'DNQ':3, 'DNF1':4, 'DSQ1':4, 'DNS1':None}

class IncrementalError(ValueError): pass

def require(value, message):
    if not value: raise IncrementalError(message)

def event_key(event):
    require(event['sex'] in {'M','L'} and event['discipline'] in TECHNICAL|SPEED, 'unsupported event shape')
    require(date.fromisoformat(event['date']).isoformat()==event['date'], 'invalid event date')
    require(type(event['season']) is int and type(event['race']) is int and event['race']>0, 'invalid event numbering')
    require(event['season']==int(event['date'][:4])+(int(event['date'][5:7])>=7), 'season/date mismatch')
    return event['sex'],event['season'],event['date'],event['race']

def _ordered(rows, technical):
    """Re-derive the reviewed parser's order, never use row index or Place fallback."""
    for row in rows:
        status=row['result_status'];require(status in GROUPS, 'unknown participation status')
        require(type(row['elo_eligible']) is bool and row['elo_eligible']==(status!='DNS1'), 'eligibility/status conflict')
        require(type(row['placing_points_eligible']) is bool and row['placing_points_eligible']==(status=='FINISHED'), 'performance/status conflict')
        if not technical:
            # Preserve accepted single-run classified policy; a full single-run
            # participation policy/parser is not invented by technical migration.
            require(status=='FINISHED', 'single-run nonclassified policy not admitted')
        if status=='FINISHED':require(type(row['official_place']) is int and row['official_place']>0, 'missing official place')
        else:require(row['official_place'] is None, 'terminal row invented official place')
        if GROUPS[status] in (2,3):seconds(row['run1_time'])
    def order(row):
        g=GROUPS[row['result_status']]
        return g,(row['official_place'] if g==1 else seconds(row['run1_time']) if g in (2,3) else 0)
    rated=sorted([r for r in rows if r['elo_eligible']],key=order)
    last=None;rank=0
    for i,row in enumerate(rated,1):
        k=order(row)
        if k!=last:rank=i
        require(type(row['elo_order']) is int and row['elo_order']==rank, 'source rating-order mismatch')
        require(row['elo_group']==k[0], 'source rating-group mismatch');last=k
    for row in rows:
        if not row['elo_eligible']:require(row['elo_order'] in ('',None) and row['elo_group'] in ('',None), 'DNS invented rating order')
    return rated

def advance_cohort(*, events, observations, bindings, states, count_history, boundary):
    """Return three separate views from authenticated inputs; never publish.

    bindings keys are (sex, exact FIS native), values exact code+existing localID.
    states keys are (sex, localID), values ratings/experience/last_event. All
    eight streams must be explicitly initialized by an upstream accepted source.
    count_history is original helper metadata by sex, not reconstructed ratings.
    """
    require(boundary==BOUNDARY, 'explicit incremental boundary required')
    events=deepcopy(events);observations=deepcopy(observations);next_states=deepcopy(states)
    keys=[event_key(e) for e in events];require(len(set(keys))==len(keys), 'duplicate cohort event')
    require(keys==sorted(keys,key=lambda k:(k[2],k[0],k[3])), 'cohort not chronological')
    ids=[e['event_id'] for e in events];require(len(set(ids))==len(ids), 'duplicate native event identity')
    require(set(r['event_id'] for r in observations)==set(ids), 'incomplete or extra event observations')
    by_event={};eligible=[]
    for event in events:
        rows=[r for r in observations if r['event_id']==event['event_id']];require(rows, 'empty event')
        require(len({r['fis_competitor_id'] for r in rows})==len(rows), 'duplicate provider native within event')
        require(len({r['fis_code'] for r in rows})==len(rows), 'duplicate provider code within event')
        for row in rows:
            require(all(row[k]==event[k] for k in ('sex','season','race','date','discipline')), 'source event context differs')
            binding=bindings.get((event['sex'],row['fis_competitor_id']))
            if binding is None:
                require(not row['elo_eligible'], 'eligible identity unresolved');row['canonical_athlete_id']=None;continue
            require(binding['fis_code']==row['fis_code'], 'provider code conflicts with exact binding')
            cid=binding['canonical_athlete_id'];require(cid and isinstance(cid,str), 'missing existing canonical ID')
            row['canonical_athlete_id']=cid
            if row['elo_eligible']:
                state=next_states.get((event['sex'],cid));require(state is not None, 'missing explicit prior; no default newcomer')
                require(set(state['ratings'])==set(STREAMS), 'incomplete eight-stream prior')
                require(all(type(x) in (float,int) and math.isfinite(x) for x in state['ratings'].values()), 'nonfinite prior')
                require(type(state['experience']) is int and state['experience']>=0, 'invalid experience')
        resolved=[r['canonical_athlete_id'] for r in rows if r['canonical_athlete_id'] is not None]
        require(len(resolved)==len(set(resolved)), 'provider peers collide on same event/local identity')
        rated=_ordered(rows,event['discipline'] in TECHNICAL);by_event[event['event_id']]=(rows,rated)
        eligible.extend(dict(sex=event['sex'],season=event['season'],distance=event['discipline']) for _ in rated)
    factors={}
    for sex in {e['sex'] for e in events}:
        seasons={e['season'] for e in events if e['sex']==sex};require(len(seasons)==1, 'one accepted season boundary per batch required')
        require(sex in count_history, 'missing count-cohort authority')
        factors[sex]=calculate_k_factors(count_history[sex],[r for r in eligible if r['sex']==sex],next(iter(seasons)))
    transitions=[];performance=[]
    for event in events:
        rows,rated=by_event[event['event_id']];active=[s for s in STREAMS if stream_includes(s,event['discipline'])]
        prior={r['canonical_athlete_id']:deepcopy(next_states[(event['sex'],r['canonical_athlete_id'])]) for r in rated}
        for cid,state in prior.items():
            previous=state['last_event'];require(previous is not None, 'missing prior-event provenance')
            require((previous['date'],previous['race'])<(event['date'],event['race']), 'overlap or out-of-order accepted state')
            require(previous['season']==event['season'] or (previous['season']<event['season'] and state.get('prepared_for_season')==event['season']), 'season rollover must be explicitly prepared once upstream')
        post={cid:dict(s['ratings']) for cid,s in prior.items()}
        for stream in active:
            updated=update_ordered_ratings({cid:s['ratings'][stream] for cid,s in prior.items()},rows,factors[event['sex']][stream])
            for cid,value in updated.items():post[cid][stream]=value
        for row in rated:
            cid=row['canonical_athlete_id'];before=prior[cid];after=deepcopy(before);after.update(ratings=post[cid],experience=before['experience']+1,last_event=deepcopy(event))
            require(all(type(v) in (int,float) and math.isfinite(v) for v in after['ratings'].values()), 'nonfinite poststate')
            next_states[(event['sex'],cid)]=after
            transition=dict(event_id=event['event_id'],sex=event['sex'],canonical_athlete_id=cid,fis_competitor_id=row['fis_competitor_id'],result_status=row['result_status'],pre_ratings=before['ratings'],post_ratings=post[cid],pre_experience=before['experience'],post_experience=after['experience'])
            transitions.append(transition)
            if row['placing_points_eligible']:
                performance.append(dict(event_id=event['event_id'],sex=event['sex'],canonical_athlete_id=cid,official_place=row['official_place'],result_status='FINISHED',transition_index=len(transitions)-1))
    return dict(boundary=BOUNDARY,observations=observations,rating_transitions=transitions,classified_performance=performance,latest_rating_state=next_states,K_by_sex=factors,source_counts=dict(Counter(r['result_status'] for r in observations)),publication_ready=False)

def append_classified_csv(*, accepted_bytes, expected_sha256, result, events, legacy_rows, fields):
    """Candidate bytes only: append finishers; leave EVERY accepted byte intact.

    legacy_rows are metadata rows produced by the existing accepted identity/
    source adapter, keyed by (event_id,sex,canonical ID). They are never used as
    rating priors. Only the already validated transition supplies numerical cells.
    """
    import csv,hashlib,io
    from alpine_results_elo_replay import PREVIOUS_COLUMNS
    require(hashlib.sha256(accepted_bytes).hexdigest()==expected_sha256, 'accepted preimage differs')
    require(accepted_bytes.endswith(b'\n'), 'accepted source lacks record terminator')
    reader=csv.DictReader(io.StringIO(accepted_bytes.decode('utf-8-sig')))
    require(reader.fieldnames==fields, 'accepted header differs')
    oldkeys={(r['Sex'],r['Date'],r['Season'],r['Race'],r['ID']) for r in reader}
    ev={e['event_id']:e for e in events};append=[];seen=set()
    wanted={(p['event_id'],p['sex'],p['canonical_athlete_id']) for p in result['classified_performance']}
    require(set(legacy_rows)==wanted, 'performance metadata membership differs')
    for p in result['classified_performance']:
        event=ev[p['event_id']];key=(p['event_id'],p['sex'],p['canonical_athlete_id']);row=dict(legacy_rows[key]);t=result['rating_transitions'][p['transition_index']]
        require((t['event_id'],t['sex'],t['canonical_athlete_id'])==key and t['result_status']=='FINISHED', 'performance transition join differs')
        require(set(row)==set(fields), 'legacy performance schema differs')
        required={'ID':p['canonical_athlete_id'],'Sex':p['sex'],'Date':event['date'],'Season':str(event['season']),'Race':str(event['race']),'Distance':event['discipline'],'Place':str(p['official_place'])}
        require(all(str(row[k])==v for k,v in required.items()), 'official/canonical performance metadata differs')
        k=tuple(str(row[x]) for x in ['Sex','Date','Season','Race','ID']);require(k not in oldkeys and k not in seen, 'accepted performance duplicated');seen.add(k)
        require(row['Skier'] and row['Nation'], 'missing accepted identity metadata')
        for stream,previous in PREVIOUS_COLUMNS.items():row[stream]=t['post_ratings'][stream];row[previous]=t['pre_ratings'][stream]
        row['Exp']=t['post_experience'];append.append(row)
    s=io.StringIO(newline='');w=csv.DictWriter(s,fieldnames=fields,lineterminator='\n');w.writerows(append)
    return accepted_bytes+s.getvalue().encode('utf-8')
