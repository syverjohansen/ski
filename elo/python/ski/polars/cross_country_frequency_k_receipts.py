"""Default-off caller receipts. No files, K calculation, state mutation or ratings."""
from cross_country_frequency_k import STREAMS
from cross_country_frequency_k_census import historical_view_census,incremental_prior_census

META=('Sex','Season','Race','Date','ID','Event','Distance','Technique')

def _request(r,extra=()):
    required={'horizon','container_sha256','selector_sha256','emit',*extra}
    if type(r) is not dict or set(r)!=required or not callable(r['emit']):
        raise ValueError('explicit caller authority and receipt sink required')
    return {k:r[k] for k in ('horizon','container_sha256','selector_sha256')}

def _metadata(frame):
    # Select before materialization: no ratings, performance, DOB or model columns.
    columns=list(META)+[k for k in ('City','MS') if k in frame.columns]
    return frame.select(columns).to_dicts()

def historical_receipt(source,current,data,request,handle_value):
    authority=_request(request,('recipes','current_stream'))
    recipes=request['recipes'];stream=request['current_stream']
    if source is None or type(recipes) is not dict or set(recipes)!=set(STREAMS) or stream not in STREAMS:
        raise ValueError('loaded sex source and exact caller all9 recipes required')
    # Recipes are caller-owned ordered invocations of the ORIGINAL filters, not
    # a replacement admission helper or a claim of study-selector equivalence.
    actual=[]
    for key,value in data.items():
        if key=='sex':continue
        if key=='relay':
            if value!=1:actual.append((key,0))
        elif value is not None and value!='null':actual.append((key,value))
    views={}
    for s in STREAMS:
        recipe=recipes[s]
        if type(recipe) not in (list,tuple):raise ValueError('ordered caller filter recipe')
        normalized=[]
        frame=source.clone()
        for step in recipe:
            if type(step) not in (list,tuple) or len(step)!=2 or step[0] not in ('date1','date2','city','country','distance','ms','technique','place1','place2','name','season1','season2','nation','race1','race2','relay'):
                raise ValueError('original non-loading filter calls only; no sex reload')
            key,value=step
            normalized.append((key,value));frame=handle_value(key,value,frame)
        if s==stream and normalized!=actual:raise ValueError('current recipe differs from actual parent filter invocations')
        views[s]=_metadata(frame)
    if views[stream]!=_metadata(current):raise ValueError('current postfilter source/order parity')
    result=historical_view_census(views,sex=data['sex'],**authority)
    result['receipt'].update(applied=False,default_K_unchanged=True,receipt_only=True,
        filter_recipes={s:[list(x) for x in recipes[s]] for s in STREAMS},
        selector_transfer='UNVALIDATED: actual historical filters differ from incremental helper at 0/N-A',
        K_application_allowed=False)
    request['emit'](result)


def incremental_receipt(history,candidates,sex,season,request,stream_includes):
    authority=_request(request)
    # Dates identify the query only; candidate metadata NEVER contributes counts.
    if not candidates:
        request['emit']({'seasons':(), 'receipt':dict(status='UNSUPPORTED_NO_EVENT_QUERY_DAY',
            applied=False,receipt_only=True,K_application_allowed=False,default_K_unchanged=True,
            candidate_rows_consumed=0,authority=authority)})
        return
    days=[r['date'] for r in candidates]
    if any(type(d) is not str for d in days):raise ValueError('typed actual candidate day')
    # Normal mapped-results dates are canonical ISO; validate EVERY day, no
    # lexical selection from mixed encodings or fallback clock.
    from datetime import date
    if any(date.fromisoformat(d).isoformat()!=d for d in days):raise ValueError('canonical query dates')
    query=min(days)
    # Project loaded history to metadata, retaining only literal synthetic marker
    # for Offseason; no model/rating values traverse the adapter.
    rows=[{'Event':'Offseason'} if r.get('Event')=='Offseason' else
          {k:r[k] for k in (*META,'City','MS') if k in META or k in r} for r in history]
    result=incremental_prior_census(rows,sex=sex,target_season=season,query_day=query,
        stream_includes=stream_includes,**authority)
    result['receipt'].update(applied=False,default_K_unchanged=True,receipt_only=True,
        selector_transfer='UNVALIDATED: 0/N-A admitted Classic/Distance_C by this helper',
        K_application_allowed=False)
    request['emit'](result)


def bind_existing_container(requests,sex,container_sha256):
    """Parent uses its EXISTING before-load chrono file hash; no new IO/hash."""
    if type(requests) is not dict or set(requests)!={'L','M'}:
        raise ValueError('explicit separate L/M caller receipt requests required')
    request=requests[sex]
    if type(request) is not dict or set(request)!={'horizon','selector_sha256','emit'}:
        raise ValueError('container identity supplied only by parent existing materialization')
    return dict(request,container_sha256=container_sha256)
