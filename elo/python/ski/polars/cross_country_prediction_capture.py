"""Bounded fresh XC FIS/non-A and FLGR source capture, never a rating ledger.

Uses the reviewed FLGR candidate parser, not legacy fuzzy ID mutation or K=1
bridge replay. Canonical links require a separate reviewed crosswalk consumer.
"""
from __future__ import annotations
import argparse,csv,hashlib,io,json,re
from datetime import UTC,date,datetime
from pathlib import Path
from urllib.parse import parse_qs,urlparse
from urllib.request import Request,HTTPRedirectHandler,build_opener
from bs4 import BeautifulSoup
from cross_country_flgr_results import build_race_candidate,parse_source_url,parse_season_date,write_candidate
from cross_country_prediction_sources import A_TIER_FIS_CATEGORIES
from cross_country_results_backfill import parse_fis_page,parse_classified_results
from schedule_sources import calendar_sources

SCHEMA='nordicnumbers.xc-prediction-source-capture/v1'
FIELDS=('provider','source_event_id','source_athlete_id','source_competitor_id','source_code',
        'source_name','source_nation','sex','date','place','category','source_url','source_sha256','canonical_athlete_id')

class CaptureError(ValueError):pass
def digest(raw):return hashlib.sha256(raw).hexdigest()
def strict_json(raw):
    def pairs(items):
        result={}
        for k,v in items:
            if k in result:raise CaptureError('duplicate JSON key')
            result[k]=v
        return result
    return json.loads(raw,object_pairs_hook=pairs,parse_constant=lambda x:(_ for _ in ()).throw(CaptureError('nonfinite JSON')))
def fis_catalog_url(season):
    return calendar_sources(season,False)[0][0]
def flgr_index_url(season):return f'https://flgr-results.ru/results?season={season}'
def url_scope(provider,url,season,index=False):
    p=urlparse(url)
    if p.username or p.password or p.port or p.fragment or p.scheme!='https':raise CaptureError('URL authority/scheme')
    if index:
        if url!=(fis_catalog_url(season) if provider=='fis' else flgr_index_url(season)):raise CaptureError('index scope')
    elif provider=='flgr':
        if p.query:raise CaptureError('FLGR race query not permitted')
        parse_source_url(url)
    elif provider=='fis':
        q=parse_qs(p.query,keep_blank_values=True)
        if p.hostname!='www.fis-ski.com' or p.path!='/DB/general/results.html' or set(q)!={'sectorcode','raceid'} or q['sectorcode']!=['CC'] or len(q['raceid'])!=1 or not q['raceid'][0].isdigit():raise CaptureError('FIS race URL scope')
    else:raise CaptureError('unknown provider')

def non_a_catalog(raw):
    soup=BeautifulSoup(raw,'html.parser');selects=soup.select('select#categorycode')
    if len(selects)!=1:raise CaptureError('missing/ambiguous FIS category catalog')
    found={}
    for o in selects[0].select('option'):
        code=o.get('value','');label=o.get_text(' ',strip=True)
        if not code:continue
        if not re.fullmatch('[A-Z0-9]+',code) or not label or code in found:raise CaptureError('invalid/duplicate category')
        found[code]=label
    if not set(A_TIER_FIS_CATEGORIES)<=set(found):raise CaptureError('category catalog lacks A-tier exclusions')
    return {'all_provider_categories':found,'a_tier_excluded':sorted(A_TIER_FIS_CATEGORIES),
            'non_a_categories':{k:v for k,v in found.items() if k not in A_TIER_FIS_CATEGORIES}}

def flgr_index(raw,season):
    soup=BeautifulSoup(raw,'html.parser');found={}
    for row in soup.select('tr.ant-table-row'):
        cells=row.find_all('td',recursive=False)
        if len(cells)<6:continue
        for column,sex in [(4,'M'),(5,'L')]:
            for a in cells[column].find_all('a',href=True):
                if not a['href'].startswith('/results/'):continue
                url='https://flgr-results.ru'+a['href'];url_scope('flgr',url,season)
                item={'url':url,'sex':sex,'label':a.get_text(' ',strip=True),
                      'date_literal':cells[1].get_text(' ',strip=True),'meeting_literal':cells[2].get_text(' ',strip=True)}
                if url in found and found[url]!=item:raise CaptureError('ambiguous FLGR race/sex metadata')
                found[url]=item
    if not found:raise CaptureError('FLGR index has no race identities')
    return found

def flags(category,label):
    text=label.casefold()
    return {'roller':category.startswith('ROL') or 'лыжероллер' in text,
            'youth_or_junior_label':any(w in text for w in ('junior','children','youth','юниор','юнош','девуш','мальчик','девоч')),
            'team_label':any(w in text for w in ('team','relay','эстафет','командн')),
            'qualification_label':any(w in text for w in ('qualification','semi final','semifinal','квалиф','полуфинал'))}

def official_result_table(raw):
    """Select one own-header-qualified result table, including status sections."""
    soup=BeautifulSoup(raw,'html.parser');groups=soup.select('.result-group')
    if len(groups)!=1:raise CaptureError('missing/ambiguous official result container')
    group=groups[0];header=group.find_previous_sibling()
    if header is None or header.name!='header' or 'section__header' not in header.get('class',[]):raise CaptureError('result container lacks its own official header')
    headings=header.find_all(['h1','h2','h3'])
    if len(headings)!=1 or headings[0].get_text(' ',strip=True).casefold()!='official results':raise CaptureError('result container header is not official results')
    ranks=[]
    for head in group.select('.table__head'):
        if 'Rank' in head.get_text(' ',strip=True).split():
            table=head.find_parent('div',class_='table')
            if table is None or table.find_parent(class_='result-group') is not group:raise CaptureError('rank header table scope')
            ranks.append(table)
    if len(ranks)!=1:raise CaptureError('missing/duplicate official Rank table')
    table=ranks[0]
    for row in group.select('a.table-row'):
        if row.find_parent('div',class_='table') is not table:raise CaptureError('entrant row outside selected result table')
    if table.find_parent('div',class_='table') is not None:raise CaptureError('nested official result table')
    return str(table).encode('utf-8')

def fis_candidate(raw,request,catalog):
    page=parse_fis_page(raw);rid=parse_qs(urlparse(request['source_url']).query)['raceid'][0]
    match=re.fullmatch(r'(\d{2}\.\d{2}\.\d{4}) - (Men\x27s|Women\x27s) (.+?) \| ([A-Z0-9]+)',page.selected_race_label)
    if page.selected_race_id!=rid or not match:raise CaptureError('unbound FIS selected event/category')
    day=datetime.strptime(match[1],'%d.%m.%Y').date().isoformat();sex='M' if match[2]=="Men's" else 'L';category=match[4]
    if day!=request['date'] or sex!=request['sex']:raise CaptureError('FIS date/sex differs from manifest')
    if category not in catalog['all_provider_categories']:raise CaptureError('FIS category absent from provider catalog')
    if category in A_TIER_FIS_CATEGORIES:return {'status':'excluded_a_tier','category':category,'observations':[]}
    if request.get('category') and request['category']!=category:raise CaptureError('FIS category differs from manifest')
    f=flags(category,match[3]);base={'category':category,'category_label':catalog['non_a_categories'][category],**f}
    if f['team_label']:return {**base,'status':'candidate_only_unsupported_team_identity','observations':[]}
    if 'official results' not in page.headings or not page.has_rank_header:raise CaptureError('FIS page is not official ranked results')
    if any('start list' in h or 'startlist' in h for h in page.headings):raise CaptureError('FIS page is a startlist')
    scoped=official_result_table(raw)
    for r in parse_fis_page(scoped).rows:
        href=r.get('href','')
        if not href:continue
        u=urlparse(href);q=parse_qs(u.query,keep_blank_values=True)
        if u.scheme!='https' or u.hostname!='www.fis-ski.com' or u.path!='/DB/general/athlete-biography.html' or q.get('sectorcode') not in (['CC'],['Cc'],['cC'],['cc']) or len(q.get('competitorid',[]))!=1 or not q['competitorid'][0].isdigit():raise CaptureError('foreign/ambiguous FIS athlete identity')
    rows=parse_classified_results(scoped,minimum_results=2)
    codes=[r['fis_code'] for r in rows if r['fis_code']]
    if len(codes)!=len(set(codes)):raise CaptureError('duplicate FIS athlete code in event')
    return {**base,'status':'captured_source_candidate_only','observations':[
        {'provider':'fis','source_event_id':'fis:cc:'+rid,'source_athlete_id':'fis:cc:competitor:'+r['fis_competitor_id'],
         'source_competitor_id':r['fis_competitor_id'],'source_code':r['fis_code'],'source_name':r['name'],'source_nation':r['nation'],
         'sex':sex,'date':day,'place':r['place'],'category':category,'canonical_athlete_id':None} for r in rows]}

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None
def fetch_page(url,max_bytes,timeout):
    with build_opener(NoRedirect).open(Request(url,headers={'User-Agent':'NordicNumbers-XC-Capture/1.0','Accept-Encoding':'identity'}),timeout=timeout) as r:
        if r.status!=200 or r.geturl()!=url or r.headers.get_content_type()!='text/html' or r.headers.get('Content-Encoding','identity')!='identity':raise CaptureError('HTTP status/redirect/media/encoding')
        body=r.read(max_bytes+1)
        return body,{'url':r.geturl(),'status':r.status,'headers':dict(r.headers.items()),'content_type':r.headers.get_content_type()}

def capture(*,manifest_path,manifest_sha256,output_dir,fetcher=None):
    raw=manifest_path.read_bytes()
    if digest(raw)!=manifest_sha256:raise CaptureError('manifest hash differs')
    m=strict_json(raw)
    if set(m)!={'schema_version','season','from_date','as_of','providers','races','bounds'} or m['schema_version']!=SCHEMA:raise CaptureError('manifest schema')
    season=m['season'];start=date.fromisoformat(m['from_date']);asof=date.fromisoformat(m['as_of'])
    if type(season) is not int or not 2000<=season<=2100 or start>asof:raise CaptureError('season/asof scope')
    providers=m['providers']
    if not providers or len(set(providers))!=len(providers) or not set(providers)<={'fis','flgr'}:raise CaptureError('provider set')
    bounds=m['bounds'];ceilings={'max_requests':16,'max_response_bytes':2000000,'max_total_bytes':16000000,'timeout_seconds':30}
    if set(bounds)!=set(ceilings) or any(type(bounds[k]) is not int or not 0<bounds[k]<=v for k,v in ceilings.items()):raise CaptureError('capture bounds')
    output=output_dir.expanduser().absolute();repo=Path(__file__).resolve().parents[4]
    if any(a.is_symlink() for a in (output,*output.parents)) or repo==output.resolve() or repo in output.resolve().parents or (output.exists() and any(output.iterdir())):raise CaptureError('isolated fresh nonrepository output required')
    seen=set();native_events=set()
    for r in m['races']:
        if not {'provider','source_url','date','sex'}<=set(r) or set(r)-{'provider','source_url','date','sex','category'} or r['provider'] not in providers or r['sex'] not in ('M','L') or not start<=date.fromisoformat(r['date'])<=asof:raise CaptureError('race manifest scope')
        raced=date.fromisoformat(r['date'])
        if raced.year+int(raced.month>=7)!=season:raise CaptureError('race outside declared season')
        url_scope(r['provider'],r['source_url'],season)
        if r['provider']=='fis':native=('fis',parse_qs(urlparse(r['source_url']).query)['raceid'][0])
        else:
            identity=parse_source_url(r['source_url']);native=('flgr',identity.event_id)
        if native in native_events:raise CaptureError('duplicate provider-native event')
        native_events.add(native)
        if r['source_url'] in seen:raise CaptureError('duplicate race URL')
        seen.add(r['source_url'])
    if len(providers)+len(seen)>bounds['max_requests']:raise CaptureError('request manifest exceeds cap')
    output.mkdir(parents=True,exist_ok=True);pages=[];attempts=[];total=0;catalog=None;index={};reports=[];observations=[]
    def save(name,value):
        with (output/name).open('x') as f:json.dump(value,f,ensure_ascii=False,indent=2,sort_keys=True);f.write('\n')
    def get(url,provider):
        nonlocal total
        if len(attempts)>=bounds['max_requests']:raise CaptureError('request cap')
        attempts.append({'provider':provider,'url':url,'started_at':datetime.now(UTC).isoformat()})
        body,meta=(fetcher(url) if fetcher else fetch_page(url,bounds['max_response_bytes'],bounds['timeout_seconds']))
        if not body or len(body)>bounds['max_response_bytes'] or total+len(body)>bounds['max_total_bytes']:raise CaptureError('response bytes cap')
        if meta.get('status')!=200 or meta.get('url')!=url:raise CaptureError('consumed HTTP provenance differs')
        total+=len(body);path='raw-'+digest(url.encode())+'.html'
        with (output/path).open('xb') as f:f.write(body)
        pages.append({'provider':provider,'url':url,'file':path,'bytes':len(body),'sha256':digest(body),
                      'retrieved_at':datetime.now(UTC).isoformat(),'response':meta});return body
    try:
        for provider in providers:
            url=fis_catalog_url(season) if provider=='fis' else flgr_index_url(season);url_scope(provider,url,season,index=True)
            body=get(url,provider)
            if provider=='fis':catalog=non_a_catalog(body);save('fis-category-catalog.json',catalog)
            else:index=flgr_index(body,season);save('flgr-discovered-races.json',list(index.values()))
        for r in m['races']:
            if r['provider']=='flgr' and (r['source_url'] not in index or index[r['source_url']]['sex']!=r['sex']):raise CaptureError('FLGR URL/sex lacks source-index binding')
            body=get(r['source_url'],r['provider']);source_hash=digest(body)
            if r['provider']=='fis':result=fis_candidate(body,r,catalog)
            else:
                soup=BeautifulSoup(body,'html.parser');title=soup.title.get_text(' ',strip=True) if soup.title else ''
                dt=soup.select_one('.race-info__date') or next((n for n in soup.select('.page__specifications-item') if re.search(r'\d{1,2}\.\d{1,2}',n.get_text())),None)
                if dt is None or parse_season_date(dt.get_text(' ',strip=True),season).isoformat()!=r['date']:raise CaptureError('FLGR date differs from manifest')
                f=flags('FLGR',title)
                declared_sex={s for token,s in [('мужчин','M'),('юноши','M'),('юниоры','M'),('женщин','L'),('девушки','L'),('юниорки','L')] if token in title.casefold()}
                if declared_sex and declared_sex!={r['sex']}:raise CaptureError('FLGR body/index sex conflict')
                if any(f[k] for k in ('roller','team_label','qualification_label')) or date.fromisoformat(r['date']).month in (6,7,8,9):
                    result={'status':'candidate_only_outside_existing_individual_snow_parser','category':'FLGR',**f,'observations':[]}
                else:
                    candidate=build_race_candidate(body,source_url=r['source_url'],season=season,sex=r['sex'],as_of=asof,retrieved_at=datetime.now(UTC))
                    write_candidate(candidate,output/('candidate-'+candidate['event_id'].replace(':','-')))
                    result={'status':'captured_source_candidate_only','category':'FLGR',**f,'observations':[
                        {'provider':'flgr','source_event_id':candidate['event_id'],'source_athlete_id':a['athlete_id'],'source_competitor_id':a['source_competitor_id'],
                         'source_code':None,'source_name':a['source_name'],'source_nation':None,'sex':r['sex'],'date':r['date'],'place':a['place'],
                         'category':'FLGR','canonical_athlete_id':None} for a in candidate['results']]}
            for row in result.pop('observations'):
                row.update(source_url=r['source_url'],source_sha256=source_hash);observations.append(row)
            reports.append({**r,**result,'source_sha256':source_hash})
        text=io.StringIO(newline='');writer=csv.DictWriter(text,fieldnames=FIELDS,lineterminator='\n');writer.writeheader();writer.writerows(observations)
        with (output/'source-observations.csv').open('x') as f:f.write(text.getvalue())
        report={'schema_version':SCHEMA,'status':'captured_evidence_not_numeric_ledger','as_of':m['as_of'],'from_date':m['from_date'],'season':season,
                'capture_mode':'explicit_race_manifest' if m['races'] else 'discovery_only',
                'manifest_sha256':manifest_sha256,'pages':pages,'attempts':attempts,'races':reports,'source_rows':len(observations),'bytes_consumed':total,
                'source_observations_sha256':digest(text.getvalue().encode()),'numeric_prediction_ledger':None,'canonical_mapping_applied':False,
                'reviewed_crosswalk_required_for_FLGR_FIS_link':True,'legacy_fuzzy_mapper_invoked':False,'legacy_flgr_K1_replay_invoked':False,
                'category_coverage':'all non-A categories in consumed FIS:CC catalog; race capture is ONLY explicit bounded manifest, not a full-season completeness claim',
                'accepted_history_modified':False,'publication_eligible':False,'prediction_only_source':True,'retry_count':0}
        save('report.json',report);return report
    except Exception as exc:
        save('failure.json',{'status':'failed_no_retry','error':str(exc),'pages':pages,'attempts':attempts,'bytes_consumed':total,'accepted_history_modified':False});raise

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--manifest',type=Path,required=True);p.add_argument('--manifest-sha256',required=True);p.add_argument('--output-dir',type=Path,required=True);p.add_argument('--allow-network',action='store_true');a=p.parse_args()
    if not a.allow_network:p.error('fresh capture requires explicit --allow-network')
    print(json.dumps(capture(manifest_path=a.manifest,manifest_sha256=a.manifest_sha256,output_dir=a.output_dir),sort_keys=True))
if __name__=='__main__':main()
