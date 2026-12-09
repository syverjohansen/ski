import copy,csv,hashlib,json,tempfile,unittest,subprocess,sys
from pathlib import Path
from cross_country_prediction_capture import capture,CaptureError,SCHEMA,fis_catalog_url,flgr_index_url,non_a_catalog,fis_candidate,official_result_table

FIS='https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=1'
FLGR='https://flgr-results.ru/results/7/1'
def catalog():return b'<select id="categorycode">'+b''.join(f'<option value="{c}">{c}</option>'.encode() for c in ['WC','SWC','WSC','OWG','FIS','CIT','MAS','ML','WLC','NC','ROLWC','CHI','NEWCC'])+b'</select>'
def index(sex='M'):
    cells=['x','23.11.2026','Meeting','x',f'<a href="/results/7/1">10 км св Мужчины</a>' if sex=='M' else '',f'<a href="/results/7/1">10 км св Женщины</a>' if sex=='L' else '']
    return ('<table><tr class="ant-table-row">'+''.join('<td>'+c+'</td>' for c in cells)+'</tr></table>').encode()
def fis(category='CIT',sector='cc'):
    rows=''.join(f'<a class="table-row" href="https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode={sector}&amp;competitorid={i}"><div class="justify-right pr-1 bold">{i}</div><div class="justify-right gray pr-1">{100+i}</div><div class="justify-left bold">Athlete {i}</div><span class="country__name-short">NOR</span></a>' for i in [1,2])
    return (f'<select><option value="1" selected>23.11.2026 - Men\'s 10 km Classic | {category}</option></select><section><div><header class="section__header"><h3>Official Results</h3></header><div class="section__body result-group result-group-single"><div class="table"><div class="table__head">Rank</div>'+rows+'</div></div></div></section>').encode()
def flgr(title='10 км св Мужчины'):
    return (f'<title>{title}</title><div class="race-info__date">23.11.2026</div><div class="race-info__place">Town</div><table>'+''.join(f'<tr class="ant-table-row"><td>{i}</td><td><a href="/athletes/{i}">Provider Athlete {i}</a></td><td>2000</td></tr>' for i in [1,2])+'</table>').encode()
def manifest():return {'schema_version':SCHEMA,'season':2027,'from_date':'2026-11-20','as_of':'2026-11-23','providers':['fis','flgr'],'races':[{'provider':'fis','source_url':FIS,'date':'2026-11-23','sex':'M','category':'CIT'},{'provider':'flgr','source_url':FLGR,'date':'2026-11-23','sex':'M'}],'bounds':{'max_requests':4,'max_response_bytes':2000000,'max_total_bytes':8000000,'timeout_seconds':30}}

class CaptureTests(unittest.TestCase):
    def run_capture(self,root,m=None,sources=None):
        root=root.resolve();m=manifest() if m is None else m;f=root/'manifest.json';f.write_text(json.dumps(m));b=f.read_bytes();calls=[]
        sources=sources or {fis_catalog_url(2027):catalog(),flgr_index_url(2027):index(),FIS:fis(),FLGR:flgr()}
        def fetch(url):
            calls.append(url);value=sources[url]
            if isinstance(value,Exception):raise value
            return value,{'url':url,'status':200,'headers':{},'content_type':'text/html','transport':'fictional'}
        return capture(manifest_path=f,manifest_sha256=hashlib.sha256(b).hexdigest(),output_dir=root/'out',fetcher=fetch),calls
    def test_capture_retains_namespace_names_unknown_nation_and_no_alias_or_replay(self):
        with tempfile.TemporaryDirectory() as t:
            root=Path(t);protected=root/'accepted.csv';protected.write_text('unchanged');r,calls=self.run_capture(root)
            self.assertEqual(len(calls),4);self.assertEqual(r['source_rows'],4);self.assertIsNone(r['numeric_prediction_ledger'])
            with (root/'out/source-observations.csv').open() as stream:rows=list(csv.DictReader(stream))
            self.assertEqual(len({r['source_athlete_id'] for r in rows}),4)
            self.assertEqual({r['source_event_id'] for r in rows},{'fis:cc:1','flgr:7:1'})
            self.assertTrue(all(not r['canonical_athlete_id'] for r in rows));self.assertTrue(all(not r['source_nation'] for r in rows if r['provider']=='flgr'))
            self.assertFalse(r['canonical_mapping_applied']);self.assertFalse(r['legacy_fuzzy_mapper_invoked']);self.assertFalse(r['legacy_flgr_K1_replay_invoked']);self.assertEqual(protected.read_text(),'unchanged')
            self.assertTrue((root/'out/candidate-flgr-7-1/flgr-candidate.json').is_file())
    def test_all_non_a_catalog_includes_previously_excluded_and_new_provider_codes(self):
        d=non_a_catalog(catalog());self.assertTrue({'CIT','MAS','ML','WLC','NC','ROLWC','CHI','NEWCC'}<=set(d['non_a_categories']))
        self.assertFalse(set(d['a_tier_excluded'])&set(d['non_a_categories']))
    def test_unlisted_a_tier_is_never_prediction_source_even_outside_schedule(self):
        with tempfile.TemporaryDirectory() as t:
            sources={fis_catalog_url(2027):catalog(),flgr_index_url(2027):index(),FIS:fis('WC'),FLGR:flgr()};r,_=self.run_capture(Path(t),sources=sources)
            self.assertEqual(r['races'][0]['status'],'excluded_a_tier');self.assertEqual(r['source_rows'],2)
    def test_flgr_roller_and_youth_are_explicit_candidate_only(self):
        with tempfile.TemporaryDirectory() as t:
            r,_=self.run_capture(Path(t),sources={fis_catalog_url(2027):catalog(),flgr_index_url(2027):index(),FIS:fis(),FLGR:flgr('Лыжероллеры 10 км св Юноши')})
            self.assertEqual(r['source_rows'],2);self.assertTrue(r['races'][1]['roller']);self.assertTrue(r['races'][1]['youth_or_junior_label']);self.assertIn('candidate_only',r['races'][1]['status'])
    def test_source_scope_and_identity_corruption_fail_and_preserve_capture(self):
        for kind in ['foreign','sex','date','category','empty']:
            with self.subTest(kind=kind),tempfile.TemporaryDirectory() as t:
                sources={fis_catalog_url(2027):catalog(),flgr_index_url(2027):index(),FIS:fis(),FLGR:flgr()}
                if kind=='foreign':sources[FIS]=fis(sector='AL')
                if kind=='sex':sources[flgr_index_url(2027)]=index('L')
                if kind=='date':sources[FLGR]=flgr().replace(b'23.11.2026',b'24.11.2026')
                if kind=='category':sources[FIS]=fis('OTHER')
                if kind=='empty':sources[FIS]=b''
                with self.assertRaises(ValueError):self.run_capture(Path(t),sources=sources)
                self.assertTrue((Path(t)/'out/failure.json').exists())
    def test_budgets_immutable_manifest_duplicate_event_and_no_overwrite(self):
        for edit in [lambda m:m['bounds'].update(max_requests=True),lambda m:m['bounds'].update(max_requests=3),lambda m:m['races'].append(copy.deepcopy(m['races'][0])),lambda m:m['races'][0].update(source_url='https://evil.example/results')]:
            with tempfile.TemporaryDirectory() as t,self.assertRaises(ValueError):
                m=manifest();edit(m);self.run_capture(Path(t),m)
        with tempfile.TemporaryDirectory() as t:
            root=Path(t);self.run_capture(root)
            with self.assertRaises(ValueError):self.run_capture(root)
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/'m.json';p.write_text(json.dumps(manifest()))
            with self.assertRaises(CaptureError):capture(manifest_path=p,manifest_sha256='0'*64,output_dir=Path(t)/'out')
    def test_failed_transport_once_no_retry_and_raw_receipts_survive(self):
        with tempfile.TemporaryDirectory() as t:
            sources={fis_catalog_url(2027):catalog(),flgr_index_url(2027):RuntimeError('transport failure')}
            with self.assertRaises(RuntimeError):self.run_capture(Path(t),sources=sources)
            failure=json.loads((Path(t)/'out/failure.json').read_text());self.assertEqual(len(failure['attempts']),2);self.assertEqual(len(failure['pages']),1)
            self.assertTrue((Path(t)/'out'/failure['pages'][0]['file']).exists())
    def test_bounded_catalog_url_keeps_wc_filter_without_restricting_dropdown(self):
        from urllib.parse import parse_qs,urlparse
        query=parse_qs(urlparse(fis_catalog_url(2027)).query,keep_blank_values=True)
        self.assertEqual(query['categorycode'],['WC'])
        self.assertEqual(query['sectorcode'],['CC'])
        self.assertEqual(query['seasoncode'],['2027'])
        codes=['WC','SWC','WSC','OWG','CIT','MAS','ML','WLC']+['B'+str(i) for i in range(49)]
        self.assertEqual(len(codes),57)
        body=('<select id="categorycode">'+''.join('<option value="'+c+'">'+c+'</option>' for c in codes)+'</select>').encode()
        parsed=non_a_catalog(body)
        self.assertEqual(set(parsed['all_provider_categories']),set(codes))
        self.assertEqual(set(parsed['non_a_categories']),set(codes)-{'WC','SWC','WSC','OWG'})
        self.assertEqual(len(parsed['non_a_categories']),53)
        self.assertTrue({'CIT','MAS','ML','WLC'}<=set(parsed['non_a_categories']))

    def test_retained_thin_official_container_excludes_course_metadata_only(self):
        raw=(Path(__file__).parent/'testdata/xc-52704-result-container.html').read_bytes()
        req={'source_url':'https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=52704','date':'2026-12-05','sex':'M'}
        result=fis_candidate(raw,req,non_a_catalog(catalog()))
        self.assertEqual(len(result['observations']),2)
        from cross_country_results_backfill import parse_fis_page
        scoped=parse_fis_page(official_result_table(raw));self.assertEqual(len(scoped.rows),4)
        self.assertEqual(sum(r.get('place','').isdigit() for r in scoped.rows),2)
    def test_hostile_links_inside_official_entrant_scope_reject(self):
        from bs4 import BeautifulSoup
        raw=(Path(__file__).parent/'testdata/xc-52704-result-container.html').read_bytes()
        req={'source_url':'https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=52704','date':'2026-12-05','sex':'M'}
        for attack in ('homologation','foreign','secondtable'):
            with self.subTest(attack=attack):
                soup=BeautifulSoup(raw,'html.parser');group=soup.select_one('.result-group');table=group.find('div',class_='table')
                if attack=='homologation':table.append(soup.select_one('.section_more-info a.table-row').extract())
                elif attack=='foreign':table.select_one('a.table-row')['href']='https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid=1'
                else:
                    extra=soup.new_tag('div',attrs={'class':'table'});extra.append(table.select_one('a.table-row').extract());group.append(extra)
                with self.assertRaises(ValueError):fis_candidate(str(soup).encode(),req,non_a_catalog(catalog()))
    def test_missing_duplicate_or_unbound_official_containers_reject(self):
        from bs4 import BeautifulSoup
        raw=(Path(__file__).parent/'testdata/xc-52704-result-container.html').read_bytes()
        for attack in ('missing','duplicate','rankmissing','rankduplicate','headerdisplaced','wrongheader'):
            with self.subTest(attack=attack):
                soup=BeautifulSoup(raw,'html.parser');group=soup.select_one('.result-group');head=group.find_previous_sibling();rank=group.select_one('.table__head')
                if attack=='missing':group.decompose()
                elif attack=='duplicate':soup.append(BeautifulSoup(str(group),'html.parser'))
                elif attack=='rankmissing':rank.decompose()
                elif attack=='rankduplicate':rank.insert_after(BeautifulSoup(str(rank),'html.parser'))
                elif attack=='headerdisplaced':group.insert_before(soup.new_tag('div'))
                else:head.h3.string='Start List'
                with self.assertRaises(ValueError):official_result_table(str(soup).encode())

    def test_two_index_discovery_has_no_implicit_result_fetch(self):
        with tempfile.TemporaryDirectory() as t:
            m=manifest();m['races']=[];m['bounds']['max_requests']=2;r,calls=self.run_capture(Path(t),m)
            self.assertEqual(len(calls),2);self.assertEqual(r['capture_mode'],'discovery_only');self.assertEqual(r['source_rows'],0)
    def test_duplicate_native_url_spelling_and_response_cap_reject(self):
        with tempfile.TemporaryDirectory() as t:
            m=manifest();m['bounds']['max_requests']=5;r=copy.copy(m['races'][1]);r['source_url']+='/' ;m['races'].append(r)
            with self.assertRaisesRegex(CaptureError,'provider-native'):self.run_capture(Path(t),m)
        with tempfile.TemporaryDirectory() as t:
            sources={fis_catalog_url(2027):b'x'*2000001}
            with self.assertRaisesRegex(CaptureError,'bytes cap'):self.run_capture(Path(t),sources=sources)
    def test_cli_default_refuses_network_before_read_or_write(self):
        with tempfile.TemporaryDirectory() as t:
            result=subprocess.run([sys.executable,'-B',str(Path(__file__).with_name('cross_country_prediction_capture.py')),'--manifest',str(Path(t)/'absent.json'),'--manifest-sha256','0'*64,'--output-dir',str(Path(t)/'out')],capture_output=True,text=True)
            self.assertEqual(result.returncode,2);self.assertIn('--allow-network',result.stderr);self.assertFalse((Path(t)/'out').exists())

if __name__=='__main__':unittest.main()
