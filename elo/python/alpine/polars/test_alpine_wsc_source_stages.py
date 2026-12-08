import unittest
from pathlib import Path
from types import SimpleNamespace
from bs4 import BeautifulSoup
from alpine_two_run_results import parse_two_run_results, BackfillError

FIXTURES=Path(__file__).with_name('tests')/'fixtures'
def body(rid):return (FIXTURES/f'WSC-{rid}-main-source.html').read_bytes()
def gap(rid):
    sex,day,discipline={'122894':('L','2025-02-13','Giant Slalom'),'122897':('M','2025-02-14','Giant Slalom'),'122900':('M','2025-02-16','Slalom')}[rid]
    return SimpleNamespace(sex=sex,date=day,distance=discipline,city='Saalbach',country='Austria',season=2025,race=1,
                           results_url='https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid='+rid)
def mutate(rid,callback):
    s=BeautifulSoup(body(rid),'html.parser');callback(s);return str(s).encode()

class WSCStages(unittest.TestCase):
    def test_actual_three_main_fields_and_separate_provenance(self):
        for rid,n,finished,qual in [('122894',109,48,0),('122897',100,49,81),('122900',100,44,88)]:
            with self.subTest(rid=rid):
                d=parse_two_run_results(body(rid),gap(rid));self.assertEqual(len(d['observations']),n)
                self.assertEqual(len(d['classified_performance']),finished)
                self.assertEqual(len(d['source_stage_provenance']['qualification_rows']),qual)
                self.assertEqual(len(d['rating_inputs']),n-d['status_counts'].get('DNS1',0))
                self.assertTrue(all(r['official_place']=='' for r in d['observations'] if r['result_status']!='FINISHED'))
                main={r['fis_competitor_id'] for r in d['observations']}
                excluded=d['source_stage_provenance']['qualification_rows']
                self.assertTrue(main.isdisjoint({r['fis_competitor_id'] for r in excluded}))
                self.assertTrue(all(not r['rating_event_or_identity_admission_authorized'] for r in excluded))
                if qual:
                    self.assertEqual({r['event']['source_event_id'] for r in excluded},{'122895' if rid=='122897' else '122899'})
    def test_headerless_sibling_cannot_steal_main_rows(self):
        from bs4 import BeautifulSoup
        for main,qualification in [('Did not finish 1st run','Did not finish 1st run in qualification race'),
                                   ('Did not start 1st run','Did not start 1st run in qualification race')]:
            s=BeautifulSoup(body('122897'),'html.parser')
            header=next(h for h in s.select('.table__head') if h.get_text(' ',strip=True)==main)
            row=next(r for r in s.select('a.table-row') if r.find_previous(class_='table__head') is header)
            target=next(h for h in s.select('.table__head') if h.get_text(' ',strip=True)==qualification).find_parent(class_='table')
            sibling=s.new_tag('div',attrs={'class':'table'});sibling.append(row.extract());target.insert_after(sibling)
            with self.subTest(main=main),self.assertRaises(BackfillError):
                parse_two_run_results(str(s).encode(),gap('122897'))

    def test_missing_displaced_or_nested_group_headers_rejected(self):
        for mode in ['missing','displaced','nested']:
            s=BeautifulSoup(body('122897'),'html.parser')
            header=next(h for h in s.select('.table__head') if h.get_text(' ',strip=True)=='Did not finish 1st run in qualification race')
            if mode=='missing':header.decompose()
            elif mode=='displaced':header.find_parent('section').insert_before(header.extract())
            else:
                wrapper=s.new_tag('div');header.wrap(wrapper)
            with self.subTest(mode=mode),self.assertRaises(BackfillError):
                parse_two_run_results(str(s).encode(),gap('122897'))

    def test_main_ranked_dnq_is_not_official_place_or_final_total(self):
        d=parse_two_run_results(body('122894'),gap('122894'));dnq=[r for r in d['observations'] if r['result_status']=='DNQ']
        self.assertEqual(len(dnq),18)
        self.assertTrue(all(r['official_place']=='' and r['total_time']=='' and r['run1_time'] for r in dnq))
        second=[r['elo_order'] for r in d['observations'] if r['result_status'] in ('DNF2','DNS2','DSQ2')]
        self.assertGreater(min(r['elo_order'] for r in dnq),max(second))
    def test_qualification_binding_is_exact_prior_day_sex_discipline_and_category(self):
        for change in [lambda o:o.__setitem__('value','122897'),lambda o:o.string.replace_with("12.02.2025 - Men's Giant Slalom Qualification | FQUA"),lambda o:o.string.replace_with("13.02.2025 - Women's Giant Slalom Qualification | FQUA"),lambda o:o.string.replace_with("13.02.2025 - Men's Slalom Qualification | FQUA"),lambda o:o.string.replace_with("13.02.2025 - Men's Giant Slalom Qualification | WSC")]:
            def edit(s):change(s.select_one('option[value="122895"]'))
            with self.subTest(change=change),self.assertRaises(BackfillError):parse_two_run_results(mutate('122897',edit),gap('122897'))
    def test_duplicate_qualification_binding_or_unknown_stage_rejected(self):
        def duplicate(s):
            import copy
            o=s.select_one('option[value="122895"]');o.parent.append(copy.copy(o))
        def unknown(s):
            h=next(h for h in s.select('.table__head') if h.get_text(' ',strip=True)=='Did not qualify for final race');h.string='Unknown qualification stage'
        for edit in (duplicate,unknown):
            with self.assertRaises(BackfillError):parse_two_run_results(mutate('122897',edit),gap('122897'))
    def test_qualification_and_main_timing_corruption_rejected(self):
        def edit_source(s,header,cell,value):
            h=next(h for h in s.select('.table__head') if h.get_text(' ',strip=True)==header)
            row=next(r for r in s.select('a.table-row') if r.find_previous(class_='table__head') is h)
            row.select_one('.g-row.justify-sb').find_all('div',recursive=False)[cell].string=value
        changes=[('Did not qualify for final race',8,'9:59.99'),('Did not finish 2nd run in qualification race',7,'1:00.00'),('Did not qualify for 2nd run',8,'9:59.99'),('Did not qualify for 2nd run',7,'1:00.00'),('Did not qualify for 2nd run',0,'1'),('Did not finish 1st run',0,'1')]
        for header,cell,value in changes:
            with self.subTest(header=header,cell=cell),self.assertRaises(BackfillError):parse_two_run_results(mutate('122897',lambda s:edit_source(s,header,cell,value)),gap('122897'))
    def test_wrong_selected_event_and_foreign_native_identity_rejected(self):
        def event(s):s.select_one('select#raceid option[selected]')['value']='999999'
        def identity(s):s.select_one('a.table-row')['href']='https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=CC&competitorid=1'
        for edit in (event,identity):
            with self.assertRaises(BackfillError):parse_two_run_results(mutate('122897',edit),gap('122897'))
    def test_qualification_stage_cannot_be_inserted_in_main_classification(self):
        def edit(s):
            header=next(h for h in s.select('.table__head') if h.get_text(' ',strip=True)=='Did not qualify for final race')
            row=next(r for r in s.select('a.table-row') if r.find_previous(class_='table__head') is header)
            container=s.select_one('#events-info-results');container.append(header.extract());container.append(row.extract())
        with self.assertRaises(BackfillError):parse_two_run_results(mutate('122897',edit),gap('122897'))

if __name__=='__main__':unittest.main()
