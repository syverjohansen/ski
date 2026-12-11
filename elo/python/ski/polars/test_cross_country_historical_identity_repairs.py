"""Reviewed historical attribution scope and actual scraper ordering, offline."""
import ast
import asyncio
import logging
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List
import unittest
from unittest.mock import Mock
from bs4 import BeautifulSoup
from cross_country_historical_identity_repairs import HistoricalIdentityRepairError, repair_firstski_race, LAHTI_2005_PLACES

P = Path(__file__).parent

class HistoricalIdentityRepairsTests(unittest.TestCase):
    def table(self, day='20070121'):
        return [day, 'Rybinsk', 'Russia', 'World Cup', 'Sprint', 0, 'F', 2007, 66]

    def row(self, actor='199', place=33):
        return {'ID': actor, 'Place': place, 'Skier': 'Tatjana Kuznetsova', 'Nation': 'Russia'}

    def test_two_reviewed_rows_and_idempotence(self):
        for day, place in [('20070121',33),('20071216',44)]:
            source=[self.row(place=place)]
            fixed=repair_firstski_race(source,self.table(day),'L')
            self.assertEqual(fixed[0]['ID'],'5403')
            self.assertEqual(source[0]['ID'],'199')
            self.assertEqual(repair_firstski_race(fixed,self.table(day),'L'),fixed)

    def test_distinct_2009_people_are_not_aliased(self):
        source=[self.row('199',26),self.row('5403',42)]
        self.assertEqual(repair_firstski_race(source,self.table('20090131'),'L'),source)

    def test_name_is_not_an_identity_key(self):
        source=[self.row('6000',33)]
        self.assertEqual(repair_firstski_race(source,self.table(),'L'),source)
        self.assertEqual(repair_firstski_race([self.row()],self.table(),'M')[0]['ID'],'199')

    def test_changed_scope_or_place_rejected(self):
        for column,value in [(1,'Lahti'),(3,'FIS'),(4,'10'),(5,1),(6,'C')]:
            table=self.table();table[column]=value
            with self.subTest(column=column),self.assertRaises(HistoricalIdentityRepairError):
                repair_firstski_race([self.row()],table,'L')
        with self.assertRaises(HistoricalIdentityRepairError):
            repair_firstski_race([self.row(place=34)],self.table(),'L')

    def test_duplicate_person_after_correction_rejected(self):
        with self.assertRaises(HistoricalIdentityRepairError):
            repair_firstski_race([self.row(),self.row('5403')],self.table(),'L')

    def test_correction_after_birthday_lookup_rejected(self):
        row=self.row();row['Birthday']='1984-01-08'
        with self.assertRaises(HistoricalIdentityRepairError):
            repair_firstski_race([row],self.table(),'L')

    def test_actual_both_scraper_functions_fetch_target_metadata(self):
        html='''<table class="tablesorter sortTabell"><tr><th>Pos</th><th>Bib</th><th>Name</th><th>Born</th><th>Nation</th><th>WC</th></tr><tr><td>33</td><td>1</td><td><a href="athlete.php?id=199&amp;g=w" title="Tatjana Kuznetsova"><span>Tatjana Kuznetsova</span></a></td><td>1984</td><td>Russia</td><td>0</td></tr></table>'''
        class Session:
            def __init__(self,**kw): pass
            async def __aenter__(self): return self
            async def __aexit__(self,*exc): pass
        for filename in ['scrape.py','all_scrape.py']:
            with self.subTest(filename=filename):
                tree=ast.parse((P/filename).read_text())
                node=next(n for n in tree.body if isinstance(n,ast.AsyncFunctionDef) and n.name=='get_race_results_async')
                namespace=dict(List=List,Any=Any,Dict=Dict,BeautifulSoup=BeautifulSoup,fetch_with_retry=lambda u:html,
                    repair_firstski_race=repair_firstski_race,HistoricalIdentityRepairError=HistoricalIdentityRepairError,
                    ssl=SimpleNamespace(create_default_context=lambda:SimpleNamespace(),CERT_NONE=0),
                    aiohttp=SimpleNamespace(TCPConnector=lambda **kw:None,ClientSession=Session),logging=logging,
                    SKIER_INFO_CACHE={'birthdays':{}},get_race_data=lambda link:self.table())
                calls=[]
                async def birthdays(session,ids,sex):
                    calls.append((ids,sex));return {'5403':'target-source-birthday'}
                namespace['fetch_athlete_info_batch']=birthdays
                exec(compile(ast.Module(body=[node],type_ignores=[]),filename,'exec'),namespace)
                result=asyncio.run(namespace['get_race_results_async'](['fixture',2007,66],'L',self.table()))
                self.assertEqual(calls,[(['5403'],'L')])
                self.assertEqual(result[0]['ID'],'5403')
                self.assertEqual(result[0]['Birthday'],'target-source-birthday')
                with self.assertRaises(HistoricalIdentityRepairError):
                    asyncio.run(namespace['get_race_results_async'](['fixture',2007,66],'L',self.table('20071216')))

    def test_update_callers_pass_existing_race_context_and_propagate_guard(self):
        for filename in ['update_scrape.py','all_update_scrape.py']:
            tree=ast.parse((P/filename).read_text())
            calls=[n for n in ast.walk(tree) if isinstance(n,ast.Call) and isinstance(n.func,ast.Name) and n.func.id=='get_race_results']
            self.assertEqual(len(calls),1)
            self.assertEqual(ast.unparse(calls[0].args[2]),'table_data')
            self.assertTrue(any(isinstance(n,ast.ExceptHandler) and ast.unparse(n.type)=='HistoricalIdentityRepairError' and isinstance(n.body[0],ast.Raise) for n in ast.walk(tree) if isinstance(n,ast.ExceptHandler) and n.type))

class LahtiPlaceRepairsTests(unittest.TestCase):
    def table(self):return ['20050306','Lahti','Finland','World Cup','10',0,'F',2005,1]
    def rows(self):return [{'ID':actor,'Place':old,'Skier':'source-name','Nation':'source-nation'} for actor,old,new in LAHTI_2005_PLACES]
    def test_full_actual_roster_and_pairwise_invariance(self):
        source=self.rows();fixed=repair_firstski_race(source,self.table(),'L')
        self.assertEqual(sum(a['Place']!=b['Place'] for a,b in zip(source,fixed)),56)
        for a,c in zip(source,fixed):
            for b,d in zip(source,fixed):
                self.assertEqual((a['Place']>b['Place'])-(a['Place']<b['Place']),(c['Place']>d['Place'])-(c['Place']<d['Place']))
        self.assertEqual(repair_firstski_race(fixed,self.table(),'L'),fixed)
        self.assertEqual(source,self.rows())
    def test_roster_missing_duplicate_foreign_and_wrong_place_reject(self):
        for variant in ['missing','duplicate','foreign','place']:
            rows=self.rows()
            if variant=='missing':rows.pop()
            elif variant=='duplicate':rows[-1]['ID']=rows[0]['ID']
            elif variant=='foreign':rows[-1]['ID']='unapproved-person'
            else:rows[0]['Place']=999
            with self.subTest(variant=variant),self.assertRaises(HistoricalIdentityRepairError):repair_firstski_race(rows,self.table(),'L')
    def test_foreign_format_reject_and_other_race_unchanged(self):
        table=self.table();table[6]='C'
        with self.assertRaises(HistoricalIdentityRepairError):repair_firstski_race(self.rows(),table,'L')
        table[0]='20050307';self.assertEqual(repair_firstski_race(self.rows(),table,'L'),self.rows())

if __name__=='__main__': unittest.main()
