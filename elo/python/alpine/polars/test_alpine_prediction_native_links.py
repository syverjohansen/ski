"""Execute only source guards; no acquisition/history/model imports or calls."""
import ast
from pathlib import Path
import re
import unittest
from urllib.parse import parse_qs, urlparse

import pandas as pd
from bs4 import BeautifulSoup


def guard_namespace(path):
    wanted = {'ReplayError', 'parse_logical_date', 'race_id_from_url', 'exact_alpine_discipline', 'validate_prediction_source'}
    tree = ast.parse(path.read_text())
    selected = ast.Module(body=[n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in wanted], type_ignores=[])
    namespace = dict(pd=pd, BeautifulSoup=BeautifulSoup, re=re, urlparse=urlparse, parse_qs=parse_qs)
    exec(compile(selected, str(path), 'exec'), namespace)
    return namespace


class NativeLinkTests(unittest.TestCase):
    def test_ascii_singleton_sectors_and_profiles_keep_native_authority(self):
        ns = guard_namespace(Path(__file__).with_name('alpine_startlist_replay.py'))
        race = pd.Series(dict(Startlist='https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=999', Date='12/06/2026', Sex='M', Distance='Giant Slalom'))
        participants = [dict(FISCompetitorID='101', FisCode='1001', Name='Test Skier')]
        for sector, profile, valid in [('AL','101',True),('Al','101',True),('aL','101',True),('al','101',True),('CC','101',False),('','101',False),('AL&amp;sectorcode=CC','101',False),('AL&amp;sectorcode=al','101',False),('AL','101&amp;competitorid=999',False),('AL','101&amp;competitorid=101',False)]:
            with self.subTest(sector=sector, profile=profile):
                html = f'<select id="raceid"><option selected value="999">06.12.2026 Men\'s Giant Slalom</option></select><section><div id="events-info-results"><a class="table-row" href="https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode={sector}&amp;competitorid={profile}">Test Skier</a></div></section>'
                if valid: ns['validate_prediction_source'](html, race, participants)
                else:
                    with self.assertRaises(ns['ReplayError']): ns['validate_prediction_source'](html, race, participants)


class TrailingBlankTests(unittest.TestCase):
    def test_actual_producer_preserves_blank_query_multiplicity(self):
        ns = guard_namespace(Path(__file__).with_name('alpine_startlist_replay.py'))
        race = pd.Series(dict(Startlist='https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=999', Date='12/06/2026', Sex='M', Distance='Giant Slalom'))
        participants = [dict(FISCompetitorID='101', FisCode='1001', Name='Test Skier')]
        for suffix, valid in [('', True), ('&amp;sectorcode=', False), ('&amp;sectorcode', False), ('&amp;competitorid=', False), ('&amp;competitorid', False)]:
            with self.subTest(suffix=suffix):
                html = f'<select id="raceid"><option selected value="999">06.12.2026 Men\'s Giant Slalom</option></select><section><div id="events-info-results"><a class="table-row" href="https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=al&amp;competitorid=101{suffix}">Test Skier</a></div></section>'
                if valid: ns['validate_prediction_source'](html, race, participants)
                else:
                    with self.assertRaises(ns['ReplayError']): ns['validate_prediction_source'](html, race, participants)
