"""Offline actual parser→reviewed registry→CSV contract→stub prediction entry.

All score vectors, non-target identities and non-Spain game prices are supplied
fictional values. The three reviewed provider bindings and Spain price row are
source-pinned metadata. No network, history lookup, R or model is executed.
"""
import contextlib
import csv
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
RELAY=ROOT/'elo/python/ski/polars/relay'
sys.path.insert(0,str(RELAY.parent))
sys.path.insert(0,str(RELAY))
import pandas as pd
from cross_country_athlete_registry import load_registry
from team_registry_identity import TeamIdentityHold, registry_member_identity, read_team_registry
spec=importlib.util.spec_from_file_location('team_registry_consumer_fixture',RELAY/'startlist_scrape_races_team_sprint.py')
producer=importlib.util.module_from_spec(spec);spec.loader.exec_module(producer)
F=json.loads((ROOT/'tests/fixtures/team_20261211_identity_bindings.json').read_text())
FIELDS=['Elo','Distance_Elo','Distance_C_Elo','Distance_F_Elo','Sprint_Elo','Sprint_C_Elo','Sprint_F_Elo','Classic_Elo','Freestyle_Elo']
TEAMS=[('NORWAY 1','NOR'),('ITALY 1','ITA'),('UNITED STATES OF AMERICA 1','USA'),('FINLAND 2','FIN'),('SWITZERLAND 1','SUI'),('SWITZERLAND 2','SUI'),('FRANCE 1','FRA'),('ITALY 2','ITA'),('FINLAND 1','FIN'),('AUSTRIA 1','AUT'),('SWEDEN 1','SWE'),('GERMANY','GER'),('CZECHIA 1','CZE'),('FRANCE 2','FRA'),('UNITED STATES OF AMERICA 2','USA'),('SWEDEN 2','SWE'),('SPAIN','ESP'),('GREAT BRITAIN','GBR'),('ESTONIA 1','EST'),('SLOVENIA 1','SLO'),('AUSTRIA 2','AUT'),('POLAND 1','POL'),('SLOVENIA 2','SLO'),('CANADA 1','CAN'),('KAZAKHSTAN 1','KAZ'),('ESTONIA 2','EST'),('AUSTRALIA','AUS'),('KAZAKHSTAN 2','KAZ'),('FIS 1','FIS'),('CANADA 2','CAN'),('CZECHIA 2','CZE'),('UKRAINE','UKR'),('LATVIA','LAT'),('NORWAY 2','NOR'),('POLAND 2','POL')]


def fixture():
    registry=[];html=[];scores=[];games={}
    for i,(team,nation) in enumerate(TEAMS,1):
        html.append(f'<a class="table-row table-row_theme_main"><div class="g-lg-1 g-md-1 g-sm-1 g-xs-2 justify-right bold pr-1">{i}</div><div class="g-lg-14 g-md-14 g-sm-11 g-xs-10 justify-left bold">{team}</div><span class="country__name-short">{nation}</span></a>')
        base=producer.map_country_to_team_name(nation)
        if base:
            name=base+producer.team_number_suffix(team)
            games[name]={'athlete_id':500000+i,'price':2000+i,'name':name}
            if nation=='ESP':games[name]=F['spain_game_entry']
        for leg in [1,2]:
            target=None
            if team=='SLOVENIA 2' and leg==2:target=F['approved_members'][0]
            if team=='CZECHIA 2':target=F['approved_members'][leg]
            name=target['fis_name'] if target else f'TOY{i}LEG{leg} Alex'
            native=target['native'] if target else str(800000+i*2+leg)
            code=target['code'] if target else str(9000000+i*2+leg)
            if target:
                registry.append({'sector':'CC','sex':'M','canonical_athlete_id':target['canonical_id'],'fis_competitor_id':native,'fis_code':code,'display_name':target['display'],'country':target['country'],'has_A':'0'})
            else:
                scores.append({'ID':900000+i*2+leg,'Skier':producer.convert_to_first_last(name),**{key:1500+i for key in FIELDS}})
            html.append(f'<a class="table-row table-row_theme_additional" href="https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=cc&competitorid={native}&type=result"><div class="athlete-team-row"><div class="athlete-name">{name}</div><span class="bib">{i}-{leg}</span><div class="g-lg-2 g-md-2 g-sm-3 hidden-xs justify-right">{code}</div><div class="g-lg-1 g-md-1 g-sm-2 g-xs-3 justify-left">2000</div></div></a>')
    # Nearby names must not steal the exact reviewed B-only identity.
    scores += [{'ID':17113,'Skier':'Miha Sporn',**{k:1900 for k in FIELDS}}, {'ID':20712,'Skier':'David Stvrtecky',**{k:1900 for k in FIELDS}}]
    return ''.join(html),pd.DataFrame(scores),registry,games


class TeamRegistryConsumerTests(unittest.TestCase):
    def execute(self,root,html,scores,registry,games):
        schedule=root/'races.csv';schedule.write_text('Date,Startlist,Sex,City,Country,Distance,Technique\n12/11/2026,https://example.invalid/52107,M,Davos,Switzerland,Ts,F\n')
        paths=(root/'teams.csv',root/'individuals.csv')
        class Response:
            text=html
            def raise_for_status(self):pass
        with patch.object(producer.requests,'get',return_value=Response()) as get,patch.object(producer,'get_latest_elo_scores',return_value=scores),patch.object(producer,'get_fantasy_prices',return_value={}),patch.object(producer,'get_fantasy_teams',return_value=games),patch.object(producer,'read_team_registry',return_value=registry),patch.object(producer,'startlist_paths',return_value=paths),patch.object(producer,'run_prediction',return_value='stub-only') as predict,contextlib.redirect_stdout(io.StringIO()):
            try:
                result=producer.main([str(schedule),'men'])
            except TeamIdentityHold:
                predict.assert_not_called()
                raise
            self.assertEqual(result,'stub-only');predict.assert_called_once_with('races','team_sprint');self.assertEqual(get.call_count,1)
        with paths[0].open() as left, paths[1].open() as right:
            return list(csv.DictReader(left)),list(csv.DictReader(right))

    def test_whole_35_team_consumer_registry_coldstarts_and_spain(self):
        html,scores,registry,games=fixture()
        with tempfile.TemporaryDirectory() as directory:
            teams,people=self.execute(Path(directory),html,scores,registry,games)
        self.assertEqual(len(TEAMS),35);self.assertEqual(len(teams),34)  # mixed FIS only remains omitted
        self.assertEqual(len(people),68);self.assertEqual(len({r['Team_Name'] for r in teams}),34)
        by_name={r['FIS_Name']:r for r in people}
        expected_quartile=float(pd.to_numeric(scores['Elo']).quantile(.25))
        for target in F['approved_members']:
            row=by_name[target['fis_name']];self.assertEqual(row['ID'],target['canonical_id'])
            self.assertEqual(row['FIS_Competitor_ID'],target['native']);self.assertEqual(row['FIS_Code'],target['code'])
            self.assertEqual(row['Rating_Source'],'existing_team_quartile_fallback_B_only')
            self.assertEqual(float(row['Elo']),expected_quartile)
        spain=next(r for r in teams if r['Team_Name']=='SPAIN I')
        self.assertEqual(int(spain['Team_API_ID']),F['spain_game_entry']['athlete_id'])
        self.assertEqual(int(spain['Price']),F['spain_game_entry']['price'])
        self.assertNotIn('FIS I',{r['Team_Name'] for r in teams})

    def test_wrong_native_code_pair_fails_before_prediction(self):
        html,scores,registry,games=fixture();html=html.replace('>3560214<','>3150774<')
        with tempfile.TemporaryDirectory() as directory, self.assertRaises(TeamIdentityHold):
            self.execute(Path(directory),html,scores,registry,games)

    def test_accepted_rating_row_wins_and_missing_established_state_holds(self):
        _,scores,registry,_=fixture();r={'FIS_Code':'3560214','FIS_Competitor_ID':'282017'}
        accepted=pd.concat([scores,pd.DataFrame([{'ID':20909,'Skier':'Tine Sporn',**{k:1733 for k in FIELDS}}])],ignore_index=True)
        value=registry_member_identity(r,accepted,'men',registry)
        self.assertEqual(value['accepted_rating_row']['Elo'],1733)
        registry[0]['has_A']='1'
        with self.assertRaises(TeamIdentityHold):registry_member_identity(r,scores,'men',registry)

    def test_same_name_different_identity_is_not_a_rating_join(self):
        _,scores,registry,_=fixture();r={'FIS_Code':'3560214','FIS_Competitor_ID':'282017'}
        registry.append({'sector':'CC','sex':'M','canonical_athlete_id':'77777','fis_competitor_id':'77777','fis_code':'77777','display_name':'Tine Sporn','country':'Slovenia','has_A':'1'})
        scores=pd.concat([scores,pd.DataFrame([{'ID':77777,'Skier':'Tine Sporn',**{k:2000 for k in FIELDS}}])],ignore_index=True)
        value=registry_member_identity(r,scores,'men',registry)
        self.assertEqual(value['ID'],'20909');self.assertIsNone(value['accepted_rating_row'])
        with self.assertRaises(TeamIdentityHold):registry_member_identity(r,scores,'ladies',registry)

    def test_missing_fresh_ladies_cannot_reuse_existing_stale_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);schedule=root/'races.csv'
            schedule.write_text('Date,Sex,Distance\n12/11/2026,M,Ts\n12/11/2026,L,Ts\n')
            (root/'startlist_team_sprint_races_teams_ladies.csv').write_text('Race_Date,Team_Name\n02/18/2026,OLD TEAM\n')
            with patch.object(producer,'process_gender_team_sprint_races',side_effect=[True,False]),patch.object(producer,'run_prediction') as predict,contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError,'No fresh validated'):
                    producer.main([str(schedule)])
                predict.assert_not_called()

    def test_default_loader_reuses_reviewed_legacy_and_unified_registry(self):
        self.assertEqual(Path(sys.modules['startlist_common'].__file__).parent,RELAY)
        rows=read_team_registry(RELAY.parent/'excel365')
        from cross_country_athlete_registry import lookup
        for t in F['approved_members']:
            self.assertEqual(lookup(rows,sex='M',fis_code=t['code'],fis_competitor_id=t['native'])['canonical_athlete_id'],t['canonical_id'])

    def test_reviewed_data_uses_existing_ids_without_A_or_birthday_rewrites(self):
        rows=load_registry(RELAY.parent/'excel365/athlete_registry.csv')
        by_id={r['canonical_athlete_id']:r for r in rows if r['sex']=='M'}
        for t in F['approved_members']:
            row=by_id[t['canonical_id']];self.assertEqual(row['has_A'],'0');self.assertEqual(row['fis_competitor_id'],t['native']);self.assertEqual(row['fis_code'],t['code'])
        self.assertEqual(by_id['20909']['birthday'],'');self.assertEqual(by_id['17352']['birthday'],'2004-01-01')

if __name__=='__main__':unittest.main()
