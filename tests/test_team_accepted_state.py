"""Supplied-row controls; no accepted-history bodies/network/model calls."""
import contextlib
import io
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[1]
RELAY=ROOT/'elo/python/ski/polars/relay'
sys.path[:0]=[str(RELAY),str(RELAY.parent)]
import pandas as pd
import startlist_common
from team_accepted_state import latest_canonical_rows, SCORE_COLUMNS
from team_registry_identity import TeamIdentityHold


def row(name='Old Alias',date='2026-12-05',season=2027,race=5,value=1500):
    return dict(ID=6296,Skier=name,Nation='Finland',Date=date,Season=season,Race=race,
                **{key:value for key in SCORE_COLUMNS})


class TeamAcceptedStateTests(unittest.TestCase):
    def select(self,rows):return latest_canonical_rows(rows,['6296'],as_of='2026-12-11')
    def test_alias_latest_actual_row_all_streams_and_order_independent(self):
        old=row();new=row('New Alias','2026-12-06',race=6,value=1600)
        for rows in ([new,old],[old,new]):
            selected=self.select(rows);self.assertEqual(len(selected),1)
            self.assertEqual(selected[0]['Skier'],'New Alias')
            self.assertTrue(all(selected[0][key]==1600 for key in SCORE_COLUMNS))
    def test_equal_date_uses_season_then_numeric_race(self):
        a=row(race=2,value=1400);b=row(race=10,value=1500);c=row(season=2026,race=99,value=1300)
        self.assertEqual(self.select([b,c,a])[0]['Elo'],1500)
    def test_equal_latest_conflicting_any_stream_holds(self):
        for column in SCORE_COLUMNS:
            a=row();b=row('Other Alias');b[column]=1501
            with self.assertRaisesRegex(TeamIdentityHold,'conflicting equal-latest'):
                self.select([a,b])
    def test_equal_latest_identical_vectors_select_reproducible_display(self):
        a=row('Zulu');b=row('Alpha')
        self.assertEqual(self.select([a,b]),self.select([b,a]))
        self.assertEqual(self.select([a,b])[0]['Skier'],'Alpha')
    def test_null_stream_not_backfilled_from_older_row(self):
        a=row();b=row('New','2026-12-06',race=6);b['Sprint_C_Elo']=None
        self.assertIsNone(self.select([a,b])[0]['Sprint_C_Elo'])
    def test_offseason_is_dated_accepted_row_not_reset(self):
        a=row(date='2026-03-20',season=2026,race=40,value=1700)
        b=row(date='2026-05-01 00:00:00',season=2026,race=0,value=1660)
        self.assertEqual(self.select([b,a])[0]['Elo'],1660)
    def test_future_rows_excluded_and_invalid_target_chronology_holds(self):
        self.assertEqual(self.select([row(),row(date='2026-12-12',value=2000)])[0]['Elo'],1500)
        for field,value in [('Date','bad'),('Race','x'),('Season','x')]:
            r=row();r[field]=value
            with self.assertRaises(TeamIdentityHold):self.select([r])
    def test_reviewed_female_pairs_reuse_existing_B_only_ids_and_metadata(self):
        from team_registry_identity import read_team_registry
        from cross_country_athlete_registry import lookup, load_registry
        rows=read_team_registry(RELAY.parent/'excel365')
        expected=[('10760','258700','3155608','2005-01-04'),
                  ('10825','267863','3155627','2006-02-04'),
                  ('11357','263618','3195462','')]
        raw={r['canonical_athlete_id']:r for r in load_registry(RELAY.parent/'excel365/athlete_registry.csv') if r['sex']=='L'}
        for aid,native,code,birthday in expected:
            self.assertEqual(lookup(rows,sex='L',sector='CC',fis_code=code,fis_competitor_id=native)['canonical_athlete_id'],aid)
            self.assertEqual(raw[aid]['birthday'],birthday)
            self.assertEqual(raw[aid]['has_A'],'0')

    def test_reader_keeps_legacy_fallback_and_canonical_guard_reaches_caller(self):
        a=row();b=row('New Alias','2026-12-06',race=6,value=1600);b['Sprint_C_Elo']=None
        frame=pd.DataFrame([a,b,row('Other Athlete',value=1200)]);frame.loc[2,'ID']=999
        with patch.object(startlist_common.pd,'read_csv',return_value=frame),contextlib.redirect_stdout(io.StringIO()):
            selected=startlist_common.get_latest_elo_scores('fictional',canonical_ids=['6296'],as_of='2026-12-11')
        self.assertEqual(len(selected),2)  # unrelated legacy identity is unchanged
        selected=selected[selected['ID'].astype(str)=='6296']
        self.assertEqual(len(selected),1);self.assertEqual(selected.iloc[0]['Elo'],1600)
        self.assertEqual(selected.iloc[0]['Sprint_C_Elo'],1275)
        self.assertEqual(selected.attrs['team_fallback_quartiles']['Elo'],1350)
        conflict=row('Other Alias','2026-12-06',race=6,value=1700)
        with patch.object(startlist_common.pd,'read_csv',return_value=pd.DataFrame([b,conflict])),contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(TeamIdentityHold):
                startlist_common.get_latest_elo_scores('fictional',canonical_ids=['6296'],as_of='2026-12-11')

if __name__=='__main__':unittest.main()
