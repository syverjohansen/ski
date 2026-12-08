"""Fictional integration controls; never reads repository athlete histories."""
import csv
import hashlib
import math
from pathlib import Path
import tempfile
import unittest
from cross_country_results_elo_replay import PREVIOUS_COLUMNS, STREAMS, replay_results
from cross_country_results_promote import PromotionError, promote_results


def write(path,rows,fields=None):
    with path.open('w',newline='',encoding='utf-8') as handle:
        writer=csv.DictWriter(handle,fieldnames=fields or list(rows[0]));writer.writeheader();writer.writerows(rows)


def read(path):
    with path.open(newline='',encoding='utf-8') as handle:return list(csv.DictReader(handle))


def fixture(root):
    sources=root/'sources';sources.mkdir()
    established=dict(Date='2026-11-01',City='Fixture',Country='Norway',Sex='M',Distance='10',Event='World Cup',
        MS=0,Technique='C',Place=1,Skier='Established Fixture',Nation='Norway',ID=1,Season=2027,Race=1,
        Birthday='1990-01-01',Age=36,Exp=1)
    established.update({column:1450 for column in (*STREAMS,*PREVIOUS_COLUMNS.values())})
    men,ladies,mapped,ledger=(sources/n for n in ('men.csv','ladies.csv','mapped.csv','ledger.csv'))
    write(men,[established]);write(ladies,[],list(established))
    candidates=[]
    for day,race,distance in [('2026-11-27',2,'10'),('2026-11-28',3,'Sprint')]:
        for identity,place,name in [(2,1,'Debut Fixture'),(1,2,'Established Fixture')]:
            candidates.append(dict(date=day,sex='M',season=2027,race=race,city='Fixture',country='Norway',
                distance=distance,technique='C',mass_start=0,championship=0,place=place,
                fis_competitor_id=str(100+identity),fis_code=str(identity),canonical_athlete_id=str(identity),
                canonical_name=name,canonical_nation='Norway'))
    write(mapped,candidates)
    proxy=dict(date='2026-11-20',season=2027,sex='M',fis_race_id=99,
        prediction_athlete_id='fis:102',fis_competitor_id=102,fis_code=2)
    proxy.update({stream:1700 for stream in STREAMS});write(ledger,[proxy])
    return men,ladies,mapped,ledger


class RecordedDebutTests(unittest.TestCase):
    def run_fixture(self,root):
        men,ladies,mapped,ledger=fixture(root)
        before={p:hashlib.sha256(p.read_bytes()).hexdigest() for p in (men,ladies,mapped,ledger)}
        report=replay_results(mapped_results=mapped,men_chrono=men,ladies_chrono=ladies,
            prediction_ledger=ledger,output_dir=root/'replay')
        self.assertEqual(before,{p:hashlib.sha256(p.read_bytes()).hexdigest() for p in before})
        return men,ladies,mapped,ledger,report,read(root/'replay/men_elo_rows.csv')

    def test_recorded_debut_all_streams_1300_and_post_from_1300(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);men,ladies,mapped,ledger,report,rows=self.run_fixture(root)
            debut=next(r for r in rows if r['ID']=='2' and r['Race']=='2')
            for previous in PREVIOUS_COLUMNS.values():self.assertEqual(float(debut[previous]),1300)
            k=report['k_factors']['M']['Elo']
            expected=1300+k*(1-1/(1+10**((1450-1300)/400)))
            self.assertAlmostEqual(float(debut['Elo']),expected,places=10)
            wrong=1700+k*(1-1/(1+10**((1450-1700)/400)))
            self.assertFalse(math.isclose(float(debut['Elo']),wrong))
            self.assertEqual(report['first_a_tier_seed_sources'],{'newcomer_prior':1})
            second=next(r for r in rows if r['ID']=='2' and r['Race']=='3')
            self.assertEqual(float(second['Pelo']),float(debut['Elo']))
            existing=next(r for r in rows if r['ID']=='1' and r['Race']=='2')
            self.assertEqual(float(existing['Pelo']),1450)
            self.assertEqual(read(ledger)[0]['Elo'],'1700')

    def test_actual_promotion_accepts_base_and_rejects_prediction_seed(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);men,ladies,mapped,ledger,report,rows=self.run_fixture(root)
            args=dict(men_chrono=men,ladies_chrono=ladies,men_rows=root/'replay/men_elo_rows.csv',
                ladies_rows=root/'replay/ladies_elo_rows.csv',expected_season=2027,mapped_results=mapped,prediction_ledger=ledger)
            promote_results(**args,output_dir=root/'promotion')
            debut=next(r for r in read(root/'promotion/men_chrono.csv') if r['ID']=='2' and r['Race']=='2')
            for previous in PREVIOUS_COLUMNS.values():self.assertEqual(float(debut[previous]),1300)
            for row in rows:
                if row['ID']=='2' and row['Race']=='2':row['Pelo']='1700'
            altered=root/'tampered';altered.mkdir();wrong=altered/'men.csv';write(wrong,rows)
            args['men_rows']=wrong
            with self.assertRaisesRegex(PromotionError,'invalid Pelo'):
                promote_results(**args,output_dir=root/'rejected')

    def test_accepted_reference_state_and_rollover_not_reset(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);men,ladies,mapped,ledger=fixture(root)
            reference=root/'sources/reference.csv';known=dict(read(men)[0],ID='2',Skier='Debut Fixture',Season='2026',Date='2026-03-01')
            for stream in STREAMS:known[stream]='1500'
            write(reference,[known])
            replay_results(mapped_results=mapped,men_chrono=men,ladies_chrono=ladies,
                men_reference_history=reference,prediction_ledger=ledger,output_dir=root/'reference-replay')
            row=next(r for r in read(root/'reference-replay/men_elo_rows.csv') if r['ID']=='2' and r['Race']=='2')
            self.assertEqual(float(row['Pelo']),1500*.85+1300*.15)


if __name__=='__main__':unittest.main()
