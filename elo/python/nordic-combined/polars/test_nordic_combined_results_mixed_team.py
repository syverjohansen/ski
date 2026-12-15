"""Fictional mixed-Team regression: no provider or accepted-history reads."""
import copy
import csv
import hashlib
import json
import tempfile
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from nordic_combined_results_replay import mapped_event, ReplayError, run_replay, update_ratings
from nordic_combined_results_promote import build_promotion_candidate, PromotionError
from nordic_combined_results_apply import apply_promotion


def sha(p): return hashlib.sha256(p.read_bytes()).hexdigest()
def write(p, fields, rows):
    with p.open('w', newline='') as f:
        w=csv.DictWriter(f, fields);w.writeheader();w.writerows(rows)
def read(p):
    with p.open(newline='') as f:return list(csv.DictReader(f))


class MixedTeamTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.accepted=self.root/'accepted';self.accepted.mkdir()
        self.rows=[]
        for team in range(2):
            for order,sex in enumerate(['L','L','M','M'],1):
                ident=str(100+team*4+order)
                self.rows.append(dict(date='2026-12-13',sex='Mixed',season='2027',race='1',event_kind='team',race_type='Team',championship='0',place=str(team+1),team_name=f'Team{team}',team_nation=f'Nation{team}',member_order=str(order),canonical_sex=sex,canonical_athlete_id=ident,canonical_name=f'Actor{ident}',canonical_nation=f'Nation{team}',city='Venue',country='Country',distance='N/A'))
        self.fields=['Date','Sex','Season','Race','ID','Skier','Nation','Birthday','City','Country','Distance','RaceType','MassStart','Event','Place','Leg','Age','Exp','Pelo','Elo']
        for sex,name in [('M','men_chrono.csv'),('L','ladies_chrono.csv')]:
            old=[]
            for r in self.rows:
                if r['canonical_sex']==sex:
                    d=dict.fromkeys(self.fields,'');d.update(Date='2026-05-01',Sex=sex,Season='2026',Race='0',ID=r['canonical_athlete_id'],Skier=r['canonical_name'],Nation=r['canonical_nation'],Birthday='2000-01-01',RaceType='Offseason',Place='0',Exp='2',Elo='1300',Pelo='1300');old.append(d)
            write(self.accepted/name,self.fields,old)
        self.aggregate_fields=['Date','Sex','Nation','Place','Season','Race','TeamSize','RaceType','Distance','MassStart','TeamMembers','MemberIDs','Team_Pelo','Team_Elo','Avg_Pelo','Avg_Elo','AvgAge','MaxAge','MinAge','AvgExp','MaxExp','MinExp','City','Country','Event']
        for name in ['men_team_chrono.csv','team_sprint_chrono.csv','mixed_team_chrono.csv']:
            write(self.accepted/name,self.aggregate_fields,[])
        (self.root/'acquired').mkdir();self.mapped=self.root/'acquired/mapped.csv';write(self.mapped,list(self.rows[0]),self.rows)
        self.before={p.name:p.read_bytes() for p in self.accepted.iterdir()}
        self.args=dict(mapped_results=self.mapped,men_history=self.accepted/'men_chrono.csv',ladies_history=self.accepted/'ladies_chrono.csv',team_history=self.accepted/'men_team_chrono.csv',team_sprint_history=self.accepted/'team_sprint_chrono.csv',mixed_team_history=self.accepted/'mixed_team_chrono.csv')
    def replay(self):return run_replay(**self.args,season=2027,output_dir=self.root/'replay')
    def promote(self):
        self.replay();report=self.root/'replay/replay_report.json'
        return build_promotion_candidate(**self.args,replay_report=report,expected_report_sha256=sha(report),expected_season=2027,output_dir=self.root/'promotion')
    def apply(self):
        report=self.root/'promotion/report.json'
        return apply_promotion(report,expected_report_sha256=sha(report),accepted_dir=self.accepted,approve_season=2027,backup_root=self.root/'backups',receipt_path=self.root/'receipt.json')
    def test_actual_failed_signature_is_supported_without_reclassifying_sprint(self):
        event=mapped_event(self.rows,2027)
        self.assertEqual({k:event[k] for k in ('date','sex','event_kind','race_type','championship')},
                         dict(date='2026-12-13',sex='Mixed',event_kind='team',race_type='Team',championship='0'))
    def test_exact_2women_2men_roster_required(self):
        for mutate in ['missing','sex','order','duplicate','numeric-peer']:
            rows=copy.deepcopy(self.rows)
            if mutate=='missing':rows.pop(0)
            if mutate=='sex':rows[0]['canonical_sex']='M'
            if mutate=='order':rows[0]['member_order']='4'
            if mutate=='duplicate':rows[0]['canonical_athlete_id']=rows[1]['canonical_athlete_id']
            if mutate=='numeric-peer':rows[0]['canonical_athlete_id']=rows[2]['canonical_athlete_id']
            with self.subTest(mutate=mutate),self.assertRaises(ReplayError):mapped_event(rows,2027)
    def test_team_sprint_still_exact_2_not_4(self):
        rows=copy.deepcopy(self.rows)
        for r in rows:r.update(event_kind='team_sprint',race_type='Team Sprint')
        with self.assertRaises(ReplayError):mapped_event(rows,2027)
        rows=[r for r in rows if r['member_order'] in {'1','3'}]
        for r in rows:r['member_order']='1' if r['member_order']=='1' else '2'
        self.assertEqual(mapped_event(rows,2027)['event_kind'],'team_sprint')
    def test_explicit_mixed_baseline_required(self):
        args=dict(self.args);args.pop('mixed_team_history')
        with self.assertRaisesRegex(ReplayError,'explicit'):run_replay(**args,season=2027,output_dir=self.root/'replay')
    def test_replay_original_team_k_divisor_and_both_sexes(self):
        report=self.replay();self.assertEqual(report['inserted_member_rows'],8);self.assertEqual(report['inserted_team_rows'],2)
        for sex,name in [('M','men_chrono.csv'),('L','ladies_chrono.csv')]:
            rows=read(self.root/'replay'/('candidate_'+name));new=[r for r in rows if r['Date']=='2026-12-13']
            self.assertEqual(len(new),4)
            expected=update_ratings([1300]*4,[1,1,2,2],report['k_factors'][sex]/4)
            self.assertEqual([float(r['Elo']) for r in new],expected)
            self.assertEqual([r for r in rows if r['Season']=='2026'],read(self.accepted/name))
        self.assertEqual({p.name:p.read_bytes() for p in self.accepted.iterdir()},self.before)
    def test_five_product_atomic_chain_and_no_other_team_target_change(self):
        report=self.promote();self.assertEqual(len(report['outputs']),5)
        self.assertEqual(report['row_deltas']['mixed_team_chrono.csv'],2)
        mixed=read(self.root/'promotion/mixed_team_chrono.csv')
        self.assertEqual([r['TeamSize'] for r in mixed],['4','4'])
        self.assertEqual([r['Sex'] for r in mixed],['Mixed','Mixed'])
        for r in mixed:self.assertAlmostEqual(float(r['Team_Elo']),4*float(r['Avg_Elo']))
        receipt=self.apply();self.assertEqual(receipt['status'],'passed')
        self.assertEqual(len(receipt['after']),5)
        for name in ['men_team_chrono.csv','team_sprint_chrono.csv']:self.assertEqual((self.accepted/name).read_bytes(),self.before[name])
    def test_actual_three_clis_accept_fifth_path_and_write_atomic_receipt(self):
        source=Path(__file__).parent
        args=[]
        for key,value in self.args.items():args.extend(['--'+key.replace('_','-'),str(value)])
        def run(name, extra):
            subprocess.run([sys.executable,'-B',str(source/name),*extra],check=True,capture_output=True,text=True)
        run('nordic_combined_results_replay.py',[*args,'--season','2027','--output-dir',str(self.root/'replay')])
        report=self.root/'replay/replay_report.json'
        run('nordic_combined_results_promote.py',[*args,'--expected-season','2027','--replay-report',str(report),'--expected-report-sha256',sha(report),'--output-dir',str(self.root/'promotion')])
        report=self.root/'promotion/report.json'
        run('nordic_combined_results_apply.py',['--promotion-report',str(report),'--expected-report-sha256',sha(report),'--accepted-dir',str(self.accepted),'--approve-season','2027','--backup-root',str(self.root/'backups'),'--receipt',str(self.root/'receipt.json')])
        self.assertEqual(json.loads((self.root/'receipt.json').read_text())['status'],'passed')

    def test_existing_individual_keeps_four_product_inventory(self):
        rows=[r.copy() for r in self.rows if r['canonical_sex']=='M']
        for r in rows:
            r.update(sex='M',event_kind='individual',race_type='Individual',team_name='',team_nation='',member_order='')
        write(self.mapped,list(rows[0]),rows)
        del self.args['mixed_team_history']
        report=self.promote();self.assertEqual(len(report['outputs']),4)
        self.assertEqual(report['row_deltas']['ladies_chrono.csv'],0)
        self.assertEqual(self.apply()['status'],'passed')
        self.assertEqual((self.accepted/'mixed_team_chrono.csv').read_bytes(),self.before['mixed_team_chrono.csv'])
    def test_existing_mixed_sprint_keeps_two_members_four_products(self):
        rows=[r.copy() for r in self.rows if r['member_order'] in {'1','3'}]
        for r in rows:r.update(event_kind='team_sprint',race_type='Team Sprint',member_order='1' if r['member_order']=='1' else '2')
        write(self.mapped,list(rows[0]),rows)
        del self.args['mixed_team_history']
        report=self.promote();self.assertEqual(len(report['outputs']),4)
        self.assertEqual(report['mapped_member_rows'],4)
        self.assertEqual(self.apply()['status'],'passed')
        self.assertEqual((self.accepted/'mixed_team_chrono.csv').read_bytes(),self.before['mixed_team_chrono.csv'])
    def test_forged_three_member_new_aggregate_rejected_even_with_rehashed_candidate(self):
        self.promote();p=self.root/'promotion/mixed_team_chrono.csv';rows=read(p)
        rows[0]['MemberIDs']=','.join(rows[0]['MemberIDs'].split(',')[:3])
        rows[0]['TeamMembers']=','.join(rows[0]['TeamMembers'].split(',')[:3]);rows[0]['TeamSize']='3'
        write(p,self.aggregate_fields,rows)
        r=self.root/'promotion/report.json';report=json.loads(r.read_text());report['outputs'][p.name]['sha256']=sha(p);r.write_text(json.dumps(report))
        with self.assertRaisesRegex(PromotionError,'invalid team'):self.apply()

    def test_wrong_mixed_preimage_rejected(self):
        self.promote();p=self.accepted/'mixed_team_chrono.csv';p.write_bytes(p.read_bytes()+b'\n')
        with self.assertRaisesRegex(PromotionError,'accepted history changed'):self.apply()
    def test_missing_fifth_inventory_rejected(self):
        self.promote();p=self.root/'promotion/report.json';r=json.loads(p.read_text());del r['outputs']['mixed_team_chrono.csv'];p.write_text(json.dumps(r))
        with self.assertRaisesRegex(PromotionError,'incomplete outputs'):self.apply()
    def test_apply_failure_rolls_back_all_five(self):
        self.promote()
        import os
        replace=os.replace
        count=0
        def fail(src,dst):
            nonlocal count
            count+=1
            if count==3:raise OSError('injected third replacement')
            return replace(src,dst)
        with patch('nordic_combined_results_apply.os.replace',side_effect=fail),self.assertRaisesRegex(PromotionError,'restored'):self.apply()
        self.assertEqual({p.name:p.read_bytes() for p in self.accepted.iterdir() if p.suffix=='.csv'},self.before)
    def test_tampered_mixed_output_rejected(self):
        self.promote();p=self.root/'promotion/mixed_team_chrono.csv';p.write_bytes(p.read_bytes()+b'\n')
        with self.assertRaisesRegex(PromotionError,'checksum mismatch'):self.apply()

if __name__=='__main__':unittest.main()
