"""Tiny fictional calendars and existing three-row parser fixture; no network."""
import csv
import io
import json
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from bs4 import BeautifulSoup
import alpine_provider_readiness as ready
from alpine_results_gap import MissingRace, load_schedule

HERE=Path(__file__).resolve().parent
FIELDS=['Date','Sex','Race','City','Country','Distance','Startlist']


def event(identifier,sex='M',day='2026-11-29',race=4):
    return MissingRace(day,sex,2027,race,'Toy City','Toyland','Slalom',
        'https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid='+identifier)


def calendar(events):
    text=io.StringIO(newline='');w=csv.DictWriter(text,fieldnames=FIELDS,lineterminator='\n');w.writeheader()
    for e in events:
        w.writerow(dict(Date=datetime.fromisoformat(e.date).strftime('%m/%d/%Y'),Sex=e.sex,Race=e.race,
            City=e.city,Country=e.country,Distance=e.distance,Startlist=e.results_url))
    return text.getvalue().encode()


def checkpoint(events):
    return {'events':[dict(sex=e.sex,season=e.season,date=e.date,race=e.race,
        shapes=[[e.distance,e.city,e.country]]) for e in events]}


def page(e,label='Results'):
    soup=BeautifulSoup((HERE/'tests/fixtures/131579-final.html').read_bytes(),'html.parser')
    soup.title.string=f'FIS | Audi FIS Ski World Cup {label} - {e.city} (TOY) 2026/2027'
    soup.select_one('select#raceid option[selected]')['value']=ready.native(e)
    kind=("Men's" if e.sex=='M' else "Women's")+' '+e.distance
    soup.select_one('select#raceid option[selected]').string=datetime.fromisoformat(e.date).strftime('%d.%m.%Y')+' - '+kind+' | WC'
    soup.select_one('.event-header__kind').string=kind
    for n in soup.select('.event-header__date [data-date]'):n['data-date']=e.date
    return soup.encode()


def git(root,*args):
    return subprocess.check_output(['git','-C',str(root),*args],stderr=subprocess.PIPE)


class ProviderReadinessTests(unittest.TestCase):
    def test_final_parser_unchanged_and_pending_requires_complete_context(self):
        e=event('1')
        self.assertEqual(ready.classify(page(e),e)['state'],'final')
        raw=page(e,'Start List')
        self.assertEqual(ready.classify(raw,e)['state'],'not_final')
        for changed in [replace(e,date='2026-11-30'),replace(e,sex='L'),replace(e,city='Other'),
                        replace(e,distance='Super G'),replace(e,results_url=e.results_url[:-1]+'2')]:
            with self.subTest(changed=changed),self.assertRaises(ready.ReadinessError):ready.classify(raw,changed)

    def test_final_label_with_missing_table_is_invalid(self):
        e=event('1');soup=BeautifulSoup(page(e),'html.parser');soup.select_one('#events-info-results').decompose()
        with self.assertRaises(ready.BackfillError):ready.classify(soup.encode(),e)

    def fixture(self,root):
        root.mkdir();git(root,'init','-q');git(root,'config','user.name','Toy');git(root,'config','user.email','toy@example.test')
        old=event('1');lady=event('2','L','2026-11-14',2)
        due_m=event('3',day='2026-12-21',race=12);due_l=event('4','L','2026-12-22',10)
        accepted=[old,lady,due_m,due_l]
        (root/'races.csv').write_bytes(calendar(accepted));(root/'weekends.csv').write_bytes(b'toy accepted weekends\n')
        git(root,'add','.');git(root,'commit','-qm','accepted')
        inserted=event('5',day='2026-11-28',race=4)
        observed=[inserted,replace(old,race=5),lady,replace(due_m,race=13),due_l]
        (root/'races.csv').write_bytes(calendar(observed));(root/'weekends.csv').write_bytes(b'toy observed weekends\n')
        return accepted,observed,checkpoint([old,lady]),inserted

    def prepare(self,root,out,cp,events,fetcher=None):
        return ready.prepare(schedule=root/'races.csv',accepted_root=root,checkpoint=cp,
            missing=events,as_of=date(2026,12,26),output=out,
            fetcher=fetcher or (lambda url:page(next(e for e in events if e.results_url==url),
                'Start List' if url.endswith('=5') else 'Results')))

    def test_historical_insertion_preserves_prefix_and_independent_whole_component(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'repo';accepted,observed,cp,inserted=self.fixture(root)
            # An unrelated old checkpoint season does not require a current-calendar join.
            cp['events']+=checkpoint([replace(event('99'),season=2025,date='2024-11-01')])['events']
            r,allowed,fetch=self.prepare(root,Path(tmp)/'out',cp,observed)
            self.assertEqual([ready.native(e) for e in allowed],['4'])
            self.assertFalse(r['calendar_promotion_ready'])
            self.assertEqual(r['rating_withheld_events'],2)
            self.assertEqual({x['source_native_id'] for x in r['source_rows']},{'3','4','5'})
            self.assertEqual([e.race for _,e in load_schedule(Path(tmp)/'out/rating_schedule.csv',date(2026,12,26)) if e.sex=='M'],[4])
            self.assertEqual((Path(tmp)/'out/observed_schedule.csv').read_bytes(),calendar(observed))
            with self.assertRaises(ready.ReadinessError):fetch('https://unknown.test')
            for e in observed:
                if ready.native(e) in {'3','4','5'}:self.assertTrue((Path(tmp)/'out/raw'/f'{ready.native(e)}.html').is_file())

    def test_calendar_restoration_exact_pair_and_cas(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'repo';_,observed,cp,_=self.fixture(root);out=Path(tmp)/'out'
            self.prepare(root,out,cp,observed)
            report=out/'report.json';expected=ready.sha(report.read_bytes())
            before=git(root,'show','HEAD:races.csv')
            result=ready.restore_calendar(report,expected)
            self.assertEqual(result['status'],'accepted_calendar_preserved')
            self.assertEqual((root/'races.csv').read_bytes(),before)
            self.assertEqual((root/'weekends.csv').read_bytes(),git(root,'show','HEAD:weekends.csv'))
            self.assertEqual((out/'observed_schedule.csv').read_bytes(),calendar(observed))
            with self.assertRaises(ready.ReadinessError):ready.restore_calendar(report,expected)

    def test_wrong_pending_native_is_fatal_and_raw_retained(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'repo';_,observed,cp,inserted=self.fixture(root);out=Path(tmp)/'out'
            with self.assertRaises(ready.ReadinessError):
                self.prepare(root,out,cp,observed,lambda url:page(replace(inserted,results_url=inserted.results_url[:-1]+'9'),'Start List'))
            r=json.loads((out/'report.json').read_bytes())
            self.assertTrue(r['fatal']);self.assertEqual(r['source_rows'][0]['state'],'invalid')
            self.assertTrue((out/'raw/5.html').is_file())

    def test_unavailable_is_unproven_but_persistence_failure_is_fatal(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'repo';_,observed,cp,_=self.fixture(root)
            def fail(url):raise TimeoutError('toy transport')
            r,allowed,_=self.prepare(root,Path(tmp)/'unavailable',cp,observed,fail)
            self.assertFalse(allowed)
            self.assertTrue(all(s['state']=='unavailable' and s['context']['context_matched'] is False for s in r['source_rows']))
            def missing_cache(url):raise FileNotFoundError('local retained cache missing')
            with self.assertRaises(FileNotFoundError):
                self.prepare(root,Path(tmp)/'missing-cache',cp,observed,missing_cache)
            original=ready.write
            def write_fail(path,raw):
                if Path(path).parent.name=='raw':raise PermissionError('toy persistence')
                return original(path,raw)
            with patch.object(ready,'write',write_fail),self.assertRaises(PermissionError):
                self.prepare(root,Path(tmp)/'persistence',cp,observed)

    def test_consumed_checkpoint_revision_and_calendar_cannot_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'repo';_,observed,cp,_=self.fixture(root)
            old=git(root,'rev-parse','HEAD').decode().strip()
            (root/'marker.txt').write_text('new accepted revision')
            git(root,'add','marker.txt');git(root,'commit','-qm','concurrent accepted source')
            with self.assertRaisesRegex(ready.ReadinessError,'after checkpoint validation'):
                ready.prepare(schedule=root/'races.csv',accepted_root=root,checkpoint=cp,
                    missing=observed,as_of=date(2026,12,26),output=Path(tmp)/'revision',
                    expected_revision=old,fetcher=lambda _:self.fail('no fetch before accepted revision check'))
            def changed(url):
                (root/'weekends.csv').write_bytes(b'concurrent changed observation')
                return page(next(e for e in observed if e.results_url==url),'Start List' if url.endswith('=5') else 'Results')
            out=Path(tmp)/'calendar'
            with self.assertRaisesRegex(ready.ReadinessError,'changed during readiness'):
                self.prepare(root,out,cp,observed,changed)
            self.assertEqual(json.loads((out/'report.json').read_bytes())['failure_class'],'invalid')

    def test_calendar_pair_restore_rolls_back_on_second_write_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'repo';_,observed,cp,_=self.fixture(root);out=Path(tmp)/'out'
            self.prepare(root,out,cp,observed)
            report=out/'report.json';expected=ready.sha(report.read_bytes())
            before={n:(root/n).read_bytes() for n in ['races.csv','weekends.csv']}
            original=ready.write;failed=False
            def fail_once(path,raw):
                nonlocal failed
                if Path(path).resolve()==(root/'weekends.csv').resolve() and not failed:
                    failed=True;raise PermissionError('toy second write failure')
                return original(path,raw)
            with patch.object(ready,'write',fail_once),self.assertRaises(PermissionError):
                ready.restore_calendar(report,expected)
            self.assertEqual(before,{n:(root/n).read_bytes() for n in before})

    def test_normal_cli_provider_flag_is_explicit_and_defaults_remain_legacy(self):
        import sys
        import alpine_results_update as update
        base=['update','--schedule','races.csv','--men-chrono','men_chrono.csv',
            '--ladies-chrono','ladies_chrono.csv','--aliases','aliases.csv','--as-of',
            '2026-12-13','--output-root','output']
        for extra,expected in [([],False),(['--provider-readiness'],True)]:
            with patch.object(sys,'argv',base+extra),patch.object(update,'find_missing_races',return_value=([],0)),patch.object(update,'build_results_update',return_value={'status':'no_changes'}) as build,patch('sys.stdout',new=io.StringIO()):
                self.assertEqual(update.main(),0)
                self.assertIs(build.call_args.kwargs['provider_readiness'],expected)
                self.assertIsNone(build.call_args.kwargs['registry_queue'])

    def test_future_only_active_calendar_cannot_erase_accepted_elapsed_prefix(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'repo';accepted,_,cp,_=self.fixture(root)
            future=[replace(accepted[2],date='2026-12-30'),replace(accepted[3],date='2026-12-31')]
            (root/'races.csv').write_bytes(calendar(future))
            before={name:(root/name).read_bytes() for name in ['races.csv','weekends.csv']}
            r,allowed,_=self.prepare(root,Path(tmp)/'out',cp,[],lambda _:self.fail('no elapsed source fetch'))
            self.assertEqual(r['calendar_scope_seasons'],[2027]);self.assertEqual(r['observed_elapsed_events'],0)
            self.assertEqual(r['observed_calendar_events'],2);self.assertFalse(allowed)
            self.assertEqual(r['outcome'],'waiting_for_results');self.assertTrue(r['rating_pending'])
            self.assertFalse(r['calendar_promotion_ready'])
            self.assertEqual({(x['sex'],x['season']) for x in r['blocked_rating_components']},{('M',2027),('L',2027)})
            self.assertTrue(all(x['state']=='accepted_history_retained_source_calendar_omission_pending' for x in r['schedule_observations']))
            self.assertEqual(before,{name:(root/name).read_bytes() for name in before})

    def test_explicit_future_rollover_excludes_only_the_older_calendar_season(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'repo';_,_,cp,_=self.fixture(root)
            future=[replace(event('101','M','2027-12-30',1),season=2028),replace(event('102','L','2027-12-31',1),season=2028)]
            (root/'races.csv').write_bytes(calendar(future))
            r,allowed,_=ready.prepare(schedule=root/'races.csv',accepted_root=root,checkpoint=cp,
                missing=[],as_of=date(2027,10,1),output=Path(tmp)/'out',fetcher=lambda _:self.fail('no future source fetch'))
            self.assertEqual(r['calendar_scope_seasons'],[2028]);self.assertEqual(r['observed_elapsed_events'],0)
            self.assertEqual(r['outcome'],'ready');self.assertFalse(r['rating_pending']);self.assertTrue(r['calendar_promotion_ready'])
            self.assertFalse(allowed);self.assertEqual(r['schedule_observations'],[])
            self.assertEqual(r['blocked_rating_components'],[])

    def test_empty_observed_calendar_retains_accepted_scope_and_holds(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'repo';_,_,cp,_=self.fixture(root)
            (root/'races.csv').write_bytes(calendar([]))
            r,allowed,_=self.prepare(root,Path(tmp)/'out',cp,[],lambda _:self.fail('no empty calendar fetch'))
            self.assertEqual(r['calendar_scope_seasons'],[2027]);self.assertTrue(r['rating_pending'])
            self.assertFalse(r['calendar_promotion_ready']);self.assertFalse(allowed)

    def test_missing_or_regressed_full_calendar_authority_cannot_clear_prefix(self):
        old=event('1');cp=checkpoint([old])
        with self.assertRaisesRegex(ready.ReadinessError,'authority missing'):
            ready.admission([],[],cp,calendar_rows=[])
        regressed=replace(old,date='2025-12-01',season=2026)
        with self.assertRaisesRegex(ready.ReadinessError,'authority regressed'):
            ready.admission([regressed],[old],cp,calendar_rows=[regressed])

    def test_alias_policy_and_rating_laws_are_not_readiness_authority(self):
        import alpine_results_participation as part
        self.assertTrue(part.compatible_checkpoint_producer(part.PROVIDER_READINESS_PREDECESSOR))
        with patch.object(part,'snapshot',return_value='f'*64):
            self.assertFalse(part.compatible_checkpoint_producer(part.PROVIDER_READINESS_PREDECESSOR))


if __name__=='__main__':unittest.main()
