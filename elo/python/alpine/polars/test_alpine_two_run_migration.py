"""No ratings, writes, downloads, model calls or accepted-data reads."""
import copy
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import unittest
import tempfile
from unittest.mock import patch

from alpine_results_backfill import BackfillError
from alpine_results_gap import MissingRace
import alpine_two_run_migration as migration

GAP = MissingRace('2026-11-22','M',2027,3,'Gurgl','Austria','Slalom',
                 'https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=131582')
FIX = Path(__file__).parent/'tests/fixtures/131582-participation.html'


def inspected():
    return migration.inspect_source(FIX.read_bytes(), GAP)


def event(race=4, discipline='Giant Slalom', season=2027):
    return migration.event_metadata(MissingRace('2026-11-29','M',season,race,'Fixture','AUT',discipline,
        'https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid='+str(131600+race)))


class MigrationTests(unittest.TestCase):
    def test_real_retained_parser_public_projection_and_no_ratings(self):
        inspection = inspected()
        summary = migration.source_receipt(inspection)
        self.assertEqual(summary['observation_count'],68)
        self.assertEqual(summary['public_count'],67)
        self.assertEqual(summary['eligible_count'],67)
        self.assertEqual(summary['classified_count'],25)
        manifest, files = migration.observation_export([inspection])
        entry=manifest['events'][0];raw=files[entry['observations']['file']]
        self.assertEqual(hashlib.sha256(raw).hexdigest(),entry['observations']['sha256'])
        rows=[json.loads(line) for line in raw.splitlines()]
        self.assertEqual(len(rows),68)
        self.assertEqual(sum(r['result_status']!='DNS1' for r in rows),67)
        self.assertTrue(all(r['canonical_athlete_id'] is None for r in rows))
        self.assertEqual(manifest['inputs'],dict(bundle_manifest_sha256=None,activation_authority_sha256=None))
        self.assertFalse(any('ratings' in r or 'Points' in r for r in rows))
        terminal=[r for r in rows if r['result_status']!='FINISHED']
        self.assertTrue(all(r['official_place'] is None for r in terminal))
        self.assertTrue(all(v is False for v in inspection['effects'].values()))

    def test_source_only_export_rejects_unqualified_extra_fields(self):
        original=inspected()
        for field,value in (('ratings',{'Overall':1234}),('Points',100),
                            ('Elo',1300),('Pelo',1300),('previous_elo',1200),
                            ('new_elo',1400),('change',200),('ratings',None),
                            ('arbitrary_extra','forbidden')):
            bad=copy.deepcopy(original);bad['observations'][0][field]=value
            with self.subTest(field=field,value=value):
                with self.assertRaisesRegex(ValueError,'closed source-only'):
                    migration.source_receipt(bad)
                with self.assertRaisesRegex(ValueError,'closed source-only'):
                    migration.observation_export([bad])

    def test_dns2_visible_dns1_internal_and_bottom_tied(self):
        inspection=inspected()
        # Synthetic same-tier DNS2 counterfactual, never presented as official evidence.
        row=next(r for r in inspection['observations'] if r['result_status']=='DNF2')
        row.update(result_status='DNS2',run2_status='DNS')
        summary=migration.source_receipt(inspection)
        self.assertEqual(summary['status_counts']['DNS2'],1)
        self.assertEqual(summary['public_count'],67)
        bottoms=[r for r in inspection['observations'] if r['result_status'] in {'DNF1','DSQ1'}]
        self.assertEqual(len({r['elo_order'] for r in bottoms}),1)

    def test_source_and_performance_mutations_reject(self):
        base=inspected()
        for change in ('event','source','local','official','order','dns','canonical','duplicate','unknown','bool'):
            bad=copy.deepcopy(base);row=bad['observations'][-1]
            if change=='event':row['event_id']='FIS:AL:race:999:final:M'
            if change=='source':row['source_sha256']='f'*64
            if change=='local':row['race']=99
            if change=='official':row['official_place']=99
            if change=='order':next(r for r in bad['observations'] if r['elo_eligible'])['elo_order']=999
            if change=='dns':next(r for r in bad['observations'] if r['result_status']=='DNS1')['elo_order']=99
            if change=='canonical':row['canonical_athlete_id']='99'
            if change=='duplicate':bad['observations'].append(copy.deepcopy(row))
            if change=='unknown':row['result_status']='UNKNOWN'
            if change=='bool':row['elo_eligible']=1
            with self.subTest(change=change),self.assertRaises(ValueError):migration.source_receipt(bad)
        with self.assertRaises(ValueError):migration.observation_export([base,base])

    def test_corrupt_raw_rejected_by_actual_parser(self):
        with self.assertRaises(BackfillError):migration.inspect_source(b'<html>not an official event</html>',GAP)

    def test_resume_retains_missing_events_and_full_dependency(self):
        receipt=migration.source_receipt(inspected())
        frozen=migration.catalogue([receipt['event'],event(),event(5,'Downhill')],{'accepted_metadata':'a'*64})
        first=migration.build_inventory(frozen,[receipt])
        self.assertEqual(first['selected_events'],2)
        self.assertEqual(first['retained_source_receipt_events'],1)
        self.assertFalse(first['source_receipt_coverage_complete'])
        self.assertFalse(first['rating_ready'])
        self.assertEqual(first['replay_dependency']['catalogue_all_discipline_events'],3)
        self.assertTrue(first['replay_dependency']['global_max_and_full_season_counts_required'])
        self.assertTrue(first['replay_dependency']['all_subsequent_events_and_season_rollovers_required'])
        self.assertFalse(first['replay_dependency']['earliest_checkpoint_assumed'])
        self.assertEqual(first,migration.build_inventory(frozen,[receipt]))
        with self.assertRaises(ValueError):migration.build_inventory(frozen,[receipt,receipt])

    def test_resume_tamper_and_invented_authority_reject(self):
        receipt=migration.source_receipt(inspected());frozen=migration.catalogue([receipt['event']],{'accepted_metadata':'a'*64})
        for field,value in [('classified_count',True),('public_count',999),('unresolved_eligible_count',0),
                            ('identity_authority_sha256','b'*64),('source_sha256','not-a-hash'),('effects',{}),('effects',dict.fromkeys(migration.EFFECTS,0))]:
            bad=copy.deepcopy(receipt);bad[field]=value
            with self.subTest(field=field),self.assertRaises(ValueError):migration.build_inventory(frozen,[bad])
        bad=copy.deepcopy(frozen);bad['events'].append(event())
        with self.assertRaises(ValueError):migration.build_inventory(bad)
        with self.assertRaises(ValueError):migration.catalogue([receipt['event'],receipt['event']],{'source':'a'*64})

    def test_candidate_bridge_is_full_cohort_and_never_execution_authority(self):
        receipt=migration.source_receipt(inspected());frozen=migration.catalogue([receipt['event']],{'accepted_metadata':'a'*64})
        inventory=migration.build_inventory(frozen,[receipt])
        plan={'schema_version':'nordicnumbers.alpine-persisted-repair-plan/v1','season':2027,
              'rating_policy':'existing_formula_corrected_full_suffix','events':[{'event':asdict(GAP)}]}
        bridge=migration.candidate_bridge(frozen,inventory,plan)
        self.assertFalse(bridge['execution_authorized'])
        self.assertIn('complete_identity_and_state_authority',bridge['remaining_gates'])
        self.assertIn('revalidate_all_retained_raw_sources_and_receipts',bridge['remaining_gates'])
        bad=copy.deepcopy(plan);bad['events']=[]
        with self.assertRaises(ValueError):migration.candidate_bridge(frozen,inventory,bad)
        incomplete=migration.build_inventory(frozen)
        with self.assertRaises(ValueError):migration.candidate_bridge(frozen,incomplete,plan)

    def test_foreign_or_multivalue_native_identity_rejects(self):
        for url in [GAP.results_url+'&sectorcode=AL',GAP.results_url+'&raceid=',GAP.results_url.replace('AL','CC')]:
            gap=MissingRace(**dict(asdict(GAP),results_url=url))
            with self.subTest(url=url),self.assertRaises(ValueError):migration.event_metadata(gap)


class MetadataDiscoveryTests(unittest.TestCase):
    def test_once_consumed_multiline_crlf_metadata_and_alias_rows_preserved(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'synthetic.csv'
            raw=b'\xef\xbb\xbfDate,Season,Race,Distance,City,Country,Event,Elo,Exp\r\n2026-02-07,2026,29,Slalom,"Two\r\nlines",AUT,Olympic Games,SECRET_RATING,SECRET_EXP\r\n2026-02-07,2026,29,Slalom,"Two\r\nlines",AUT,Winter Games,SECRET_RATING,SECRET_EXP\r\n2026-05-01,2026,0,Offseason,Fixture,AUT,Offseason,SECRET_RATING,SECRET_EXP\r\n'
            path.write_bytes(raw);digest=hashlib.sha256(raw).hexdigest()
            result=migration.discover_metadata(path,'M',digest)
            self.assertEqual(result['source'],dict(bytes=len(raw),sha256=digest))
            self.assertEqual((result['competitive_rows'],result['noncompetitive_rows'],result['two_run_local_events']),(2,1,1))
            self.assertEqual(result['events'][1]['event_labels'],['Olympic Games','Winter Games'])
            self.assertEqual(result['events'][1]['accepted_rows'],2)
            self.assertTrue(all(e['native_event_id'] is None for e in result['events']))
            self.assertNotIn('SECRET',json.dumps(result))
            with self.assertRaises(ValueError):migration.discover_metadata(path,'M','f'*64)
            with self.assertRaises(ValueError):migration.discover_metadata(path,'M',digest,max_bytes=8)
            path.write_bytes(raw+b'bad,truncated\n')
            with self.assertRaises(ValueError):migration.discover_metadata(path,'M',hashlib.sha256(path.read_bytes()).hexdigest())

    def test_changed_consumed_source_and_links_reject(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'synthetic.csv';raw=b'Date,Season,Race,Distance,City,Country,Event\n2026-11-22,2027,3,Slalom,Fixture,AUT,World Cup\n';path.write_bytes(raw)
            real=migration.os.fstat;calls=[]
            def drift(fd):
                value=real(fd);calls.append(fd)
                if len(calls)==1:path.write_bytes(raw+b'bad\n')
                return value
            with patch.object(migration.os,'fstat',side_effect=drift),self.assertRaises(ValueError):migration.discover_metadata(path,'M',hashlib.sha256(raw).hexdigest())
            link=Path(directory)/'link';link.symlink_to(path)
            with self.assertRaises(ValueError):migration.discover_metadata(link,'M',hashlib.sha256(raw).hexdigest())
