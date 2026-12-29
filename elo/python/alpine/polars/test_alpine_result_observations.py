"""Focused source-observation cases; normal CLI acceptance is a separate scenario."""
import copy
import unittest
from bs4 import BeautifulSoup
from alpine_results_gap import MissingRace
from alpine_result_observations import normalize_final_source, held_observations, attach_occurrences, context_rows
from test_alpine_participation_integration import source_html


class ResultObservationNormalizationTest(unittest.TestCase):
    def test_exact_accepted_predecessor_bridge_and_unknown_rejection(self):
        import alpine_results_participation as participation
        self.assertTrue(participation.compatible_checkpoint_producer('d614ffe32839efaa33254a505cb44c4dc5d88c536595a0baeb779922461bf12f'))
        self.assertFalse(participation.compatible_checkpoint_producer('0' * 64))

    def test_ready_corrected_preview_binds_all_contexts_without_rejecting_itself(self):
        from alpine_result_observations import validated_resolutions, RESOLUTIONS, PHASE, PROFILE
        event = dict(event_id='FIS:AL:9002', source_namespace='FIS:AL', source_event_id='9002', sex='M', season=2027, date='2026-12-13', race=9, discipline='Giant Slalom', city='Testville', country='USA', source_sha256='2'*64, source_result_hold=False, source_normalization={'status':'ready','profile':PROFILE})
        conflict = {**event, 'source_sha256':'1'*64, 'source_result_hold':True, 'source_normalization':{'status':'held','profile':PROFILE}}
        ledger = dict(contexts=[dict(event=conflict, source_sha256='1'*64), dict(event=event, source_sha256='2'*64)], pending=[dict(event_id=event['event_id'])])
        decision = dict(event_id=event['event_id'], phase=PHASE, held_source_sha256s=['1'*64,'2'*64], corrected_source_sha256='2'*64, reviewer='fictional reviewer', reason='complete corrected source', evidence=['fixture://complete'], decision='accept_complete_corrected_source')
        value = dict(schema=RESOLUTIONS, decisions=[decision])
        self.assertIn(event['event_id'], validated_resolutions(value, events=[event], ledger=ledger))
        with self.assertRaisesRegex(ValueError, 'SOURCE_PREIMAGES'):
            validated_resolutions(dict(schema=RESOLUTIONS, decisions=[{**decision,'held_source_sha256s':['1'*64]}]), events=[event], ledger=ledger)
        with self.assertRaisesRegex(ValueError, 'SOURCE_PREIMAGES'):
            validated_resolutions(dict(schema=RESOLUTIONS, decisions=[{**decision,'corrected_source_sha256':'1'*64}]), events=[{**event,'source_sha256':'1'*64}], ledger=ledger)

    def test_normalized_profile_does_not_infer_eligibility_from_unresolved_status(self):
        from alpine_result_observations import validate_profile_row, PROFILE, PHASE
        row = dict(observation_profile=PROFILE, result_phase=PHASE, outcome_resolution='unresolved', source_alternative_count=2, result_status='UNRESOLVED_SOURCE_RESULT', official_place=None, elo_eligible=False, placing_points_eligible=False, source_unadmitted=True, result_alternatives=[{},{}])
        validate_profile_row(row)
        with self.assertRaisesRegex(ValueError, 'UNRESOLVED_NO_NUMERIC'):
            validate_profile_row({**row,'elo_eligible':True})
        with self.assertRaisesRegex(ValueError, 'ACCOUNTING_PROFILE'):
            validate_profile_row({**row,'observation_profile':'unknown'})
        import alpine_registry_queue as queue
        event=dict(event_id='FIS:AL:9002',sex='M',date='2026-12-13',source_result_hold=False,source_normalization=dict(profile=PROFILE,status='ready',selected_final_logical_observation_count=1,selected_final_occurrence_count=2))
        with self.assertRaisesRegex(ValueError, 'unresolved requires whole-event hold'):
            queue.project(events=[event],observations=[{**row,'event_id':event['event_id'],'source_occurrences':[{},{}]}],store=queue.queue.empty_store(),ledger=dict(schema_version=queue.LEDGER,contexts=[],pending=[]),accepted_bindings={},cutoff='2026-12-13')

    def fixture(self):
        raw = source_html('9002', 'M', '2026-12-13', 'Giant Slalom', True)
        gap = MissingRace(date='2026-12-13', sex='M', season=2027, race=9,
                          distance='Giant Slalom', city='Testville', country='USA',
                          results_url='https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=9002')
        return raw, gap

    def test_exact_duplicates_retain_occurrences_and_peer_values(self):
        raw, gap = self.fixture()
        soup = BeautifulSoup(raw, 'html.parser')
        target = soup.select_one('#events-info-results .table-row')
        target.insert_after(copy.copy(target))
        duplicated = str(soup).encode()
        derived, report = normalize_final_source(duplicated, gap)
        self.assertEqual(report['status'], 'ready')
        self.assertEqual(report['exact_duplicate_occurrences'], 1)
        again, repeated = normalize_final_source(derived, gap)
        self.assertEqual(repeated['exact_duplicate_occurrences'], 0)
        from alpine_two_run_results import parse_two_run_results
        self.assertEqual(parse_two_run_results(derived, gap), parse_two_run_results(raw, gap))
        self.assertEqual(parse_two_run_results(again, gap), parse_two_run_results(raw, gap))
        group = next(g for g in report['groups'] if g['key'][4] == '1001')
        self.assertEqual(len(next(iter(group['variants'].values()))['source_occurrences']), 2)
        _, original_report = normalize_final_source(raw, gap)
        self.assertEqual(context_rows(attach_occurrences(parse_two_run_results(derived, gap)['observations'], report)), context_rows(attach_occurrences(parse_two_run_results(raw, gap)['observations'], original_report)))
        self.assertEqual(raw, self.fixture()[0])

    def test_conflicting_results_never_select_a_rank_or_modify_peers(self):
        raw, gap = self.fixture()
        soup = BeautifulSoup(raw, 'html.parser')
        target = soup.select_one('#events-info-results .table-row')
        conflict = copy.copy(target)
        conflict.select_one('.g-row').find_all('div', recursive=False)[0].string = '9'
        target.insert_after(conflict)
        derived, report = normalize_final_source(str(soup).encode(), gap)
        self.assertIsNone(derived)
        self.assertEqual(report['reason_codes'], ['result_observation_conflict'])
        rows = held_observations(report)
        target = next(r for r in rows if r['fis_competitor_id'] == '1001')
        self.assertIsNone(target['official_place'])
        self.assertFalse(target['elo_eligible'])
        self.assertEqual({v['observation']['outcome']['official_place'] for v in target['result_alternatives']}, {1, 9})
        self.assertEqual(next(r for r in rows if r['fis_competitor_id'] == '1002')['official_place'], 2)
        self.assertEqual(len(rows), 5)

    def test_ties_and_gaps_preserve_every_peer_rank(self):
        raw, gap = self.fixture()
        soup = BeautifulSoup(raw, 'html.parser')
        for row, rank in zip(soup.select('#events-info-results .table-row'), ('1', '1', '4')):
            row.select_one('.g-row').find_all('div', recursive=False)[0].string = rank
        target = soup.select_one('#events-info-results .table-row')
        target.insert_after(copy.copy(target))
        derived, report = normalize_final_source(str(soup).encode(), gap)
        self.assertEqual(report['status'], 'ready')
        ranks = [r.select_one('.g-row').find_all('div', recursive=False)[0].get_text() for r in BeautifulSoup(derived, 'html.parser').select('#events-info-results .table-row')]
        self.assertEqual(ranks, ['1', '1', '4'])

    def test_explicit_unsupported_run_is_held_not_collapsed(self):
        raw, gap = self.fixture()
        soup = BeautifulSoup(raw, 'html.parser')
        target = soup.select_one('#events-info-results .table-row')
        run = copy.copy(target)
        run['data-run'] = '1'
        target.insert_after(run)
        derived, report = normalize_final_source(str(soup).encode(), gap)
        self.assertIsNone(derived)
        self.assertIn('unsupported_result_phase', report['reason_codes'])
        self.assertEqual(report['source_occurrence_count'], 6)


if __name__ == '__main__':
    unittest.main()
