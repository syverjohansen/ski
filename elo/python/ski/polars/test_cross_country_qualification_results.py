import copy
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from datetime import date
from unittest.mock import patch
import csv

from cross_country_results_backfill import BackfillError, acquire_backfill, parse_classified_results, validate_official_classification
from cross_country_results_gap import ScheduleRace, ScheduleAudit
from cross_country_qualification_results import acquire_qualifications, merge_qualifications

HERE = Path(__file__).resolve().parent
FIXTURES = HERE / 'tests/fixtures'


def html(race_id):
    return (FIXTURES / f'cc-trondheim-{race_id}.html').read_bytes()


def acquire(final):
    return acquire_qualifications(html(final), f'https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid={final}',
                                  fetcher=lambda url: html(url.rsplit('=', 1)[-1]))


class QualificationResultsTests(unittest.TestCase):
    def test_appended_nonqualifiers_are_not_main_placings(self):
        for race_id in (46936, 46937):
            rows = parse_classified_results(html(race_id))
            self.assertEqual([r['place'] for r in rows], [1, 2, 3])
            self.assertNotIn('280142', [r['fis_competitor_id'] for r in rows])
            self.assertNotIn('278596', [r['fis_competitor_id'] for r in rows])

    def test_complete_fields_have_their_own_date_distance_and_rank(self):
        races = acquire(46936) + acquire(46937)
        self.assertEqual([(r['fis_race_id'], len(r['results'])) for r in races], [('46928', 59), ('46929', 82)])
        for r in races:
            self.assertEqual((r['date'], r['distance_km'], r['category'], r['stage']),
                             ('2025-02-26', 7.5, 'WSCQUA', 'qualification'))
        men = {r['fis_competitor_id']: r['place'] for r in races[1]['results']}
        self.assertEqual(men['280142'], 81)  # 179 is appended final-page numbering.
        self.assertNotIn('281546', men)  # Jaramillo is unclassified.

    def test_wrong_source_date_sex_or_incomplete_field_rejects(self):
        url = 'https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=46936'
        for broken in [html(46929), html(46928).replace(b'26.02.2025', b'04.03.2025'),
                       html(46928).replace(b'competitorid=278596', b'competitorid=999999')]:
            with self.assertRaises(BackfillError):
                acquire_qualifications(html(46936), url, fetcher=lambda _: broken)

    def test_qualification_cannot_be_accepted_as_scheduled_main_race(self):
        with self.assertRaisesRegex(BackfillError, 'separate race'):
            validate_official_classification(html(46928), SimpleNamespace(date='2025-02-26', sex='L', distance='7.5'))

    def test_repeated_backfill_is_idempotent_and_conflicts_fail(self):
        races = acquire(46936) + acquire(46937)
        document = merge_qualifications([], races)
        self.assertEqual(document, merge_qualifications(races, races))
        changed = copy.deepcopy(races)
        changed[0]['results'][0]['place'] = 99
        with self.assertRaisesRegex(BackfillError, 'conflicting'):
            merge_qualifications(races, changed)

    def test_committed_results_have_one_row_per_official_identity(self):
        document = json.loads((HERE / 'excel365/qualification_results.json').read_text())
        self.assertEqual(sum(len(r['results']) for r in document['races']), 141)
        for race in document['races']:
            self.assertEqual(len({r['fis_competitor_id'] for r in race['results']}), len(race['results']))
            self.assertFalse(any('Elo' in r or 'ID' in r for r in race['results']))

    def test_automatic_fallback_preserves_main_and_qualification_boundaries(self):
        gap = ScheduleRace('2025-03-04', 'L', 2025, 23, 'Trondheim', 'Norway',
                           '10', 'C', '0', '3', '0', '0', '0', '0', '1',
                           'https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=46936')
        audit = ScheduleAudit(1, 0, 0, 1, 0, (gap,))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch('cross_country_results_backfill.audit_results', return_value=audit):
                report = acquire_backfill(schedule=root/'input/schedule.csv', men_chrono=root/'input/men.csv',
                    ladies_chrono=root/'input/ladies.csv', as_of=date(2025, 3, 4), output_dir=root/'output',
                    fetcher=lambda url: html(url.rsplit('=', 1)[-1]))
            with (root/'output/results.csv').open() as handle:
                main = list(csv.DictReader(handle))
            qualification = json.loads((root/'output/qualification_results.json').read_text())
            self.assertEqual(report['qualification_race_ids'], ['46928'])
            self.assertEqual(len(main), 3)
            self.assertTrue(all(r['date'] == '2025-03-04' and r['distance'] == '10' for r in main))
            self.assertEqual(len(qualification['races'][0]['results']), 59)

    def test_reviewed_translations_preserve_exact_source_witnesses(self):
        review = json.loads((HERE/'excel365/qualification_identity_translations.json').read_text())
        source = json.loads((HERE/'excel365/qualification_results.json').read_text())
        self.assertEqual(review['review_method'], 'user_confirmed')
        self.assertFalse(review['same_race_confirmation'])
        self.assertEqual(len(review['confirmed_pairs']), 10)
        for pair in review['confirmed_pairs']:
            witness = pair['qualification_witness']
            race = next(r for r in source['races'] if r['sex'] == pair['Sex'] and r['fis_race_id'] == witness['fis_race_id'])
            row = next(r for r in race['results'] if r['fis_competitor_id'] == pair['FIScompetitorID'])
            self.assertEqual((row['fis_code'], row['place']), (pair['FIScode'], witness['place']))
            self.assertEqual(race['source_sha256'], witness['source_sha256'])
            self.assertEqual((witness['date'], witness['category']), ('2025-02-26', 'WSCQUA'))
