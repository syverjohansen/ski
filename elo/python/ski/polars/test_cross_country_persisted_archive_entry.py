"""Registry enrichment must retain the existing, source-verified A-tier entry path."""
import csv
import tempfile
import unittest
from pathlib import Path

from cross_country_archive_identity import REGISTRY, REQUIRED_ARCHIVES
from cross_country_results_identity import IdentityError, REGISTRY_FIELDS, map_identities
from cross_country_results_elo_replay import (
    AthleteState, BASE_ELO, EloReplayError, STREAMS, add_prediction_starting_states,
)


def write(path, fields, rows):
    with path.open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


class PersistedArchiveEntryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.archive = self.root / 'archive'
        self.archive.mkdir()
        self.fields = ['ID', 'Skier', 'Date', 'Nation', 'Birthday']
        for name in REQUIRED_ARCHIVES:
            write(self.archive / name, self.fields, [])
        self.men, self.ladies = self.archive / 'men.csv', self.archive / 'ladies.csv'
        write(self.men, self.fields, [dict(ID='1', Skier='Existing Athlete', Date='2026-12-01', Nation='Norway', Birthday='1990-01-01')])
        write(self.ladies, self.fields, [])
        self.aliases = self.archive / 'aliases.csv'
        write(self.aliases, ['sex', 'fis_competitor_id', 'fis_code', 'fis_name', 'canonical_id', 'canonical_name'], [])
        self.set_binding('77')
        self.set_archive('77')
        self.raw = dict(date='2026-12-12', sex='M', fis_competitor_id='12345', fis_code='3009999', name='ARCHIVED Athlete', nation='NOR')
        self.results = self.archive / 'results.csv'
        write(self.results, list(self.raw), [self.raw])

    def set_binding(self, local):
        row = dict(sex='M', fis_competitor_id='12345', fis_code='3009999', fis_name='ARCHIVED Athlete',
                   canonical_athlete_id=local, canonical_name='Archived Athlete', canonical_nation='Norway',
                   identity_match_method='persisted_fis_binding', binding_date='2026-12-01',
                   binding_method='source_corrob', binding_evidence='accepted-directory-and-local-evidence')
        write(self.archive / REGISTRY, REGISTRY_FIELDS, [row])

    def set_archive(self, local, day='2026-12-01', sex='M'):
        name = 'combined_men_scrape.csv' if sex == 'M' else 'combined_ladies_scrape.csv'
        write(self.archive / name, self.fields, [dict(ID=local, Skier='Archived Athlete', Date=day, Nation='Norway', Birthday='2000-01-01')])

    def map(self, *, archive=True, label='mapped'):
        return map_identities(results=self.results, men_chrono=self.men, ladies_chrono=self.ladies,
                              aliases_path=self.aliases, archive_root=self.archive if archive else None,
                              output_dir=self.root / label)

    def test_exact_existing_id_enters_primary_with_original_initializer(self):
        self.map()
        with (self.root / 'mapped/mapped_results.csv').open(newline='') as handle:
            candidate = next(csv.DictReader(handle))
        self.assertEqual(candidate['canonical_athlete_id'], '77')
        self.assertEqual(candidate['identity_match_method'], 'persisted_archive_identity')
        self.assertEqual(candidate['canonical_name'], 'Archived Athlete')
        self.assertEqual(candidate['canonical_birthday'], '2000-01-01')
        self.assertEqual(candidate['identity_archive_source'], 'combined_men_scrape.csv')
        candidate['race'] = '1'
        existing = AthleteState('Existing Athlete', 'Norway', '1990-01-01', 9, dict.fromkeys(STREAMS, 1520.0))
        states = {'1': existing}
        sources = add_prediction_starting_states(states=states, candidates=[candidate], sex='M', season=2027,
                                                  prediction_ledger=None, archive_root=self.archive)
        self.assertEqual(sources, {'77': 'newcomer_prior'})
        self.assertEqual(states['77'].ratings, dict.fromkeys(STREAMS, BASE_ELO))
        self.assertEqual(states['77'].experience, 0)
        self.assertIs(states['1'], existing)
        self.assertNotIn('3009999', states)
        bad = dict(candidate, fis_competitor_id='54321')
        with self.assertRaises(EloReplayError):
            add_prediction_starting_states(states={}, candidates=[bad], sex='M', season=2027,
                                            prediction_ledger=None, archive_root=self.archive)

    def test_negative_existing_local_id_is_not_reallocated(self):
        self.set_binding('-205937')
        self.set_archive('-205937')
        self.map()
        with (self.root / 'mapped/mapped_results.csv').open(newline='') as handle:
            self.assertEqual(next(csv.DictReader(handle))['canonical_athlete_id'], '-205937')

    def test_registry_alone_does_not_grant_history(self):
        with self.assertRaises(IdentityError):
            self.map(archive=False)
        self.assertFalse((self.root / 'mapped/mapped_results.csv').exists())

    def test_namesake_with_different_archive_id_is_not_substituted(self):
        self.set_archive('88')
        with self.assertRaises(IdentityError):
            self.map()

    def test_future_or_same_day_archive_does_not_prove_prior_identity(self):
        for i, day in enumerate(['2026-12-12', '2026-12-13']):
            self.set_archive('77', day)
            with self.assertRaises(IdentityError):
                self.map(label=f'future-{i}')

    def test_other_sex_archive_does_not_match(self):
        write(self.archive / 'combined_men_scrape.csv', self.fields, [])
        self.set_archive('77', sex='L')
        with self.assertRaises(IdentityError):
            self.map()


if __name__ == '__main__':
    unittest.main()
