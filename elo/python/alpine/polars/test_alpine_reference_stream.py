"""Fictional consumed-byte controls; no state or ratings."""
import csv
import hashlib
import io
import subprocess
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch
import alpine_archive_init as archive
from alpine_repair_common import RepairError


class ReferenceStreamTests(unittest.TestCase):
    def fixture(self, root):
        path = root / 'reference.csv'
        raw = b'ID,Sex,Date,Skier,Nation,Birthday\n1,L,2020-01-01,Approved,Test,2000-01-01\n'
        path.write_bytes(raw)
        return path, raw, {'L': {'path': str(path), 'sha256': hashlib.sha256(raw).hexdigest(), 'source_path': 'reference.csv'}}

    def test_replacement_between_opens_cannot_supply_unhashed_rows(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            path, raw, spec = self.fixture(root)
            opener = archive._reference_stream
            opened = []
            @contextmanager
            def replacing(ref, base):
                opened.append(ref)
                with opener(ref, base) as stream:
                    yield stream
                path.write_bytes(raw.replace(b'Approved', b'UNAUTHORIZED'))
            with patch.object(archive, '_reference_stream', replacing):
                rows, _ = archive.reference_rows(spec, root, {('L', '1')})
            self.assertEqual(len(opened), 1)
            self.assertEqual(rows[('L', '1')][0]['row']['Skier'], 'Approved')
            with self.assertRaisesRegex(RepairError, 'consumed byte hash'):
                archive.reference_rows(spec, root, {('L', '1')})

    def test_changed_consumed_bytes_and_unselected_tail_reject(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            _, raw, spec = self.fixture(root)
            for changed in (raw.replace(b'Approved', b'UNAUTHORIZED'), raw + b'2,L,2020-01-02,Other,Test,2000-01-01\n'):
                @contextmanager
                def supplied(ref, base):
                    yield io.BytesIO(changed)
                with self.subTest(changed=changed), patch.object(archive, '_reference_stream', supplied):
                    with self.assertRaisesRegex(RepairError, 'consumed byte hash'):
                        archive.reference_rows(spec, root, {('L', '1')})

    def test_early_parser_stop_requires_eof(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            path, raw, spec = self.fixture(root)
            path.write_bytes(raw * 10000)
            reader = csv.DictReader
            def stopped(text):
                actual = reader(text)
                class Stop:
                    fieldnames = actual.fieldnames
                    def __iter__(self):
                        return iter(())
                return Stop()
            with patch.object(archive.csv, 'DictReader', stopped):
                with self.assertRaisesRegex(RepairError, 'full stream'):
                    archive.reference_rows(spec, root, {('L', '1')})

    def test_valid_file_and_git_identical(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            path, raw, spec = self.fixture(root)
            relative = 'elo/python/alpine/polars/excel365/all_ladies_scrape.csv'
            spec['L']['source_path'] = relative
            expected = archive.reference_rows(spec, root, {('L', '1')})
            target = root / relative
            target.parent.mkdir(parents=True)
            target.write_bytes(raw)
            def git(*args):
                return subprocess.check_output(['git', '-C', str(root), *args], stderr=subprocess.STDOUT).decode().strip()
            git('init', '-q')
            git('add', relative)
            git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'fictional')
            ref = {'git_repository': str(root), 'git_revision': git('rev-parse', 'HEAD'), 'source_path': relative, 'sha256': spec['L']['sha256']}
            self.assertEqual(expected, archive.reference_rows({'L': ref}, root, {('L', '1')}))
