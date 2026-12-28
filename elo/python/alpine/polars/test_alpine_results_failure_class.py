"""Actual normal CLI preserves failure cause separately from provider context."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import test_alpine_participation_integration as integration
from test_alpine_participation_integration import source_html


class CausalFailureCLI(unittest.TestCase):
    def run_case(self, bad_cache=False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = integration.NormalParticipationIntegrationTest()
            accepted = fixture.fixture(root)
            rows = fixture.schedule(accepted)
            bootstrap, bootstrap_sha = fixture.bootstrap(root, accepted, rows)
            cache = root / 'cache'
            (cache / 'raw').mkdir(parents=True)
            sources = []
            for index, row in enumerate(rows):
                native = row['Startlist'].split('raceid=')[1]
                raw = source_html(native, row['Sex'], '2026-12-12', row['Distance'])
                if row['Sex'] == 'M':
                    raw = raw.replace(b'Actor1', b'Unreviewed One')
                name = f'raw/{native}-final.html'
                (cache / name).write_bytes(raw)
                sources.append(dict(source_url=row['Startlist'], source_file=name,
                                    source_sha256=hashlib.sha256(raw).hexdigest()))
            # Bind the fictional bootstrap to these exact altered source pages.
            authority = json.loads(bootstrap.read_bytes())
            authority['source_pages'] = {row['source_url']: row['source_sha256'] for row in sources}
            bootstrap.write_text(json.dumps(authority, sort_keys=True) + '\n')
            bootstrap_sha = hashlib.sha256(bootstrap.read_bytes()).hexdigest()
            receipt = (json.dumps({'races': sources}) + '\n').encode()
            (cache / 'report.json').write_bytes(receipt)
            output = root / 'output'
            provider = output / 'provider-readiness/report.json'
            provider.parent.mkdir(parents=True)
            # This is the external retained-receipt boundary. Parsing, identity
            # mapping, the exception and the normal report writer remain real.
            provider_raw = (json.dumps({'schema_version': 'nordicnumbers.provider-result-readiness/v1',
                                        'fatal': False, 'failure_class': 'schedule_history_boundary_pending'}) + '\n').encode()
            provider.write_bytes(provider_raw)
            before = {p.name: p.read_bytes() for p in accepted.glob('*.csv')}
            command = [sys.executable, '-B', str(Path(__file__).with_name('alpine_results_update.py')),
                       '--schedule', str(accepted / 'races.csv'), '--men-chrono', str(accepted / 'men_chrono.csv'),
                       '--ladies-chrono', str(accepted / 'ladies_chrono.csv'),
                       '--aliases', str(accepted / 'fis_identity_aliases.csv'), '--as-of', '2026-12-13',
                       '--output-root', str(output), '--participation-bootstrap', str(bootstrap),
                       '--participation-bootstrap-sha256', bootstrap_sha, '--acquisition-cache', str(cache),
                       '--acquisition-cache-sha256', '0' * 64 if bad_cache else hashlib.sha256(receipt).hexdigest()]
            env = dict(os.environ, GIT_NO_LAZY_FETCH='1', GIT_NO_REPLACE_OBJECTS='1',
                       GIT_ALLOW_PROTOCOL='', GIT_TERMINAL_PROMPT='0', PYTHONDONTWRITEBYTECODE='1')
            result = subprocess.run(command, cwd=accepted, env=env, capture_output=True, timeout=20)
            self.assertNotEqual(result.returncode, 0)
            report = json.loads((output / 'report.json').read_bytes())
            self.assertEqual(report['provider_failure_class'], 'schedule_history_boundary_pending')
            self.assertEqual(report['provider_readiness_sha256'], hashlib.sha256(provider_raw).hexdigest())
            self.assertEqual(before, {p.name: p.read_bytes() for p in accepted.glob('*.csv')})
            self.assertEqual(provider.read_bytes(), provider_raw)
            return report

    def test_identity_failure_does_not_inherit_provider_pending(self):
        report = self.run_case()
        self.assertEqual(report['failure_class'], 'identity_mismatch')
        self.assertEqual(report['error_code'], 'identity_resolution_failed')
        self.assertIn('IdentityError', report['error'])

    def test_other_failure_does_not_inherit_provider_pending(self):
        report = self.run_case(bad_cache=True)
        self.assertEqual(report['failure_class'], 'unknown_failure')
        self.assertNotIn('error_code', report)


if __name__ == '__main__':
    unittest.main()
