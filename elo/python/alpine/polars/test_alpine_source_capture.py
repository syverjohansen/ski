"""Fictional stdlib controls; no real source/history or model imports.

The AST loader executes exact stdlib-only functions from the normal module.
Its atomic-wrapper controls replace the failing acquisition body and ISO date
parser; they do not claim a full pandas/CLI integration run.
"""
from __future__ import annotations

import ast
import csv
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import unittest
from unittest.mock import patch
from collections.abc import Iterable


SOURCE = Path(__file__).with_name("alpine_startlist_replay.py")


def load_functions():
    tree = ast.parse(SOURCE.read_text())
    names = {
        "ReplayError", "race_id_from_url", "validate_isolated_output",
        "retain_unvalidated_parser_source", "write_prediction_identity_report",
        "build_replay_atomic",
    }
    body = [node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names]
    constants = next(node for node in tree.body if isinstance(node, ast.Assign)
                     and any(isinstance(t, ast.Name) and t.id == "RACES_COLUMNS" for t in node.targets))
    namespace = dict(Path=Path, UTC=UTC, datetime=datetime, hashlib=hashlib,
                     json=json, os=os, re=re, shutil=shutil, tempfile=tempfile, csv=csv,
                     Iterable=Iterable, Callable=object, MIN_HISTORY_MATCH_RATE=0.8,
                     fetch_html=lambda _: None)
    # Avoid annotations importing pandas, not exercised by these functions.
    code = compile(ast.Module(body=[constants, *body], type_ignores=[]), str(SOURCE), "exec",
                   flags=__import__("__future__").annotations.compiler_flag)
    exec(code, namespace)
    namespace["parse_logical_date"] = lambda value: datetime.fromisoformat(value)
    return namespace, tree


def race():
    return dict(Date="2099-01-02", Startlist="https://www.fis-ski.com/DB/general/results.html?sectorcode=AL&raceid=999999",
                Sex="L", City="Fictional", Country="Test", Distance="Slalom", Period="1", Championship="0", Race="1")


class SourceCaptureTests(unittest.TestCase):
    def setUp(self):
        self.ns, self.tree = load_functions()

    def test_actual_atomic_failure_retains_unvalidated_text_without_candidate_csvs(self):
        with tempfile.TemporaryDirectory() as text:
            root = Path(text)
            output = root / "output"
            accepted = root / "accepted"
            accepted.mkdir()
            originals = [accepted / name for name in ("races.csv", "men.csv", "ladies.csv")]
            for f in originals:
                f.write_bytes(b"accepted untouched\n")
            html = "<html>Fictional \u00c5 actor; no roster authority</html>"
            original_error = self.ns["ReplayError"]("known alias missing supplied history")

            def failed_acquisition(**kwargs):
                stage = kwargs["output_dir"]
                self.ns["retain_unvalidated_parser_source"](stage, html=html, race=race(),
                    logical_date="2099-01-02", origin="network_parser_text")
                (stage / "startlist_races_ladies.csv").write_text("partial must not escape")
                raise original_error

            self.ns["build_replay"] = failed_acquisition
            with self.assertRaises(self.ns["ReplayError"]) as raised:
                self.ns["build_replay_atomic"](logical_date="2099-01-02", races_path=originals[0],
                    men_history_path=originals[1], ladies_history_path=originals[2], output_dir=output,
                    omit_unresolved=True)
            self.assertIs(original_error, raised.exception)
            captured = (output / "reports/source-captures/L-999999.html").read_bytes()
            receipt = json.loads((output / "reports/source-captures/L-999999.json").read_text())
            self.assertEqual(html.encode("utf-8"), captured)
            self.assertEqual(hashlib.sha256(captured).hexdigest(), receipt["source_sha256"])
            self.assertEqual(len(captured), receipt["source_bytes"])
            self.assertEqual("utf8_of_consumed_parser_text_not_http_wire_bytes", receipt["representation"])
            for key in ("context_validated", "identity_validated", "full_field_proven", "pre_race_issuance_proven", "prediction_eligible", "publication_eligible"):
                self.assertIs(False, receipt[key])
            self.assertIsNotNone(datetime.fromisoformat(receipt["observed_at"]).tzinfo)
            self.assertEqual("2099-01-02", receipt["logical_date_claim"])
            self.assertNotEqual("2099-01-02", receipt["observed_at"][:10])
            blocked = json.loads((output / "reports/prediction-identity-report.json").read_text())
            self.assertEqual("blocked", blocked["status"])
            self.assertFalse(blocked["prediction_eligible"])
            self.assertEqual(str(original_error), blocked["error"])
            self.assertFalse(list(output.glob("*.csv")))
            self.assertFalse(list(root.glob(".output.staging.*")))
            self.assertTrue(all(f.read_bytes() == b"accepted untouched\n" for f in originals))

    def test_capture_precedes_parser_validation_and_identity_only_for_normal_omission_route(self):
        build = next(n for n in self.tree.body if isinstance(n, ast.FunctionDef) and n.name == "build_replay")
        calls = {name: [n for n in ast.walk(build) if isinstance(n, ast.Call)
                       and isinstance(n.func, ast.Name) and n.func.id == name]
                 for name in ("retain_unvalidated_parser_source", "parse_archived_results", "validate_prediction_source", "resolve_participant_identities")}
        capture = calls["retain_unvalidated_parser_source"][0]
        self.assertEqual(1, len(calls["retain_unvalidated_parser_source"]))
        self.assertTrue(all(capture.lineno < rows[0].lineno for name, rows in calls.items() if name != "retain_unvalidated_parser_source"))
        # Select the smallest containing If; outer gender conditions may contain it too.
        guards = [n for n in ast.walk(build) if isinstance(n, ast.If) and capture in list(ast.walk(n))]
        guarded = min(guards, key=lambda n: n.end_lineno - n.lineno)
        self.assertEqual("omit_unresolved and html", ast.unparse(guarded.test))
        self.assertEqual("source_origin", ast.unparse(next(k.value for k in capture.keywords if k.arg == "origin")))

    def test_bad_keys_and_duplicate_capture_fail_without_overwriting_original(self):
        with tempfile.TemporaryDirectory() as text:
            output = Path(text)
            capture = self.ns["retain_unvalidated_parser_source"]
            for bad in ({**race(), "Sex": "../L"}, {**race(), "Startlist": "no-native"}):
                with self.assertRaises(self.ns["ReplayError"]):
                    capture(output, html="toy", race=bad, logical_date="2099-01-02", origin="fixture_parser_text")
            self.assertFalse(list(output.iterdir()))
            capture(output, html="original", race=race(), logical_date="2099-01-02", origin="fixture_parser_text")
            with self.assertRaises(FileExistsError):
                capture(output, html="replacement", race=race(), logical_date="2099-01-02", origin="fixture_parser_text")
            self.assertEqual(b"original", (output / "reports/source-captures/L-999999.html").read_bytes())

    def test_persistence_failure_stops_instead_of_success_or_unavailable(self):
        with tempfile.TemporaryDirectory() as text:
            output = Path(text) / "output"
            real_open = Path.open
            def fail_receipt(path, *args, **kwargs):
                if path.name == "L-999999.json":
                    raise OSError("fictional disk persistence failure")
                return real_open(path, *args, **kwargs)
            with patch.object(Path, "open", fail_receipt):
                with self.assertRaisesRegex(OSError, "persistence failure"):
                    self.ns["retain_unvalidated_parser_source"](output, html="toy", race=race(),
                        logical_date="2099-01-02", origin="fixture_parser_text")
            self.assertFalse((output / "reports/source-captures/L-999999.json").exists())
            self.assertFalse(list(output.glob("*.csv")))


if __name__ == "__main__":
    unittest.main(failfast=True)
