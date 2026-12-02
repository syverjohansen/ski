"""Exact-byte/parser/K/proof controls using wholly synthetic CSV histories."""

import csv, hashlib, io, tempfile, unittest
from pathlib import Path
from unittest.mock import patch
from alpine_repair_common import RepairError
from alpine_history_stream import VerifiedCSV, CompatibilityProjection
from alpine_persisted_repair import history_input, STREAMS, PREVIOUS_COLUMNS
from alpine_results_elo_replay import calculate_k_factors


def legacy_history(ref):
    """Small-fixture oracle: pre8566 whole-buffer reader, not production code."""
    data = Path(ref["path"]).read_bytes()
    assert hashlib.sha256(data).hexdigest() == ref["sha256"]
    raw_lines = data.splitlines(keepends=True)
    reader = csv.reader(data.decode("utf-8-sig").splitlines(keepends=True))
    fields = next(reader)
    end = reader.line_num
    header = b"".join(raw_lines[:end])
    prefix = []
    suffix = []
    for values in reader:
        start, end = end, reader.line_num
        row = dict(zip(fields, values))
        raw = b"".join(raw_lines[start:end])
        record = {
            "row": row,
            "raw": raw,
            "line": start + 1,
            "sha256": hashlib.sha256(raw).hexdigest(),
        }
        (prefix if int(row["Season"]) < 2027 else suffix).append(record)
    return {
        "fields": fields,
        "prefix": prefix,
        "suffix": suffix,
        "prefix_bytes": header + b"".join(r["raw"] for r in prefix),
    }


def fixture(path, ending="\r\n", interleave=True):
    fields = [
        "Date",
        "Season",
        "Race",
        "ID",
        "Sex",
        "Event",
        "Distance",
        "Place",
        "Exp",
        *STREAMS,
        *PREVIOUS_COLUMNS.values(),
        "Odd\nHeader",
    ]
    rows = []
    for season, cid, discipline in [
        (2025, "1", "Slalom"),
        (2027, "2", "Giant Slalom"),
        (2026, "1", "Giant Slalom"),
        (2026, "3", "Downhill"),
    ]:
        rows.append(
            {
                **{s: "1300.25" for s in [*STREAMS, *PREVIOUS_COLUMNS.values()]},
                "Date": f"{season}-01-01",
                "Season": str(season),
                "Race": "1",
                "ID": cid,
                "Sex": "L",
                "Event": "World Cup",
                "Distance": discipline,
                "Place": "1",
                "Exp": "2",
                "Odd\nHeader": 'Fictional, "é"\r\n\ufeffembedded',
            }
        )
    if not interleave:
        rows.sort(key=lambda r: int(r["Season"]))
    out = io.StringIO(newline="")
    writer = csv.DictWriter(out, fieldnames=fields, lineterminator=ending)
    writer.writeheader()
    writer.writerows(rows)
    raw = b"\xef\xbb\xbf" + out.getvalue().encode()
    path.write_bytes(raw)
    return {"path": str(path), "sha256": hashlib.sha256(raw).hexdigest()}


class HistoryStreamTests(unittest.TestCase):
    def test_BOM_multiline_CRLF_and_CR_reference_bytes_lines_and_indexes(self):
        for ending in ("\r\n", "\n", "\r"):
            with self.subTest(ending=ending), tempfile.TemporaryDirectory() as d:
                root = Path(d)
                ref = fixture(root / "history.csv", ending)
                old = legacy_history(ref)
                new = history_input(ref, root, "L", selected_ids={"1"})
                self.assertEqual(list(new["prefix"]), old["prefix"])
                self.assertEqual(new["suffix"], old["suffix"])
                self.assertEqual(new["prefix_bytes"], old["prefix_bytes"])
                self.assertEqual(
                    new["prefix_sha256"],
                    hashlib.sha256(old["prefix_bytes"]).hexdigest(),
                )
                self.assertEqual(
                    list(new["prefix"].for_id("1")),
                    [r for r in old["prefix"] if r["row"]["ID"] == "1"],
                )
                self.assertEqual(list(new["prefix"].for_id("3")), [])
                self.assertEqual(new["all_ids"], {"1", "2", "3"})
                current = [
                    {"season": 2027, "distance": s}
                    for s in (
                        "Downhill",
                        "Super G",
                        "Giant Slalom",
                        "Slalom",
                        "Combined",
                    )
                ]
                self.assertEqual(
                    calculate_k_factors(new["k_history"], current, 2027),
                    calculate_k_factors(
                        [r["row"] for r in old["prefix"]], current, 2027
                    ),
                )
                new["_snapshot"].close()

    def test_validator_mode_has_no_prefix_spool_and_retains_suffix(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            ref = fixture(root / "history.csv")
            old = legacy_history(ref)
            h = history_input(ref, root, "L", retain_prefix=False, spool_directory=root)
            self.assertIsNone(h["_snapshot"])
            self.assertEqual(h["prefix"], ())
            self.assertEqual(h["prefix_count"], len(old["prefix"]))
            self.assertEqual(h["suffix"], old["suffix"])
            self.assertEqual(
                h["prefix_sha256"], hashlib.sha256(old["prefix_bytes"]).hexdigest()
            )
            self.assertEqual(list(root.glob(".history-*")), [])

    def test_projection_moves_prefix_without_duplicate_copy_or_readbytes(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            ref = fixture(root / "history.csv", interleave=False)
            h = history_input(ref, root, "L", spool_directory=root)
            snapshot = h["_snapshot"]
            oldpath = snapshot.path
            inode = oldpath.stat().st_ino
            target = root / "projection.csv"
            with patch.object(
                snapshot,
                "read_bytes",
                side_effect=AssertionError(
                    "production prefix materialization forbidden"
                ),
            ):
                CompatibilityProjection(
                    snapshot, b"".join(r["raw"] for r in h["suffix"])
                ).write_to(target)
            self.assertFalse(oldpath.exists())
            self.assertEqual(target.stat().st_ino, inode)
            self.assertEqual(target.read_bytes(), Path(ref["path"]).read_bytes())
            snapshot.close()
            self.assertTrue(target.exists())

    def test_changed_consumed_source_and_bad_unselected_row_reject(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            p = root / "history.csv"
            ref = fixture(p)
            raw = p.read_bytes()
            p.write_bytes(raw.replace(b"Fictional", b"CHANGED__"))
            with self.assertRaisesRegex(RepairError, "consumed CSV byte hash"):
                history_input(ref, root, "L", spool_directory=root)
            self.assertEqual(list(root.glob(".history-*")), [])
            ref = fixture(p)
            raw = p.read_bytes().replace(
                b"2026-01-01,2026,1,3,L", b"2026-01-01,2026,1,3,M"
            )
            p.write_bytes(raw)
            ref["sha256"] = hashlib.sha256(raw).hexdigest()
            with self.assertRaisesRegex(RepairError, "wrong-sex"):
                history_input(ref, root, "L", selected_ids={"1"}, spool_directory=root)

    def test_verified_prefix_survives_source_replacement_and_early_stop_rejects(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            p = root / "history.csv"
            ref = fixture(p)
            h = history_input(ref, root, "L")
            expected = list(h["prefix"])
            p.write_text("untrusted replacement")
            self.assertEqual(list(h["prefix"]), expected)
            h["_snapshot"].close()
            ref = fixture(p)
            with self.assertRaisesRegex(RepairError, "full stream"):
                with VerifiedCSV(ref, root) as reader:
                    next(iter(reader))

    def test_same_consumed_snapshot_and_single_source_open(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            p = root / "history.csv"
            ref = fixture(p)
            original = p.read_bytes()
            actual = Path.open
            opens = []

            class Replacing:
                def __init__(self, file):
                    self.file = file
                    self.replaced = False

                def read(self, size):
                    data = self.file.read(size)
                    if not self.replaced:
                        self.replaced = True
                        with actual(p, "wb") as f:
                            f.write(original.replace(b"Fictional", b"Altered__"))
                    return data

                def close(self):
                    self.file.close()

            def opening(path, *args, **kwargs):
                f = actual(path, *args, **kwargs)
                if path.resolve() == p.resolve() and args and args[0] == "rb":
                    opens.append(True)
                    return Replacing(f)
                return f

            with patch.object(Path, "open", opening):
                h = history_input(ref, root, "L")
            self.assertEqual(len(opens), 1)
            self.assertIn("Fictional", next(iter(h["prefix"]))["row"]["Odd\nHeader"])
            h["_snapshot"].close()

    def test_unclosed_quote_and_truncated_prefix_reject(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            path = root / "history.csv"
            ref = fixture(path)
            raw = path.read_bytes()
            # Unterminated final quoted value cannot silently absorb EOF.
            malformed = raw.rsplit(b'"', 1)[0] + b"\r\n"
            path.write_bytes(malformed)
            ref["sha256"] = hashlib.sha256(malformed).hexdigest()
            with self.assertRaisesRegex(RepairError, "invalid CSV"):
                history_input(ref, root, "L", spool_directory=root)
            self.assertEqual(list(root.glob(".history-*")), [])
            ref = fixture(path)
            raw = path.read_bytes().rstrip(b"\r\n")
            path.write_bytes(raw)
            ref["sha256"] = hashlib.sha256(raw).hexdigest()
            with self.assertRaisesRegex(RepairError, "complete CSV record"):
                history_input(ref, root, "L")

    def test_synthetic_history_heap_budget(self):
        import tracemalloc

        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            path = root / "synthetic.csv"
            original = legacy_history(fixture(path))
            row = dict(original["prefix"][0]["row"])
            with path.open("w", newline="") as file:
                writer = csv.DictWriter(
                    file, fieldnames=original["fields"], lineterminator="\r\n"
                )
                writer.writeheader()
                for i in range(15000):
                    row.update(ID=str(i % 1000), Race=str(i + 1))
                    writer.writerow(row)
            with path.open("rb") as file:
                ref = {
                    "path": str(path),
                    "sha256": hashlib.file_digest(file, "sha256").hexdigest(),
                }
            own_trace = not tracemalloc.is_tracing()
            if own_trace:
                tracemalloc.start()
            baseline = tracemalloc.get_traced_memory()[0]
            tracemalloc.reset_peak()
            history = None
            try:
                history = history_input(
                    ref, root, "L", selected_ids={"1"}, spool_directory=root
                )
                peak = tracemalloc.get_traced_memory()[1] - baseline
                self.assertEqual(history["prefix_count"], 15000)
                self.assertLess(
                    peak,
                    4 * 1024**2,
                    "history must not retain whole-file buffers or row dictionaries",
                )
            finally:
                if history is not None:
                    history["_snapshot"].close()
                if own_trace:
                    tracemalloc.stop()

    def test_actual_fictional_writer_never_materializes_prefix_bytes(self):
        from test_alpine_stream_checkpoint import stream_fixture
        from test_alpine_persisted_repair import dump
        from alpine_persisted_repair import write_candidate
        from alpine_history_stream import PrefixSnapshot

        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            plan, path, output, _, _, _ = stream_fixture(root)
            plan_sha = hashlib.sha256(path.read_bytes()).hexdigest()
            release = dump(
                root / "fictional-release.json",
                {
                    "phase": "isolated_rating_candidate",
                    "plan_sha256": plan_sha,
                    "source_code_sha256": plan["source_code_sha256"],
                    "execution_released": True,
                },
            )
            with patch.object(
                PrefixSnapshot,
                "read_bytes",
                side_effect=AssertionError("writer must transfer the spool"),
            ):
                result = write_candidate(
                    path,
                    plan_sha,
                    output,
                    release_receipt=Path(release["path"]),
                    expected_release_sha256=release["sha256"],
                )
            self.assertEqual(result["status"], "candidate_complete_not_published")

    def test_metadata_proofs_match_literal_reference_rows(self):
        from test_alpine_stream_checkpoint import stream_fixture
        from alpine_stream_checkpoint import validate_stream_policy

        with tempfile.TemporaryDirectory() as d:
            plan, path, out, histories, observations, _ = stream_fixture(Path(d))
            literal = {
                sex: {**h, "prefix": legacy_history(plan["histories"][sex])["prefix"]}
                for sex, h in histories.items()
            }
            self.assertEqual(
                validate_stream_policy(
                    plan["stream_checkpoint"],
                    path.parent,
                    histories,
                    observations,
                    STREAMS,
                    PREVIOUS_COLUMNS,
                ),
                validate_stream_policy(
                    plan["stream_checkpoint"],
                    path.parent,
                    literal,
                    observations,
                    STREAMS,
                    PREVIOUS_COLUMNS,
                ),
            )


if __name__ == "__main__":
    unittest.main()
