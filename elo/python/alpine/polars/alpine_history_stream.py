"""Verified CSV snapshots and bounded raw-prefix storage for Alpine repair.

No state/rating math. Every original row is validated by the caller; selected
identity indexes and K counts never filter the byte-preserving prefix projection.
"""

import csv
import hashlib
import io
import os
import shutil
from pathlib import Path
import tempfile
from collections import Counter, defaultdict
from array import array
from alpine_repair_common import require, digest, RepairError


class VerifiedCSV:
    """One source open, hash exactly consumed bytes, require EOF before acceptance."""

    def __init__(self, ref, root):
        require(
            set(ref) == {"path", "sha256"}, "input reference requires path and sha256"
        )
        p = Path(ref["path"])
        self.path = p.resolve() if p.is_absolute() else (root / p).resolve()
        self.expected = ref["sha256"]
        self.sha = hashlib.sha256()
        self.eof = False
        self.pending = []
        self.first = True

    def __enter__(self):
        self.file = self.path.open("rb")
        try:
            self.reader = csv.reader(self.lines(), strict=True)
            self.fields = next(self.reader, None)
            require(
                self.fields and len(self.fields) == len(set(self.fields)),
                "duplicate/empty CSV header",
            )
            self.header = b"".join(self.pending)
            self.pending.clear()
            return self
        except csv.Error as error:
            self.file.close()
            raise RepairError("invalid CSV syntax") from error
        except BaseException:
            self.file.close()
            raise

    def lines(self):
        # Standard CSV physical endings: CR, LF, CRLF, including quoted newlines.
        # Decode BOM only at the beginning of the file, never within a value.
        buffer = b""
        while True:
            chunk = self.file.read(65536)
            if chunk:
                self.sha.update(chunk)
                buffer += chunk
            start = 0
            i = 0
            while i < len(buffer):
                if buffer[i] not in (10, 13):
                    i += 1
                    continue
                if buffer[i] == 13 and i + 1 == len(buffer) and chunk:
                    break
                end = (
                    i
                    + 1
                    + (buffer[i] == 13 and i + 1 < len(buffer) and buffer[i + 1] == 10)
                )
                raw = buffer[start:end]
                self.pending.append(raw)
                yield raw.decode("utf-8-sig" if self.first else "utf-8")
                self.first = False
                start = end
                i = end
            buffer = buffer[start:]
            if not chunk:
                if buffer:
                    self.pending.append(buffer)
                    yield buffer.decode("utf-8-sig" if self.first else "utf-8")
                    self.first = False
                self.eof = True
                return

    def __iter__(self):
        end = self.reader.line_num
        try:
            for values in self.reader:
                start, end = end, self.reader.line_num
                require(
                    len(values) == len(self.fields), "history/CSV row width mismatch"
                )
                raw = b"".join(self.pending)
                self.pending.clear()
                yield {
                    "row": dict(zip(self.fields, values)),
                    "raw": raw,
                    "line": start + 1,
                    "sha256": digest(raw),
                }
        except csv.Error as error:
            raise RepairError("invalid CSV syntax") from error

    def __exit__(self, kind, value, tb):
        try:
            if kind is None:
                require(self.eof, "CSV parser did not consume full stream")
                require(
                    self.sha.hexdigest() == self.expected,
                    "consumed CSV byte hash differs",
                )
        finally:
            self.file.close()


class PrefixSnapshot:
    def __init__(self, fields, header, directory=None):
        self.file = None
        self.owner = Path(tempfile.mkdtemp(prefix=".history-", dir=directory))
        self.path = self.owner / "prefix.csv"
        self.fields = fields
        self.file = self.path.open("wb")
        os.chmod(self.path, 0o600)
        self.file.write(header)
        self.sha = hashlib.sha256(header)
        self.size = len(header)
        self.count = 0
        self.index = defaultdict(list)
        self.source_lines = array("Q")
        self.last_byte = header[-1:]

    def add(self, record, indexed):
        raw = record["raw"]
        offset = self.size
        self.file.write(raw)
        self.sha.update(raw)
        self.size += len(raw)
        self.count += 1
        self.last_byte = raw[-1:]
        self.source_lines.append(record["line"])
        if indexed:
            self.index[record["row"]["ID"]].append((offset, len(raw), record["line"]))

    def seal(self):
        self.file.close()
        self.file = None
        require(
            self.last_byte in (b"\n", b"\r"), "prefix must end at complete CSV record"
        )

    def __deepcopy__(self, memo):
        # Immutable verified snapshot; never duplicate full history data on copy.
        return self

    def close(self):
        if self.file is not None:
            self.file.close()
            self.file = None
        if self.owner.exists():
            shutil.rmtree(self.owner)

    def __del__(self):
        try:
            self.close()
        except OSError:
            pass

    def read_bytes(self):
        # Compatibility accessor for small direct callers/tests. Production uses
        # hashes and ownership transfer, never materializes this byte string.
        with self.path.open("rb") as f:
            return f.read(self.size)

    def move_to(self, target):
        require(not target.exists(), "compatibility destination already exists")
        os.replace(self.path, target)
        self.path = target
        if self.owner.exists():
            shutil.rmtree(self.owner)  # only the now-empty private spool directory


class PrefixRecords:
    def __init__(self, snapshot):
        self.snapshot = snapshot

    def __len__(self):
        return self.snapshot.count

    def __eq__(self, other):
        return isinstance(other, PrefixRecords) and self.snapshot is other.snapshot

    def __iter__(self):
        # Private already-verified snapshot: parse one row at a time.
        s = self.snapshot
        # Use the same physical parser on the prefix only, including its header.
        ref = {"path": str(s.path), "sha256": s.sha.hexdigest()}
        # After transfer the file includes a suffix: normal iteration is only used
        # before transfer. Indexed reads remain bounded by recorded prefix offsets.
        with VerifiedCSV(ref, Path.cwd()) as reader:
            for index, record in enumerate(reader):
                record["line"] = s.source_lines[index]
                yield record

    def for_id(self, cid):
        s = self.snapshot
        with s.path.open("rb") as f:
            for offset, length, line in s.index.get(cid, ()):
                f.seek(offset)
                raw = f.read(length)
                require(len(raw) == length, "private prefix record truncated")
                values = next(csv.reader(io.StringIO(raw.decode("utf-8"), newline="")))
                require(len(values) == len(s.fields), "private prefix width differs")
                yield {
                    "row": dict(zip(s.fields, values)),
                    "raw": raw,
                    "line": line,
                    "sha256": digest(raw),
                }


class KCountRows:
    """Reiterable three-field rows; unchanged K helper still counts each entry."""

    def __init__(self, counts):
        self.counts = counts

    def __eq__(self, other):
        return isinstance(other, KCountRows) and self.counts == other.counts

    def __iter__(self):
        for (season, distance, event), count in self.counts.items():
            row = {"Season": season, "Distance": distance, "Event": event}
            for _ in range(count):
                yield row


class HistoryInfo(dict):
    def __missing__(self, key):
        if key == "prefix_bytes":
            return self["_snapshot"].read_bytes()
        raise KeyError(key)


class CompatibilityProjection:
    def __init__(self, snapshot, suffix):
        self.snapshot = snapshot
        self.suffix = suffix

    def __bytes__(self):
        return self.snapshot.read_bytes() + self.suffix

    def __eq__(self, other):
        return (
            isinstance(other, CompatibilityProjection)
            and self.snapshot.sha.hexdigest() == other.snapshot.sha.hexdigest()
            and self.snapshot.size == other.snapshot.size
            and self.suffix == other.suffix
        )

    def write_to(self, path):
        self.snapshot.move_to(path)
        with path.open("ab") as f:
            f.write(self.suffix)


def history_snapshot(
    ref,
    root,
    sex,
    required,
    season_limit,
    calendar,
    integer,
    *,
    selected_ids=None,
    spool_directory=None,
    retain_prefix=True,
    retain_checkpoint_records=False,
):
    snapshot = None
    checkpoint_records = []
    suffix = []
    ids = set()
    counts = Counter()
    prefix_sha = hashlib.sha256()
    prefix_size = 0
    prefix_count = 0
    last_byte = None
    try:
        with VerifiedCSV(ref, root) as reader:
            require(
                required <= set(reader.fields), "history schema missing required fields"
            )
            prefix_sha.update(reader.header)
            prefix_size = len(reader.header)
            last_byte = reader.header[-1:]
            if retain_prefix:
                snapshot = PrefixSnapshot(reader.fields, reader.header, spool_directory)
            for record in reader:
                row = record["row"]
                require(row["Sex"] == sex, "wrong-sex history row")
                calendar(row["Date"])
                season = integer(row["Season"], "history season", 1)
                require(
                    season <= season_limit,
                    "unexpected future season outside replacement scope",
                )
                integer(row["Race"], "history race")
                require(bool(row["ID"]), "empty canonical history ID")
                ids.add(row["ID"])
                if season < season_limit:
                    raw = record["raw"]
                    prefix_sha.update(raw)
                    prefix_size += len(raw)
                    prefix_count += 1
                    last_byte = raw[-1:]
                    counts[(row["Season"], row["Distance"], row["Event"])] += 1
                    if snapshot:
                        snapshot.add(
                            record, selected_ids is None or row["ID"] in selected_ids
                        )
                    elif retain_checkpoint_records and (selected_ids is None or row["ID"] in selected_ids):
                        # Source proof only: selected records, no duplicate raw-prefix byte buffer.
                        checkpoint_records.append(record)
                else:
                    suffix.append(record)
            require(prefix_count > 0, "no pre-season checkpoint history")
            require(
                last_byte in (b"\n", b"\r"), "prefix must end at complete CSV record"
            )
        if snapshot:
            snapshot.seal()
        return HistoryInfo(
            path=reader.path,
            sha256=ref["sha256"],
            fields=reader.fields,
            prefix=PrefixRecords(snapshot) if snapshot else (checkpoint_records if retain_checkpoint_records else ()),
            suffix=suffix,
            prefix_sha256=prefix_sha.hexdigest(),
            prefix_size=prefix_size,
            prefix_count=prefix_count,
            all_ids=ids,
            k_history=KCountRows(counts),
            _snapshot=snapshot,
        )
    except BaseException:
        if snapshot:
            snapshot.close()
        raise
