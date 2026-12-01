"""Strict, deterministic I/O for isolated Alpine repair candidates."""

from __future__ import annotations
import hashlib
import json
import math
from datetime import date
from pathlib import Path


class RepairError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise RepairError(message)


def canonical_bytes(value):
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def object_hash(value):
    return digest(canonical_bytes(value))


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, f"duplicate JSON key: {key}")
        result[key] = value
    return result


def parse_json(data):
    return json.loads(
        data,
        object_pairs_hook=_unique_object,
        parse_constant=lambda s: (_ for _ in ()).throw(
            RepairError(f"nonfinite JSON: {s}")
        ),
    )


def pinned_bytes(ref, root):
    require(set(ref) == {"path", "sha256"}, "input reference requires path and sha256")
    path = Path(ref["path"])
    path = path.resolve() if path.is_absolute() else (root / path).resolve()
    data = path.read_bytes()
    require(digest(data) == ref["sha256"], f"input hash mismatch: {path}")
    return data, path


def pinned_json(ref, root):
    data, path = pinned_bytes(ref, root)
    return parse_json(data), path


def relative_file(root, name):
    require(
        isinstance(name, str) and name and not Path(name).is_absolute(),
        "relative file required",
    )
    path = (root / name).resolve()
    require(
        path.is_relative_to(root.resolve()) and path != root.resolve(),
        "path escapes evidence/bundle root",
    )
    return path


def calendar(value):
    require(
        isinstance(value, str) and date.fromisoformat(value).isoformat() == value,
        "ISO calendar date required",
    )
    return value


def integer(value, label, minimum=0):
    require(not isinstance(value, bool), f"invalid {label}")
    text = str(value)
    require(
        text.isascii()
        and text.isdigit()
        and str(int(text)) == text
        and int(text) >= minimum,
        f"invalid {label}",
    )
    return int(text)


def finite(value, label):
    require(not isinstance(value, bool) and value not in (None, ""), f"missing {label}")
    number = float(value)
    require(math.isfinite(number), f"nonfinite {label}")
    return number


def stamped(row, field):
    require(field not in row, f"duplicate hash field {field}")
    return {**row, field: object_hash(row)}


def check_stamp(row, field):
    require(
        row.get(field) == object_hash({k: v for k, v in row.items() if k != field}),
        f"invalid {field}",
    )


def jsonl_bytes(rows):
    return b"".join(canonical_bytes(row) + b"\n" for row in rows)
