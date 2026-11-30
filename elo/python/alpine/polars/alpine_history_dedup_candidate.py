"""Build deletion-only Alpine history candidates from an explicit evidence map.

No network, rating calculations, accepted-file writes or name guessing. Every
retained CSV record is copied verbatim. A conflicting pair aborts the entire run.
"""

from __future__ import annotations

import argparse
import csv
import difflib
import hashlib
import io
import json
import tempfile
from collections import defaultdict
from pathlib import Path


class RepairError(ValueError):
    pass


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_records(path: Path):
    raw = path.read_bytes()
    lines = raw.splitlines(keepends=True)
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""))
    fields = reader.fieldnames
    if not fields or len(fields) != len(set(fields)):
        raise RepairError("missing or duplicate CSV columns")
    previous = reader.line_num
    records = []
    for row in reader:
        if None in row or any(value is None for value in row.values()):
            raise RepairError("malformed CSV record")
        end = reader.line_num
        records.append(
            {
                "row": row,
                "start": previous + 1,
                "end": end,
                "bytes": b"".join(lines[previous:end]),
            }
        )
        previous = end
    return raw, b"".join(lines[:1]), fields, records


def repair_history(path: Path, sex: str, mapping: dict):
    raw, header, fields, records = read_records(path)
    if sha(raw) != mapping["source_sha256"][sex]:
        raise RepairError(f"input hash mismatch: {sex}")
    if not {
        "Sex",
        "Season",
        "Race",
        "Date",
        "ID",
        "Event",
        "Skier",
        "Elo",
        "Pelo",
    } <= set(fields):
        raise RepairError("required semantic/rating columns missing")
    events = {}
    for event in mapping["events"]:
        if event["fields"]["Sex"] == sex:
            key = tuple(event["fields"][name] for name in ("Sex", "Season", "Race"))
            if key in events:
                raise RepairError(f"duplicate mapped event: {key}")
            events[key] = event
    groups = defaultdict(list)
    for index, record in enumerate(records):
        row = record["row"]
        key = tuple(row[name] for name in ("Sex", "Season", "Race"))
        if key in events:
            event = events[key]
            if any(row[name] != value for name, value in event["fields"].items()):
                raise RepairError(
                    f"event semantic mismatch at source line {record['start']}"
                )
            groups[(key, row["ID"])].append(index)
    removed, decisions, event_counts = set(), [], defaultdict(int)
    for (key, aid), indexes in sorted(groups.items()):
        if len(indexes) == 1:
            continue
        event = events[key]
        if len(indexes) != 2:
            raise RepairError(f"expected one alias pair: {key}/{aid}")
        pair = [records[index] for index in indexes]
        if {record["row"]["Event"] for record in pair} != set(mapping["event_aliases"]):
            raise RepairError(f"undeclared Event aliases: {key}/{aid}")
        keep_indexes = [
            index
            for index in indexes
            if records[index]["row"]["Event"] == mapping["canonical_event"]
        ]
        if len(keep_indexes) != 1:
            raise RepairError("canonical Event must select exactly one existing record")
        keep = keep_indexes[0]
        drop = next(index for index in indexes if index != keep)
        kept, dropped = records[keep], records[drop]
        differences = [
            name for name in fields if kept["row"][name] != dropped["row"][name]
        ]
        for name in differences:
            if name == "Event":
                continue
            allowed = event.get("exact_name_equivalences", {}).get(aid)
            if (
                name != "Skier"
                or allowed is None
                or {kept["row"]["Skier"], dropped["row"]["Skier"]} != set(allowed)
            ):
                raise RepairError(f"conflicting {name}: {key}/{aid}")
        removed.add(drop)
        event_counts[event["official_fis_race_id"]] += 1
        decisions.append(
            {
                "canonical_id": aid,
                "event_fields": event["fields"],
                "official_fis_race_id": event["official_fis_race_id"],
                "source_url": event["source_url"],
                "keep_source_lines": [kept["start"], kept["end"]],
                "drop_source_lines": [dropped["start"], dropped["end"]],
                "keep_record_sha256": sha(kept["bytes"]),
                "drop_record_sha256": sha(dropped["bytes"]),
                "permitted_differing_fields": differences,
                "compared_fields": fields,
                "rating_columns_identical": [
                    name
                    for name in fields
                    if name in {"Elo", "Pelo"} or name.endswith(("_Elo", "_Pelo"))
                ],
                "decision": "retain existing canonical-label bytes; remove declared alias record",
            }
        )
    for event in events.values():
        if event_counts[event["official_fis_race_id"]] != event["expected_pairs"]:
            raise RepairError(
                f"pair coverage mismatch for FIS {event['official_fis_race_id']}"
            )
    data = header + b"".join(
        record["bytes"] for index, record in enumerate(records) if index not in removed
    )
    receipt = {
        "sex": sex,
        "input_sha256": sha(raw),
        "candidate_sha256": sha(data),
        "input_records": len(records),
        "candidate_records": len(records) - len(removed),
        "removed_records": len(removed),
        "edited_retained_records": 0,
        "rating_cell_edits": 0,
        "retained_records_byte_identical": True,
        "event_removals": dict(sorted(event_counts.items())),
    }
    diff = "".join(
        difflib.unified_diff(
            raw.decode("utf-8").splitlines(True),
            data.decode("utf-8").splitlines(True),
            fromfile=f"accepted/{sex}_chrono.csv",
            tofile=f"candidate/{sex}_chrono.csv",
        )
    )
    return data, receipt, decisions, diff


def build_candidate(histories: dict[str, Path], mapping_path: Path, output: Path):
    output = output.resolve()
    if output.exists():
        raise RepairError(
            "output must be a new directory; accepted sources are never overwritten"
        )
    for path in [*histories.values(), mapping_path]:
        if (
            output == path.resolve()
            or output in path.resolve().parents
            or path.resolve().parent == output
        ):
            raise RepairError("output overlaps input")
    mapping_bytes = mapping_path.read_bytes()
    mapping = json.loads(mapping_bytes)
    if set(histories) != set(mapping["source_sha256"]):
        raise RepairError("input sex coverage does not match mapping")
    if (
        mapping["canonical_event"] not in mapping["event_aliases"]
        or len(set(mapping["event_aliases"])) != 2
    ):
        raise RepairError("mapping must declare exactly two distinct event aliases")
    products = {
        sex: repair_history(path, sex, mapping)
        for sex, path in sorted(histories.items())
    }
    receipt = {
        "schema": "nordicnumbers.alpine-deletion-candidate/v1",
        "source_revision": mapping["source_revision"],
        "mapping_sha256": sha(mapping_bytes),
        "histories": [item[1] for item in products.values()],
        "removed_records": sum(
            item[1]["removed_records"] for item in products.values()
        ),
        "publication": "disabled",
        "ratings_recomputed": False,
        "rating_validity": "retained cells identical; downstream and historical Elo validity NOT certified",
    }
    if receipt["removed_records"] != mapping["expected_total_removals"]:
        raise RepairError("total pair coverage mismatch")
    # Stage only after every input has passed. No partial repair is eligible.
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as temporary:
        stage = Path(temporary) / "candidate"
        stage.mkdir()
        for sex, (data, _, decisions, diff) in products.items():
            (stage / f"{sex}_chrono.csv").write_bytes(data)
            (stage / f"{sex}_decisions.json").write_text(
                json.dumps(decisions, indent=2) + "\n"
            )
            (stage / f"{sex}.diff").write_text(diff, newline="")
        receipt["artifacts_sha256"] = {
            p.name: sha(p.read_bytes()) for p in sorted(stage.iterdir())
        }
        for sex, path in histories.items():
            if sha(path.read_bytes()) != mapping["source_sha256"][sex]:
                raise RepairError("input changed during candidate construction")
        (stage / "receipt.json").write_text(
            json.dumps(receipt, indent=2, sort_keys=True) + "\n"
        )
        stage.rename(output)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--men-history", required=True, type=Path)
    parser.add_argument("--ladies-history", required=True, type=Path)
    parser.add_argument("--mapping", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    print(
        json.dumps(
            build_candidate(
                {"M": args.men_history, "L": args.ladies_history},
                args.mapping,
                args.output,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
