#!/usr/bin/env python3
"""Reconcile every accepted individual event in one season, then replay Elo.

Mapped input must come from retained official final classifications. Partial
season repairs are rejected so a bad earlier race cannot silently seed ratings.
Only isolated candidates and their hash receipt are written.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
from collections import defaultdict
from pathlib import Path

from skijump_results_elo_replay import (
    STREAMS,
    ReplayError,
    _identity,
    _metadata_at,
    _read,
    replay_sex,
    validate_mapped_results,
    validate_output_dir,
)


def reconcile_classifications(history, mapped, *, season):
    validate_mapped_results(mapped)
    events = defaultdict(list)
    for row in mapped:
        if int(row["season"]) != season or row["event_kind"] != "individual":
            raise ReplayError("reconciliation requires target-season individual finals")
        events[_identity(row)].append(row)
    expected = {
        _identity(row)
        for row in history
        if int(row["Season"]) == season
        and row["Race"] != "0"
        and row["TeamEvent"] == "0"
        and row["Event"] != "Standings"
    }
    if not expected or set(events) != expected:
        raise ReplayError(
            "reconciliation must cover every accepted individual event in the season"
        )
    preserved = [dict(row) for row in history if _identity(row) not in expected]
    for key, results in sorted(events.items(), key=lambda item: item[0].event_date):
        old = [row for row in history if _identity(row) == key]
        template = old[0]
        by_id = {row["ID"]: row for row in old}
        for result in results:
            athlete_id = result["canonical_athlete_id"]
            metadata = by_id.get(athlete_id) or _metadata_at(
                history, athlete_id, result["date"]
            )
            if not metadata:
                raise ReplayError(f"no accepted athlete metadata for {athlete_id}")
            row = dict(template)
            for field in ("Skier", "Nation", "ID", "Birthday", "Age", "Exp"):
                if field in metadata:
                    row[field] = metadata[field]
            row.update(
                ID=athlete_id,
                Skier=result["canonical_name"],
                Nation=result["canonical_nation"],
                Place=result["place"],
            )
            preserved.append(row)
    return preserved


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def reconcile(
    *,
    mapped_results: Path,
    men_chrono: Path,
    ladies_chrono: Path,
    season: int,
    output_dir: Path,
):
    validate_output_dir(output_dir, [mapped_results, men_chrono, ladies_chrono])
    _, mapped = _read(mapped_results)
    if not mapped:
        raise ReplayError("official final classifications are empty")
    report = {"season": season, "mapped_sha256": sha(mapped_results), "histories": {}}
    candidates = []
    for sex, path in [("M", men_chrono), ("L", ladies_chrono)]:
        fields, history = _read(path)
        rows = [row for row in mapped if row["canonical_sex"] == sex]
        corrected = reconcile_classifications(history, rows, season=season)
        prefix = sex
        stream_paths = {
            stream: path.parent
            / (f"{prefix}.csv" if stream == "Overall" else f"{prefix}_{stream}.csv")
            for stream in STREAMS
        }
        streams = {stream: _read(source)[1] for stream, source in stream_paths.items()}
        rebuilt, factors, changed = replay_sex(
            corrected, [], season=season, fields=fields, stream_histories=streams
        )
        # No historical season can be modified by a current-season correction.
        before = [row for row in history if int(row["Season"]) < season]
        after = [row for row in rebuilt if int(row["Season"]) < season]
        if before != after:
            raise ReplayError("reconciliation changed an earlier season")
        candidates.append((path.name, fields, rebuilt))
        report["histories"][sex] = {
            "input_sha256": sha(path),
            "input_rows": len(history),
            "output_rows": len(rebuilt),
            "k_factors": factors,
            "stream_sha256": {
                stream: sha(source) for stream, source in stream_paths.items()
            },
            "official_events": sorted({row["date"] for row in rows}),
            "official_rows": len(rows),
            "earlier_seasons_unchanged": True,
        }
    output_dir.mkdir(parents=True, exist_ok=True)
    for name, fields, rows in candidates:
        target = output_dir / name
        with target.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        report["histories"]["M" if name.startswith("men") else "L"]["output_sha256"] = (
            sha(target)
        )
    (output_dir / "reconciliation-report.json").write_text(
        json.dumps(report, indent=2) + "\n"
    )
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ["mapped-results", "men-chrono", "ladies-chrono", "output-dir"]:
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--season", required=True, type=int)
    print(json.dumps(reconcile(**vars(parser.parse_args())), indent=2))


if __name__ == "__main__":
    main()
