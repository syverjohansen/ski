"""Closed-season history snapshots for deterministic replay regression tests."""

import csv
from pathlib import Path


def closed_season_histories(source: Path, destination: Path, season: int) -> Path:
    destination.mkdir(parents=True)
    for name in (
        "men_chrono.csv",
        "ladies_chrono.csv",
        "men_team_chrono.csv",
        "team_sprint_chrono.csv",
    ):
        with (source / name).open(newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            fields = reader.fieldnames
            rows = [row for row in reader if int(row["Season"]) <= season]
        with (destination / name).open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
    return destination
