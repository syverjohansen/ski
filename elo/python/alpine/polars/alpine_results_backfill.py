#!/usr/bin/env python3
"""Fetch audited Alpine results gaps into an isolated candidate artifact.

The command never modifies the accepted schedule, scrape, or chrono files.  It
uses those files only to discover completed gaps, then writes raw FIS evidence
under an operator-provided output directory for later identity mapping and Elo
replay.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import tempfile
import time
import unicodedata
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass
from datetime import date, datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, urlopen

from bs4 import BeautifulSoup

from alpine_results_gap import MissingRace, find_missing_races, load_schedule

RESULT_FIELDS = (
    "date",
    "sex",
    "season",
    "race",
    "city",
    "country",
    "distance",
    "place",
    "fis_competitor_id",
    "fis_code",
    "name",
    "nation",
    "source_url",
    "source_sha256",
)


class BackfillError(RuntimeError):
    """Raised when acquisition cannot produce a trustworthy candidate."""


@dataclass(frozen=True)
class RaceEvidence:
    date: str
    sex: str
    season: int
    race: int
    source_url: str
    source_sha256: str
    result_rows: int
    output_file: str
    source_file: str = ""


def validate_results_url(url: str) -> str:
    parsed = urlparse(url)
    query = parse_qs(parsed.query)
    race_ids = query.get("raceid", [])
    if (
        parsed.scheme != "https"
        or parsed.hostname != "www.fis-ski.com"
        or parsed.path != "/DB/general/results.html"
        or set(query) != {"sectorcode", "raceid"}
        or [value.upper() for value in query.get("sectorcode", [])] != ["AL"]
        or len(race_ids) != 1
        or not race_ids[0].isdigit()
    ):
        raise BackfillError(f"unsupported FIS results URL: {url}")
    return race_ids[0]


def fetch_html(url: str, attempts: int = 3) -> bytes:
    validate_results_url(url)
    request = Request(url, headers={"User-Agent": "NordicNumbers-Backfill/1.0"})
    for attempt in range(1, attempts + 1):
        try:
            with urlopen(request, timeout=30) as response:
                if response.status != 200:
                    raise BackfillError(
                        f"FIS returned HTTP {response.status} for {url}"
                    )
                return response.read()
        except HTTPError as exc:
            if exc.code < 500 or attempt == attempts:
                raise BackfillError(f"FIS request failed for {url}: {exc}") from exc
        except (TimeoutError, URLError) as exc:
            if attempt == attempts:
                raise BackfillError(f"FIS request failed for {url}: {exc}") from exc
        time.sleep(2 ** (attempt - 1))
    raise AssertionError("retry loop exited unexpectedly")


def _normalized(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value)
    return "".join(character for character in decomposed if character.isalnum()).lower()


def _event_kind(sex: str, distance: str) -> str:
    if sex not in {"M", "L"}:
        raise BackfillError(f"unsupported Alpine sex: {sex}")
    return f"{'Men' if sex == 'M' else 'Women'}'s {distance}"


def _reject_nonfinal_label(label: str) -> None:
    # Inspect event/result labels, never the whole page: a real two-run final
    # legitimately includes its 1st/2nd-run schedule and technical-data headings.
    if re.search(
        r"start\s*list|qualification|training|trial|provisional|unofficial|"
        r"(?:first|1st)\s*run|run\s*1\b",
        label,
        re.IGNORECASE,
    ):
        raise BackfillError(f"non-final Alpine classification: {label!r}")


def validate_page_identity(html: bytes, gap: MissingRace) -> None:
    soup = BeautifulSoup(html, "html.parser")
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    _reject_nonfinal_label(title)
    season_label = f"{gap.season - 1}/{gap.season}"
    if (
        not gap.city
        or _normalized(gap.city) not in _normalized(title)
        or season_label not in title
    ):
        raise BackfillError(
            f"FIS page identity mismatch for {gap.sex} race {gap.race}: {title!r}"
        )
    expected_kind = _normalized(_event_kind(gap.sex, gap.distance))
    selected = soup.select("select#raceid option[selected]")
    if len(selected) != 1 or selected[0].get("value") != validate_results_url(
        gap.results_url
    ):
        raise BackfillError("FIS selected competition does not match requested race ID")
    label = selected[0].get_text(" ", strip=True)
    match = re.fullmatch(r"(\d{2}\.\d{2}\.\d{4}) - (.+?) \| (WC|WSC|OWG)", label)
    if not match:
        raise BackfillError(f"unverified Alpine competition identity: {label!r}")
    day, kind, _category = match.groups()
    _reject_nonfinal_label(kind)
    try:
        observed_date = datetime.strptime(day, "%d.%m.%Y").date().isoformat()
    except ValueError as error:
        raise BackfillError(f"invalid Alpine competition date: {day!r}") from error
    header_kind = soup.select_one(".event-header__kind")
    header_dates = {
        node.get("data-date") for node in soup.select(".event-header__date [data-date]")
    }
    if (
        observed_date != gap.date
        or _normalized(kind) != expected_kind
        or header_kind is None
        or _normalized(header_kind.get_text(" ", strip=True)) != expected_kind
        or header_dates != {gap.date}
    ):
        raise BackfillError(
            f"FIS date/sex/discipline mismatch for {gap.sex}/{gap.date}/{gap.distance}"
        )


def _classified_container(soup: BeautifulSoup):
    containers = soup.select("#events-info-results")
    if len(containers) != 1:
        raise BackfillError("expected one Alpine final classification table")
    container = containers[0]
    section = container.find_parent("section")
    heading = container.find_previous("h3")
    header = container.find_previous(class_="table__head")
    kind = soup.select_one(".event-header__kind")
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    _reject_nonfinal_label(title)
    if kind:
        _reject_nonfinal_label(kind.get_text(" ", strip=True))
    if (
        section is None
        or heading is None
        or header is None
        or heading.find_parent("section") is not section
        or header.find_parent("section") is not section
        or heading.get_text(" ", strip=True).casefold() != "official results"
    ):
        raise BackfillError("Alpine table lacks a scoped official results heading")
    cells = header.select_one(".g-row.justify-sb")
    labels = (
        [
            _normalized(cell.get_text(" ", strip=True))
            for cell in cells.find_all("div", recursive=False)
        ]
        if cells
        else []
    )
    if labels[:6] != ["rank", "bib", "fiscode", "athlete", "year", "nation"]:
        raise BackfillError(
            "Alpine final requires Rank/Bib/FIS code/Athlete/Year/Nation columns"
        )
    discipline = _normalized(kind.get_text(" ", strip=True)) if kind else ""
    if discipline in {
        _normalized(_event_kind(sex, distance))
        for sex in ("M", "L")
        for distance in ("Slalom", "Giant Slalom")
    }:
        if labels[6:9] != ["run1", "run2", "tottime"]:
            raise BackfillError(
                "Alpine two-run final requires both runs and total time"
            )
        time_columns = (6, 7, 8)
    elif discipline in {
        _normalized(_event_kind(sex, distance))
        for sex in ("M", "L")
        for distance in ("Downhill", "Super G")
    }:
        if len(labels) < 7 or labels[6] != "time":
            raise BackfillError("Alpine speed final requires a Time column")
        time_columns = (6,)
    else:
        raise BackfillError("unverified Alpine discipline final schema")
    return container, time_columns


def parse_classified_results(html: bytes) -> list[dict[str, object]]:
    soup = BeautifulSoup(html, "html.parser")
    container, time_columns = _classified_container(soup)
    rows = container.select("a.table-row")
    results: list[dict[str, object]] = []
    seen_ids: set[str] = set()
    for row in rows:
        cell_row = row.select_one(".g-row.justify-sb")
        cells = cell_row.find_all("div", recursive=False) if cell_row else []
        if len(cells) < 6:
            continue
        rank_element = cells[0]
        # Current SL markup wraps athlete-name; the retained DH source uses
        # the schema's fourth cell directly. Neither falls back to Bib.
        name_element = row.select_one(".athlete-name") or cells[3]
        href = row.get("href", "")
        id_match = re.search(r"competitorid=(\d+)", href)
        rank_text = rank_element.get_text(strip=True) if rank_element else ""
        if not rank_text.isdigit() or not name_element or not id_match:
            continue
        if any(
            column >= len(cells)
            or not re.fullmatch(
                r"\d+(?::\d{2})*\.\d+", cells[column].get_text(strip=True)
            )
            for column in time_columns
        ):
            raise BackfillError("ranked Alpine athlete lacks completed final times")
        competitor_id = id_match.group(1)
        if int(rank_text) < 1:
            raise BackfillError("classified Alpine place must be positive")
        if competitor_id in seen_ids:
            raise BackfillError(f"duplicate FIS competitor ID: {competitor_id}")
        seen_ids.add(competitor_id)
        fis_code_element = row.select_one(".justify-right.gray.pr-1")
        nation_element = row.select_one(".country__name-short")
        results.append(
            {
                "place": int(rank_text),
                "fis_competitor_id": competitor_id,
                "fis_code": (
                    fis_code_element.get_text(strip=True) if fis_code_element else ""
                ),
                "name": name_element.get_text(" ", strip=True),
                "nation": nation_element.get_text(strip=True) if nation_element else "",
            }
        )
    if len(results) < 3:
        raise BackfillError(f"FIS page yielded only {len(results)} classified results")
    return results


def validate_output_dir(output_dir: Path, source_paths: Iterable[Path]) -> Path:
    resolved = output_dir.expanduser().resolve()
    for source in source_paths:
        source_parent = source.expanduser().resolve().parent
        if resolved == source_parent or source_parent in resolved.parents:
            raise BackfillError(
                f"candidate output {resolved} cannot be inside accepted source directory "
                f"{source_parent}"
            )
    return resolved


def _atomic_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=path.parent, delete=False
    ) as handle:
        handle.write(text)
        temporary = Path(handle.name)
    temporary.replace(path)


def _csv_text(rows: list[dict[str, object]]) -> str:
    import io

    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=RESULT_FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


def acquire_backfill(
    *,
    schedule: Path,
    men_chrono: Path,
    ladies_chrono: Path,
    as_of: date,
    output_dir: Path,
    fetcher: Callable[[str], bytes] = fetch_html,
    missing_override: list[MissingRace] | None = None,
    normalize_source_observations: bool = False,
) -> dict[str, object]:
    output_dir = validate_output_dir(output_dir, (schedule, men_chrono, ladies_chrono))
    missing, completed_count = find_missing_races(
        schedule, men_chrono, ladies_chrono, as_of
    )
    if missing_override is not None:
        if (len(set(missing_override)) != len(missing_override)
                or not set(missing_override) <= set(missing)):
            raise BackfillError('invalid checkpoint-qualified acquisition membership')
        missing = list(missing_override)
    if not missing:
        raise BackfillError("no completed results gaps were found")

    # A missing local race may reuse a final already accepted under another
    # local number. Check its source against the whole completed schedule,
    # while leaving unrelated historical aliases outside this acquisition.
    pending_competitions = {
        (gap.sex, validate_results_url(gap.results_url)) for gap in missing
    }
    seen_competitions: set[tuple[str, str]] = set()
    for _, scheduled in load_schedule(schedule, as_of):
        competition = (scheduled.sex, validate_results_url(scheduled.results_url))
        if competition not in pending_competitions:
            continue
        if competition in seen_competitions:
            raise BackfillError(f"duplicate scheduled FIS competition: {competition}")
        seen_competitions.add(competition)

    all_rows: list[dict[str, object]] = []
    evidence: list[RaceEvidence] = []
    two_run_views = []
    normalization_reports = []
    for gap in missing:
        html = fetcher(gap.results_url)
        validate_page_identity(html, gap)
        digest = hashlib.sha256(html).hexdigest()
        source_file = f"raw/{validate_results_url(gap.results_url)}-final.html"
        capture = output_dir / source_file
        capture.parent.mkdir(parents=True, exist_ok=True)
        if capture.exists() and capture.read_bytes() != html:
            raise BackfillError("capture path already contains different source bytes")
        if not capture.exists():
            capture.write_bytes(html)
        views = None
        parser_html = html
        normalization = None
        if normalize_source_observations:
            from alpine_result_observations import normalize_final_source
            parser_html, normalization = normalize_final_source(html, gap)
            normalization_reports.append({k: normalization[k] for k in
                                          ('event', 'status', 'reason_codes', 'source_sha256', 'no_numeric_projection')})
            _atomic_text(output_dir / f"normalization/{validate_results_url(gap.results_url)}.json",
                         json.dumps(normalization, indent=2, sort_keys=True) + "\n")
        try:
            if parser_html is None:
                parsed = []  # Typed whole-event hold, never a reduced rating cohort.
            elif gap.distance in {"Slalom", "Giant Slalom"}:
                from alpine_two_run_results import parse_two_run_results

                # Validate every scoped athlete identity before projection.
                views = parse_two_run_results(parser_html, gap)
                parsed = views["classified_performance"]
            else:
                parsed = parse_classified_results(parser_html)
        except BackfillError as error:
            _atomic_text(
                output_dir / "report.json",
                json.dumps(
                    {
                        "schema_version": "nordicnumbers.alpine-results-backfill/v1",
                        "status": "blocked_source_observation",
                        "event": asdict(gap),
                        "source_url": gap.results_url,
                        "source_sha256": digest,
                        "source_file": source_file,
                        "error": str(error),
                        "rating_publication_ready": False,
                        "identity_status": "not_started",
                    },
                    indent=2,
                    sort_keys=True,
                )
                + "\n",
            )
            raise
        if views is not None:
            # Performance/point inputs stay the exact classified-only projection.
            if views["classified_performance"] != parse_classified_results(parser_html):
                raise BackfillError("two-run classified performance projection changed")
            view_file = f"two-run/{gap.sex}-{gap.season}-{gap.race:03d}.json"
            _atomic_text(
                output_dir / view_file,
                json.dumps(
                    {
                        **views,
                        "event": asdict(gap),
                        "source_sha256": digest,
                        "source_url": gap.results_url,
                    },
                    indent=2,
                    sort_keys=True,
                )
                + "\n",
            )
            two_run_views.append(
                {
                    "event": asdict(gap),
                    "file": view_file,
                    "status_counts": views["status_counts"],
                    "classified_performance_rows": len(parsed),
                    "participation_rows": len(views["observations"]),
                    "elo_eligible_rows": len(views["rating_inputs"]),
                }
            )
        rows = [
            {
                "date": gap.date,
                "sex": gap.sex,
                "season": gap.season,
                "race": gap.race,
                "city": gap.city,
                "country": gap.country,
                "distance": gap.distance,
                **result,
                "source_url": gap.results_url,
                "source_sha256": digest,
            }
            for result in parsed
        ]
        relative_file = f"races/{gap.sex}-{gap.season}-{gap.race:03d}.csv"
        _atomic_text(output_dir / relative_file, _csv_text(rows))
        all_rows.extend(rows)
        evidence.append(
            RaceEvidence(
                date=gap.date,
                sex=gap.sex,
                season=gap.season,
                race=gap.race,
                source_url=gap.results_url,
                source_sha256=digest,
                result_rows=len(rows),
                output_file=relative_file,
                source_file=source_file,
            )
        )

    _atomic_text(output_dir / "results.csv", _csv_text(all_rows))
    report: dict[str, object] = {
        "schema_version": "nordicnumbers.alpine-results-backfill/v1",
        "as_of": as_of.isoformat(),
        "completed_schedule_races": completed_count,
        "acquired_race_count": len(evidence),
        "acquired_result_rows": len(all_rows),
        "identity_status": "unmapped",
        "two_run_observation_views": two_run_views,
        "rating_publication_ready": not any(n["status"] == "held" for n in normalization_reports) and not any(
            v["elo_eligible_rows"] > v["classified_performance_rows"]
            for v in two_run_views
        ),
        "requires_rating_performance_view_migration": any(
            v["elo_eligible_rows"] > v["classified_performance_rows"]
            for v in two_run_views
        ),
        "races": [asdict(item) for item in evidence],
        **({"normalization_reports": normalization_reports} if normalize_source_observations else {}),
    }
    _atomic_text(
        output_dir / "report.json",
        json.dumps(report, indent=2, sort_keys=True) + "\n",
    )
    return report


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schedule", required=True, type=Path)
    parser.add_argument("--men-chrono", required=True, type=Path)
    parser.add_argument("--ladies-chrono", required=True, type=Path)
    parser.add_argument("--as-of", required=True, type=date.fromisoformat)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument(
        "--allow-network",
        action="store_true",
        help="Required acknowledgement before contacting FIS",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.allow_network:
        raise BackfillError("network acquisition requires --allow-network")
    report = acquire_backfill(
        schedule=args.schedule,
        men_chrono=args.men_chrono,
        ladies_chrono=args.ladies_chrono,
        as_of=args.as_of,
        output_dir=args.output_dir,
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
