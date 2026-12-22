#!/usr/bin/env python3
"""Acquire ski-jumping result gaps into an isolated evidence bundle.

The command is intentionally unable to mutate accepted histories. It writes
raw source HTML, normalized result rows, and a checksummed report beneath an
operator-provided output directory for later identity mapping and Elo replay.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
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
from skijump_results_gap import (
    DEFAULT_POLICY_EXCLUSIONS,
    MissingRace,
    audit_races,
    validate_results_url,
)

RESULT_FIELDS = (
    "date",
    "sex",
    "season",
    "race",
    "event_kind",
    "city",
    "country",
    "hill_size",
    "race_type",
    "championship",
    "place",
    "team_name",
    "team_nation",
    "member_order",
    "fis_competitor_id",
    "fis_code",
    "name",
    "birth_year",
    "nation",
    "source_url",
    "source_sha256",
)


class AcquisitionError(RuntimeError):
    """Raised when acquisition cannot create trustworthy evidence."""


@dataclass(frozen=True)
class RaceEvidence:
    date: str
    sex: str
    season: int
    race: int
    event_kind: str
    fis_race_id: str
    status: str
    source_url: str
    source_sha256: str
    source_file: str
    result_rows: int
    output_file: str | None


def fetch_html(url: str, attempts: int = 3) -> bytes:
    validate_results_url(url)
    request = Request(url, headers={"User-Agent": "NordicNumbers-Backfill/1.0"})
    for attempt in range(1, attempts + 1):
        try:
            with urlopen(request, timeout=30) as response:
                if response.status != 200:
                    raise AcquisitionError(
                        f"FIS returned HTTP {response.status} for {url}"
                    )
                return response.read()
        except HTTPError as exc:
            if exc.code < 500 or attempt == attempts:
                raise AcquisitionError(f"FIS request failed for {url}: {exc}") from exc
        except (TimeoutError, URLError) as exc:
            if attempt == attempts:
                raise AcquisitionError(f"FIS request failed for {url}: {exc}") from exc
        time.sleep(2 ** (attempt - 1))
    raise AssertionError("retry loop exited unexpectedly")


def _normalized(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value)
    return "".join(character for character in decomposed if character.isalnum()).lower()


def validate_page_identity(html: bytes, gap: MissingRace) -> None:
    soup = BeautifulSoup(html, "html.parser")
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    season_label = f"{gap.season - 1}/{gap.season}"
    if _normalized(gap.city) not in _normalized(title) or season_label not in title:
        raise AcquisitionError(
            f"FIS page identity mismatch for {gap.sex} race {gap.race}: {title!r}"
        )


def resolve_final_url(html: bytes, gap: MissingRace) -> str:
    """Select the dated competition, never its qualification/start-list page."""
    soup = BeautifulSoup(html, "html.parser")
    options = soup.select("select#raceid option")
    candidates = []
    for option in options:
        label = option.get_text(" ", strip=True)
        match = re.match(r"(\d{2}\.\d{2}\.\d{4}) - (.+?) \| ([A-Z]+)$", label)
        if not match:
            continue
        day, description, category = match.groups()
        if datetime.strptime(day, "%d.%m.%Y").date().isoformat() != gap.date:
            continue
        if category not in {"WC", "WSC", "OWG", "WJC", "GP", "COC"}:
            continue
        text = description.casefold()
        if any(word in text for word in ("qualification", "training", "trial")):
            continue
        expected_sex = {"M": "men's", "L": "women's", "Mixed": "mixed"}[gap.sex]
        if not text.startswith(expected_sex):
            continue
        is_team = "team" in text
        if is_team != (gap.event_kind == "team"):
            continue
        hill = gap.race_type.removeprefix("Team ").casefold()
        if hill not in text:
            continue
        race_id = option.get("value", "")
        if race_id.isdigit():
            candidates.append(race_id)
    if len(candidates) != 1:
        raise AcquisitionError(
            f"expected one dated final competition for {gap.sex}/{gap.date}, found {candidates}"
        )
    return f"https://www.fis-ski.com/DB/general/results.html?sectorcode=JP&raceid={candidates[0]}"


def _classified_container(soup: BeautifulSoup):
    container = soup.select_one("#events-info-results")
    if container is None:
        return None
    kind = soup.select_one(".event-header__kind")
    if kind and any(
        word in kind.get_text(" ", strip=True).casefold()
        for word in ("qualification", "training", "trial")
    ):
        raise AcquisitionError("non-final competition cannot supply race results")
    header = container.find_previous(class_="table__head")
    labels = header.get_text(" ", strip=True).casefold() if header else ""
    official = any(
        heading.get_text(" ", strip=True).casefold() == "official results"
        for heading in soup.select("h3")
    )
    if not official or "rank" not in labels or "points" not in labels:
        return None
    return container


def _row_cells(row: object) -> list[object]:
    container = row.select_one(".g-row.justify-sb")
    return container.find_all("div", recursive=False) if container else []


def _competitor_id(row: object, *, allow_opaque: bool = False) -> str:
    values = parse_qs(urlparse(row.get("href", "")).query).get("competitorid", [])
    if len(values) != 1:
        return ""
    native = values[0]
    if not allow_opaque:
        return native if native.isdigit() else ""
    return native if (native.strip() and len(native) <= 256
        and not any(unicodedata.category(c) in {"Cc", "Cf", "Cs"} for c in native)) else ""


def parse_individual_results(html: bytes, *, allow_identity_conflicts: bool = False) -> list[dict[str, object]]:
    soup = BeautifulSoup(html, "html.parser")
    container = _classified_container(soup)
    rows = container.select("a.table-row") if container else []
    results: list[dict[str, object]] = []
    seen: set[str] = set()
    for row in rows:
        if "table-row_theme_additional" in (row.get("class") or []):
            continue
        cells = _row_cells(row)
        if len(cells) < 6:
            continue
        rank = cells[0].get_text(" ", strip=True)
        competitor_id = _competitor_id(row, allow_opaque=allow_identity_conflicts)
        if not rank.isdigit() or (not competitor_id and not allow_identity_conflicts):
            continue
        if competitor_id and competitor_id in seen and not allow_identity_conflicts:
            raise AcquisitionError(f"duplicate FIS competitor ID: {competitor_id}")
        if competitor_id:
            seen.add(competitor_id)
        results.append(
            {
                "place": int(rank),
                "team_name": "",
                "team_nation": "",
                "member_order": "",
                "fis_competitor_id": competitor_id,
                "fis_code": cells[2].get_text(" ", strip=True),
                "name": cells[3].get_text(" ", strip=True),
                "birth_year": cells[4].get_text(" ", strip=True),
                "nation": cells[5].get_text(" ", strip=True),
            }
        )
    if results and len(results) < 3:
        raise AcquisitionError(
            f"FIS individual page yielded only {len(results)} classified results"
        )
    return results


def parse_team_results(html: bytes, *, allow_identity_conflicts: bool = False) -> list[dict[str, object]]:
    soup = BeautifulSoup(html, "html.parser")
    container = _classified_container(soup)
    rows = container.select("a.table-row") if container else []
    results: list[dict[str, object]] = []
    seen: set[str] = set()
    current_team: dict[str, object] | None = None
    team_member_counts: dict[tuple[int, str], int] = {}
    for row in rows:
        classes = row.get("class") or []
        cells = _row_cells(row)
        if len(cells) < 6:
            continue
        if "table-row_theme_main" in classes:
            rank = cells[0].get_text(" ", strip=True)
            if not rank.isdigit():
                current_team = None
                continue
            current_team = {
                "place": int(rank),
                "team_name": cells[3].get_text(" ", strip=True),
                "team_nation": cells[5].get_text(" ", strip=True),
            }
            team_member_counts[(int(rank), str(current_team["team_nation"]))] = 0
            continue
        if "table-row_theme_additional" not in classes or current_team is None:
            continue
        competitor_id = _competitor_id(row, allow_opaque=allow_identity_conflicts)
        if not competitor_id and not allow_identity_conflicts:
            continue
        if competitor_id and competitor_id in seen and not allow_identity_conflicts:
            raise AcquisitionError(f"duplicate FIS competitor ID: {competitor_id}")
        if competitor_id:
            seen.add(competitor_id)
        bib_order = cells[1].get_text(" ", strip=True)
        order_match = re.search(r"-(\d+)$", bib_order)
        if not order_match:
            raise AcquisitionError(f"invalid FIS team-member order: {bib_order!r}")
        key = (int(current_team["place"]), str(current_team["team_nation"]))
        team_member_counts[key] += 1
        results.append(
            {
                **current_team,
                "member_order": int(order_match.group(1)),
                "fis_competitor_id": competitor_id,
                "fis_code": cells[2].get_text(" ", strip=True),
                "name": cells[3].get_text(" ", strip=True),
                "birth_year": cells[4].get_text(" ", strip=True),
                "nation": str(current_team["team_nation"]),
            }
        )
    if results:
        if len(team_member_counts) < 2:
            raise AcquisitionError("FIS team page yielded fewer than two teams")
        incomplete = [key for key, count in team_member_counts.items() if count < 2]
        if incomplete:
            raise AcquisitionError(f"FIS team page has incomplete teams: {incomplete}")
    return results


def page_status(html: bytes, event_kind: str, *, allow_identity_conflicts: bool = False) -> tuple[str, list[dict[str, object]]]:
    results = (
        parse_team_results(html, allow_identity_conflicts=allow_identity_conflicts)
        if event_kind == "team"
        else parse_individual_results(html, allow_identity_conflicts=allow_identity_conflicts)
    )
    if results:
        return "classified", results
    text = BeautifulSoup(html, "html.parser").get_text(" ", strip=True).casefold()
    if "cancelled" in text or "canceled" in text:
        return "cancelled", []
    return "no_results", []


def validate_output_dir(output_dir: Path, source_paths: Iterable[Path]) -> Path:
    resolved = output_dir.expanduser().resolve()
    for source in source_paths:
        source_parent = source.expanduser().resolve().parent
        if resolved == source_parent or source_parent in resolved.parents:
            raise AcquisitionError(
                f"evidence output {resolved} cannot be inside accepted source directory "
                f"{source_parent}"
            )
    return resolved


def _atomic_bytes(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(content)
        temporary = Path(handle.name)
    temporary.replace(path)


def _atomic_text(path: Path, content: str) -> None:
    _atomic_bytes(path, content.encode("utf-8"))


def _csv_text(rows: list[dict[str, object]]) -> str:
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=RESULT_FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


def acquire_results(
    *,
    schedule: Path,
    men_chrono: Path,
    ladies_chrono: Path,
    men_team_chrono: Path,
    ladies_team_chrono: Path,
    mixed_team_chrono: Path,
    as_of: date,
    output_dir: Path,
    policy_exclusions: Path | None = None,
    fetcher: Callable[[str], bytes] = fetch_html,
    queue_identity_conflicts: bool = False,
) -> dict[str, object]:
    sources = (
        schedule,
        men_chrono,
        ladies_chrono,
        men_team_chrono,
        ladies_team_chrono,
        mixed_team_chrono,
        *(path for path in [policy_exclusions] if path is not None),
    )
    output_dir = validate_output_dir(output_dir, sources)
    missing, policy_excluded, completed_count = audit_races(
        schedule=schedule,
        men_chrono=men_chrono,
        ladies_chrono=ladies_chrono,
        men_team_chrono=men_team_chrono,
        ladies_team_chrono=ladies_team_chrono,
        mixed_team_chrono=mixed_team_chrono,
        as_of=as_of,
        policy_exclusions=policy_exclusions,
    )
    evidence: list[RaceEvidence] = []
    all_rows: list[dict[str, object]] = []
    for gap in missing:
        fis_race_id = validate_results_url(gap.results_url)
        html = fetcher(gap.results_url)
        validate_page_identity(html, gap)
        final_url = resolve_final_url(html, gap)
        if final_url != gap.results_url:
            html = fetcher(final_url)
            validate_page_identity(html, gap)
        # Re-check the selected final page rather than trusting an initial link.
        if resolve_final_url(html, gap) != final_url:
            raise AcquisitionError("resolved final page changed competition identity")
        fis_race_id = validate_results_url(final_url)
        final_soup = BeautifulSoup(html, "html.parser")
        selected = final_soup.select_one("select#raceid option[selected]")
        if selected is None or selected.get("value") != fis_race_id:
            raise AcquisitionError(
                "source did not select the resolved final competition"
            )
        digest = hashlib.sha256(html).hexdigest()
        basename = f"{gap.sex}-{gap.season}-{gap.race:03d}-{fis_race_id}"
        source_file = f"sources/{basename}.html"
        _atomic_bytes(output_dir / source_file, html)
        status, parsed = page_status(html, gap.event_kind, allow_identity_conflicts=queue_identity_conflicts)
        rows = [
            {
                "date": gap.date,
                "sex": gap.sex,
                "season": gap.season,
                "race": gap.race,
                "event_kind": gap.event_kind,
                "city": gap.city,
                "country": gap.country,
                "hill_size": gap.hill_size,
                "race_type": gap.race_type,
                "championship": int(gap.championship),
                **result,
                "source_url": final_url,
                "source_sha256": digest,
            }
            for result in parsed
        ]
        output_file = f"races/{basename}.csv" if rows else None
        if output_file:
            _atomic_text(output_dir / output_file, _csv_text(rows))
        all_rows.extend(rows)
        evidence.append(
            RaceEvidence(
                date=gap.date,
                sex=gap.sex,
                season=gap.season,
                race=gap.race,
                event_kind=gap.event_kind,
                fis_race_id=fis_race_id,
                status=status,
                source_url=final_url,
                source_sha256=digest,
                source_file=source_file,
                result_rows=len(rows),
                output_file=output_file,
            )
        )

    _atomic_text(output_dir / "results.csv", _csv_text(all_rows))
    unresolved = sum(item.status == "no_results" for item in evidence)
    report: dict[str, object] = {
        "schema_version": "nordicnumbers.skijump-results-acquisition/v1",
        "as_of": as_of.isoformat(),
        "completed_schedule_races": completed_count,
        "gap_count": len(missing),
        "policy_excluded_race_count": len(policy_excluded),
        "policy_excluded_races": [
            {**asdict(item.race), "reason": item.reason} for item in policy_excluded
        ],
        "classified_race_count": sum(item.status == "classified" for item in evidence),
        "cancelled_race_count": sum(item.status == "cancelled" for item in evidence),
        "unresolved_race_count": unresolved,
        "acquired_result_rows": len(all_rows),
        "identity_status": "unmapped",
        "identity_conflict_policy": "preserve_for_queue" if queue_identity_conflicts else "legacy_strict",
        "accepted_histories_modified": False,
        "replay_eligible": bool(evidence) and unresolved == 0,
        "races": [asdict(item) for item in evidence],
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
    parser.add_argument("--men-team-chrono", required=True, type=Path)
    parser.add_argument("--ladies-team-chrono", required=True, type=Path)
    parser.add_argument("--mixed-team-chrono", required=True, type=Path)
    parser.add_argument(
        "--policy-exclusions", type=Path, default=DEFAULT_POLICY_EXCLUSIONS
    )
    parser.add_argument("--as-of", required=True, type=date.fromisoformat)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--allow-network", action="store_true")
    parser.add_argument("--fail-on-unresolved", action="store_true")
    parser.add_argument("--queue-identity-conflicts", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.allow_network:
        raise AcquisitionError("network acquisition requires --allow-network")
    report = acquire_results(
        schedule=args.schedule,
        men_chrono=args.men_chrono,
        ladies_chrono=args.ladies_chrono,
        men_team_chrono=args.men_team_chrono,
        ladies_team_chrono=args.ladies_team_chrono,
        mixed_team_chrono=args.mixed_team_chrono,
        policy_exclusions=args.policy_exclusions,
        as_of=args.as_of,
        output_dir=args.output_dir,
        queue_identity_conflicts=args.queue_identity_conflicts,
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 2 if args.fail_on_unresolved and report["unresolved_race_count"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
