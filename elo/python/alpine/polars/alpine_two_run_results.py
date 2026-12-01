"""Official two-run observations and user-approved Elo order, never point targets.

The classified performance projection stays separate from the participation and
rating-input views. These helpers do not publish, rebuild histories or fit models.
"""

from __future__ import annotations
from collections import Counter
from decimal import Decimal
import hashlib
import io
import re
from urllib.parse import parse_qs, urlparse
from bs4 import BeautifulSoup
from alpine_results_backfill import (
    BackfillError,
    _classified_container,
    parse_classified_results,
    validate_page_identity,
)

SCHEMA = "nordicnumbers.alpine-two-run-observations/v1"
STATUS_LABELS = {
    "Did not finish 2nd run": "DNF2",
    "Did not start 2nd run": "DNS2",
    "Disqualified 2nd run": "DSQ2",
    "Did not qualify": "DNQ",
    "Did not qualify for 2nd run": "DNQ",
    "Did not finish 1st run": "DNF1",
    "Did not start 1st run": "DNS1",
    "Disqualified 1st run": "DSQ1",
}
GROUPS = {
    "FINISHED": 1,
    "DNF2": 2,
    "DNS2": 2,
    "DSQ2": 2,
    "DNQ": 3,
    "DNF1": 4,
    "DSQ1": 4,
}


class MissingRun1Time(BackfillError):
    """An explicitly linked official run1 document is required, never bib order."""


def is_sanction_record(row) -> bool:
    """Recognize the separate five-column sanctions table, never a result row."""
    table = row.find_parent(class_="table")
    header = table.find(class_="table__head", recursive=False) if table else None
    title = header.select_one(".thead_striped") if header else None
    if title is None or title.get_text(" ", strip=True) != "Sanctions":
        return False
    columns = header.select_one(".thead_slave .container")
    labels = (
        [c.get_text(" ", strip=True) for c in columns.find_all("div", recursive=False)]
        if columns
        else []
    )
    grid = row.select_one(".g-row.justify-sb")
    cells = grid.find_all("div", recursive=False) if grid else []
    if (
        row.name != "div"
        or row.has_attr("href")
        or labels != ["FIS code", "Athlete", "Nation", "Violation", "Sanction"]
        or len(cells) != 5
    ):
        raise BackfillError("malformed separate sanctions record")
    return True


def scoped_athlete_id(row) -> str:
    """Every scoped table row must have one complete official athlete identity."""
    href = row.get("href", "")
    try:
        parsed = urlparse(href)
        query = parse_qs(parsed.query, keep_blank_values=True)
    except (ValueError, TypeError, AttributeError) as error:
        raise BackfillError(
            "scoped result athlete has malformed official identity link"
        ) from error
    ids = query.get("competitorid", [])
    if (
        row.name != "a"
        or parsed.scheme != "https"
        or parsed.netloc != "www.fis-ski.com"
        or parsed.path != "/DB/general/athlete-biography.html"
        or parsed.fragment
        or set(query) != {"sectorcode", "competitorid"}
        or [v.upper() for v in query.get("sectorcode", [])] != ["AL"]
        or len(ids) != 1
        or not re.fullmatch(r"[1-9][0-9]*", ids[0])
    ):
        raise BackfillError(
            "scoped result athlete has missing/malformed official identity link"
        )
    return ids[0]


def seconds(text: str) -> Decimal:
    if not re.fullmatch(r"\d+(?::[0-5]\d)?\.\d{2}", text):
        raise BackfillError(f"invalid Alpine completed time: {text!r}")
    parts = text.split(":")
    value = Decimal(parts[-1]) + (Decimal(parts[0]) * 60 if len(parts) == 2 else 0)
    if value <= 0:
        raise BackfillError("completed Alpine time must be positive")
    return value


def run1_document_link(html: bytes, gap) -> dict:
    validate_page_identity(html, gap)
    soup = BeautifulSoup(html, "html.parser")
    links = soup.find_all(attrs={"data-ga-download": "Results 1st run"})
    if len(links) != 1:
        raise BackfillError("exactly one authoritative Results 1st run link required")
    link = links[0]
    url = link.get("data-link", "")
    parsed = urlparse(url)
    if (
        parsed.scheme != "https"
        or parsed.hostname != "www.fis-ski.com"
        or parsed.query
        or parsed.fragment
        or not re.fullmatch(
            r"/DB/v2/download/competition-attachment/[0-9a-f-]+\.pdf", parsed.path
        )
        or not str(link.get("data-ga-codex", "")).isdigit()
        or link.get("data-ga-gender") != ("M" if gap.sex == "M" else "W")
    ):
        raise BackfillError("unverified official run1 document link/codex/sex")
    return {"url": url, "codex": str(link["data-ga-codex"])}


def parse_run1_pdf(pdf: bytes, html: bytes, gap, source_url: str) -> dict:
    """Read only bound official RUN1 results; return times keyed by FIS code."""
    from datetime import date

    link = run1_document_link(html, gap)
    if source_url != link["url"]:
        raise BackfillError("run1 source is not the final event linked document")
    try:
        from pypdf import PdfReader
    except ImportError as error:
        raise BackfillError(
            "pypdf is required to validate the linked run1 document"
        ) from error
    try:
        pages = PdfReader(io.BytesIO(pdf)).pages
        texts = [p.extract_text(extraction_mode="layout") for p in pages]
    except Exception as error:
        raise BackfillError("cannot read official run1 PDF") from error
    day = date.fromisoformat(gap.date).strftime("%d %b %Y").upper()
    kind = ("Men's " if gap.sex == "M" else "Women's ") + gap.distance
    times = {}
    for text in texts:
        if (
            "RESULTS RUN 1" not in text
            or day not in text
            or kind not in text
            or not re.search(r"/\s*" + re.escape(link["codex"]) + r"\b", text)
        ):
            raise BackfillError("run1 PDF date/sex/discipline/codex/stage mismatch")
        # Rank and bib identify table columns only. Ordering uses parsed Time.
        for line in text.splitlines():
            match = re.fullmatch(
                r"\s*(\d+)\s+(\d+)\s+(\d{4,8})\s+.+?\s+(\d{4})\s+([A-Z]{3})\s+(\d+(?::\d{2})?\.\d{2})(?:\s+.*)?",
                line,
            )
            if not match:
                continue
            code = match[3]
            time = match[6]
            seconds(time)
            if code in times:
                raise BackfillError(f"duplicate FIS code in run1 PDF: {code}")
            times[code] = time
    if not times:
        raise BackfillError("run1 PDF yielded no completed ranked times")
    return {
        "source_url": source_url,
        "source_sha256": hashlib.sha256(pdf).hexdigest(),
        "codex": link["codex"],
        "times": times,
    }


def parse_two_run_results(
    html: bytes,
    gap,
    *,
    run1_pdf: bytes | None = None,
    run1_source_url: str | None = None,
) -> dict:
    """Keep official places/statuses intact and derive ONLY the separate EloOrder."""
    if gap.distance not in ("Slalom", "Giant Slalom"):
        raise BackfillError("two-run contract requires SL or GS")
    validate_page_identity(html, gap)
    soup = BeautifulSoup(html, "html.parser")
    container, columns = _classified_container(soup)
    if columns != (6, 7, 8):
        raise BackfillError("two-run final schema required")
    run1_evidence = (
        parse_run1_pdf(run1_pdf, html, gap, run1_source_url)
        if run1_pdf is not None
        else None
    )
    section = container.find_parent("section")
    # Preflight all scoped rows before the legacy classified projection can
    # filter any of them. A changed tag/link must not silently shrink the field.
    athlete_rows = [
        (row, scoped_athlete_id(row))
        for row in section.select(".table-row")
        if not is_sanction_record(row)
    ]
    classified = parse_classified_results(html)
    by_id = {r["fis_competitor_id"]: r for r in classified}
    observations = []
    seen = set()
    seen_codes = set()
    if run1_evidence is not None:
        link = run1_document_link(html, gap)
        if (
            run1_evidence.get("source_url") != link["url"]
            or run1_evidence.get("codex") != link["codex"]
            or not re.fullmatch(r"[0-9a-f]{64}", run1_evidence.get("source_sha256", ""))
        ):
            raise BackfillError("run1 evidence has no bound official source receipt")
    for row, aid in athlete_rows:
        grid = row.select_one(".g-row.justify-sb")
        cells = grid.find_all("div", recursive=False) if grid else []
        if len(cells) < 9:
            raise BackfillError("incomplete two-run observation cells")
        values = [c.get_text(" ", strip=True) for c in cells]
        code = values[2]
        if aid in seen or code in seen_codes:
            raise BackfillError("duplicate final event athlete/FIS-code observation")
        seen.add(aid)
        seen_codes.add(code)
        if not code.isdigit():
            raise BackfillError("two-run athlete lacks stable FIS code")
        name = row.select_one(".athlete-name") or cells[3]
        nation = row.select_one(".country__name-short")
        if not name or not nation:
            raise BackfillError("two-run athlete lacks name/nation")
        inside = container in row.parents
        if inside:
            if aid not in by_id:
                raise BackfillError(
                    "nonclassified row inside classified final container"
                )
            status = "FINISHED"
            official = by_id[aid]["place"]
        else:
            header = row.find_previous(class_="table__head")
            label = header.get_text(" ", strip=True) if header else ""
            if (
                header is None
                or header.find_parent("section") is not section
                or label not in STATUS_LABELS
            ):
                raise BackfillError(
                    f"unknown or unscoped Alpine stage status: {label!r}"
                )
            status = STATUS_LABELS[label]
            official = ""
            if values[0]:
                raise BackfillError(
                    "terminal/nonqualified row must not invent official rank"
                )
        r1, r2, total = values[6:9]
        if status in ("FINISHED", "DNF2", "DNS2", "DSQ2", "DNQ"):
            external = (run1_evidence or {}).get("times", {}).get(code)
            if not r1:
                if not external:
                    raise MissingRun1Time(
                        f"{status}/{code}: authoritative run1 time missing; linked official RUN1 evidence required"
                    )
                r1 = external
            seconds(r1)
            if external and seconds(external) != seconds(r1):
                raise BackfillError(f"conflicting final/run1 time for {code}")
        elif r1 or (run1_evidence or {}).get("times", {}).get(code):
            raise BackfillError(
                "run1 terminal/DNS status conflicts with completed run1 time"
            )
        if status == "FINISHED":
            if seconds(r1) + seconds(r2) != seconds(total):
                raise BackfillError("final total conflicts with run times")
        elif r2 or total:
            raise BackfillError(
                "terminal/nonqualified status conflicts with run2/total time"
            )
        observations.append(
            {
                "official_place": official,
                "result_status": status,
                "run1_status": "COMPLETE"
                if status in ("FINISHED", "DNF2", "DNS2", "DSQ2", "DNQ")
                else status[:-1],
                "run2_status": {
                    "FINISHED": "COMPLETE",
                    "DNQ": "NOT_QUALIFIED",
                    "DNF2": "DNF",
                    "DNS2": "DNS",
                    "DSQ2": "DSQ",
                }.get(status, "NOT_REACHED"),
                "run1_time": r1,
                "run2_time": r2,
                "total_time": total,
                "run1_time_source": "official_final"
                if values[6]
                else ("linked_official_run1" if r1 else ""),
                "fis_competitor_id": aid,
                "fis_code": code,
                "name": name.get_text(" ", strip=True),
                "nation": nation.get_text(strip=True),
                "elo_eligible": status != "DNS1",
                "placing_points_eligible": status == "FINISHED",
            }
        )
    if run1_evidence is not None and set(run1_evidence["times"]) != {
        r["fis_code"] for r in observations if r["run1_status"] == "COMPLETE"
    }:
        raise BackfillError(
            "run1 document coverage conflicts with final stage observations"
        )
    if len([r for r in observations if r["result_status"] == "FINISHED"]) != len(
        classified
    ):
        raise BackfillError("classified performance projection lost final athletes")

    def order_key(r):
        group = GROUPS[r["result_status"]]
        value = (
            r["official_place"]
            if group == 1
            else (seconds(r["run1_time"]) if group in (2, 3) else Decimal(0))
        )
        return group, value

    rated = sorted([r for r in observations if r["elo_eligible"]], key=order_key)
    previous = None
    rank = 0
    for index, r in enumerate(rated, 1):
        key = order_key(r)
        if key != previous:
            rank = index
        r["elo_order"] = rank
        r["elo_group"] = key[0]
        previous = key
    for r in observations:
        if not r["elo_eligible"]:
            r.update(elo_order="", elo_group="")
    # Legacy performance rows retain official place and exact old identity cells.
    return {
        "schema_version": SCHEMA,
        "observations": observations,
        "rating_inputs": rated,
        "classified_performance": classified,
        "status_counts": dict(Counter(r["result_status"] for r in observations)),
        "publication_ready": len(rated) == len(classified),
        "rating_generation_performed": False,
        "requires_rating_performance_view_migration": len(rated) != len(classified),
    }


def update_ordered_ratings(
    ratings_by_id: dict[str, float], observations: list[dict], k: float
) -> dict[str, float]:
    """Explicit rating-only consumer: never use official place as fallback.

    Intended for scoped tests/future persisted rating-state adapter. This helper
    does not invoke a history replay or write rating streams.
    """
    from alpine_results_elo_replay import update_ratings

    if any(
        type(r.get("elo_eligible")) is not bool
        or r.get("result_status") not in {*GROUPS, "DNS1"}
        or r["elo_eligible"] != (r["result_status"] != "DNS1")
        for r in observations
    ):
        raise BackfillError("unknown/inconsistent rating eligibility or status")
    rows = [r for r in observations if r["elo_eligible"]]
    if any(not r.get("canonical_athlete_id") for r in rows):
        raise BackfillError("rating consumer requires resolved canonical athlete IDs")
    ids = [r["canonical_athlete_id"] for r in rows]
    if len(ids) != len(set(ids)) or any(
        type(r["elo_order"]) is not int or r["elo_order"] < 1 for r in rows
    ):
        raise BackfillError("invalid/duplicate rating-order inputs")
    updated = update_ratings(
        [ratings_by_id[i] for i in ids], [r["elo_order"] for r in rows], k
    )
    return dict(zip(ids, updated))
