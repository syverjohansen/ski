"""Conservative identity evidence from an athlete's official FIS race history."""

from __future__ import annotations

import hashlib
import re
from datetime import datetime
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, urlopen


def fetch_biography(competitor_id: str) -> bytes:
    if not competitor_id.isdigit():
        raise ValueError("invalid FIS competitor ID")
    url = f"https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=JP&competitorid={competitor_id}"
    with urlopen(
        Request(url, headers={"User-Agent": "NordicNumbers-Identity/1.0"}), timeout=30
    ) as response:
        return response.read()


def historical_match(html, observed, histories, cutoff, normalize):
    """Require two distinct prior events and a unique individual-event anchor.

    Team placements alone cannot distinguish teammates. Names play no role in
    the race comparison. Conflicting overlaps block a candidate rather than
    being ignored in favor of its positive matches.
    """
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")

    def value(key):
        node = soup.find(id=key)
        field = node.select_one(".profile-info__value") if node else None
        return field.get_text(" ", strip=True) if field else ""

    picture = soup.select_one(
        ".athlete-profile__header [style*='load-competitor-picture/']"
    )
    if picture is None or f"/{observed['fis_competitor_id']}." not in picture.get(
        "style", ""
    ):
        return None, {"reason": "biography_competitor_mismatch"}
    profile_sex = {"Female": "L", "Male": "M"}.get(value("Gender"))
    birth = re.search(r"\b(?:19|20)\d{2}\b", value("Birthdate"))
    country = soup.select_one(".athlete-profile__country .country__name")
    nation_code = soup.select_one(".athlete-profile__country .country__name-short")
    if (
        value("FIS Code") != observed["fis_code"]
        or not birth
        or not country
        or not nation_code
        or nation_code.get_text(strip=True) != observed["nation"]
        or (observed["sex"] != "Mixed" and observed["sex"] != profile_sex)
        or observed.get("birth_year") != birth.group()
    ):
        return None, {"reason": "biography_identity_mismatch"}

    def shape(race_type):
        text = race_type.casefold()
        hill = (
            "Flying"
            if "flying" in text
            else "Large"
            if "large" in text
            else "Normal"
            if "normal" in text
            else ""
        )
        return hill, "team" in text

    events = {}
    for link in soup.select("a.table-row[href*='results.html']"):
        query = parse_qs(urlparse(link.get("href", "")).query)
        if query.get("competitorid") != [observed["fis_competitor_id"]] or query.get(
            "sectorcode"
        ) != ["JP"]:
            continue
        container = link.select_one(".container")
        cells = container.find_all("div", recursive=False) if container else []
        if len(cells) < 8:
            continue
        try:
            day = (
                datetime.strptime(cells[0].get_text(strip=True), "%d-%m-%Y")
                .date()
                .isoformat()
            )
            place = cells[-1].find("div", recursive=False).get_text(strip=True)
        except (ValueError, AttributeError):
            continue
        if day >= cutoff or not place.isdigit():
            continue
        hill, team = shape(cells[-2].get_text(" ", strip=True))
        if not hill:
            continue
        signature = (day, normalize(cells[1].get_text(strip=True)), hill, team)
        if signature in events and events[signature] != int(place):
            return None, {"reason": "conflicting_official_results"}
        events[signature] = int(place)

    overlaps = {}
    for sex, row in histories:
        if (
            sex != profile_sex
            or not row.get("Birthday", "").startswith(birth.group())
            or normalize(row.get("Nation", ""))
            != normalize(country.get_text(strip=True))
        ):
            continue
        hill, team = shape(row.get("RaceType", ""))
        signature = (row["Date"][:10], normalize(row["City"]), hill, team)
        if signature not in events:
            continue
        try:
            place = int(row["Place"])
        except ValueError:
            continue
        overlaps.setdefault((sex, row["ID"]), {}).setdefault(signature, set()).add(
            place
        )

    winners = []
    for key, races in overlaps.items():
        if any(places != {events[event]} for event, places in races.items()):
            continue
        individual = [event for event in races if not event[-1]]
        unique_anchor = any(
            sum(
                places_by_event.get(event) == {events[event]}
                for places_by_event in overlaps.values()
            )
            == 1
            for event in individual
        )
        if len(races) >= 2 and unique_anchor:
            winners.append((key, races))
    evidence = {
        "source_sha256": hashlib.sha256(html).hexdigest(),
        "candidates": [list(key) for key, _ in winners],
    }
    if len(winners) != 1:
        return None, dict(
            evidence, reason="insufficient_or_ambiguous_historical_results"
        )
    key, races = winners[0]
    evidence["matching_events"] = [
        {
            "date": e[0],
            "city": " ".join(e[1]),
            "hill": e[2],
            "team": e[3],
            "place": events[e],
        }
        for e in sorted(races)
    ]
    return key, evidence
