#!/usr/bin/env python3
"""Retain separate official distance qualifications omitted by FirstSkiSport.

FIS event IDs are the primary keys. These records are results, without Elo,
local race ordinals or A-tier assertions. Never feed them to main-race replay.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from cross_country_results_backfill import (
    BackfillError, _atomic_text, fetch_html, parse_classified_results,
    parse_fis_page, validate_results_url,
)

SCHEMA = "nordicnumbers.cross-country-qualification-results/v1"
LABEL = re.compile(
    r"(?P<day>\d{2}\.\d{2}\.\d{4}) - (?P<sex>Women's|Men's) "
    r"(?P<distance>\d+(?:\.\d+)?)km Interval Start (?P<technique>Classic|Free)"
    r" \| (?P<category>WSCQUA|OWGQUA)"
)


def qualification_metadata(label: str) -> dict[str, object]:
    match = LABEL.fullmatch(label)
    if not match:
        raise BackfillError(f"unsupported distance qualification label: {label!r}")
    raced = datetime.strptime(match['day'], '%d.%m.%Y').date()
    return dict(date=raced.isoformat(), season=raced.year + (raced.month >= 7),
                sex='L' if match['sex'] == "Women's" else 'M',
                distance_km=float(match['distance']), technique=match['technique'],
                category=match['category'], stage='qualification', mass_start=False)


def acquire_qualifications(final_html: bytes, final_url: str, *,
                           fetcher=fetch_html, output_dir: Path | None = None) -> list[dict[str, object]]:
    final_id = validate_results_url(final_url)
    final = parse_fis_page(final_html)
    if final.selected_race_id != final_id:
        raise BackfillError('final source ID does not match selected race')
    if not final.excluded_qualification_rows:
        return []
    selected = final.selected_race_label
    final_date = datetime.strptime(selected[:10], '%d.%m.%Y').date()
    sex_label = "Women's" if "Women's" in selected else "Men's"
    candidates = [(race_id, label) for race_id, label in final.options.items()
                  if LABEL.fullmatch(label) and sex_label in label]
    if len(candidates) != 1:
        raise BackfillError('expected one separate distance qualification for this final')
    race_id, label = candidates[0]
    meta = qualification_metadata(label)
    if datetime.fromisoformat(meta['date']).date() >= final_date:
        raise BackfillError('qualification must precede the final')
    url = f'https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid={race_id}'
    html = fetcher(url)
    page = parse_fis_page(html)
    if (page.selected_race_id != race_id or page.selected_race_label != label
            or page.title != final.title or 'official results' not in page.headings
            or not page.has_rank_header or page.excluded_qualification_rows):
        raise BackfillError('qualification identity/classification does not match final meeting')
    rows = parse_classified_results(html)
    appended_ids = {parse_qs(urlparse(r.get('href', '')).query).get('competitorid', [''])[0]
                    for r in final.excluded_qualification_rows if r.get('place', '').isdigit()}
    if not appended_ids <= {r['fis_competitor_id'] for r in rows}:
        raise BackfillError('qualification field does not cover final non-qualifiers')
    digest = hashlib.sha256(html).hexdigest()
    if output_dir is not None:
        _atomic_text(output_dir / 'sources' / f'fis-{race_id}.html', html.decode('utf-8'))
    return [{**meta, 'fis_race_id': race_id, 'final_fis_race_id': final_id,
             'city': page.title.split('Results - ', 1)[1].rsplit(' ', 1)[0],
             'source_url': url, 'source_sha256': digest,
             'discovery_url': final_url, 'discovery_sha256': hashlib.sha256(final_html).hexdigest(),
             'results': rows}]


def merge_qualifications(existing: list[dict], additions: list[dict]) -> dict:
    """An exact repeat is a no-op; a changed source/result needs explicit review."""
    by_key = {}
    for race in [*existing, *additions]:
        if (race.get('stage') != 'qualification'
                or race.get('category') not in ('WSCQUA', 'OWGQUA')
                or race.get('sex') not in ('M', 'L')
                or not str(race.get('fis_race_id', '')).isdigit()
                or not str(race.get('final_fis_race_id', '')).isdigit()
                or race['fis_race_id'] == race['final_fis_race_id']
                or validate_results_url(race['source_url']) != race['fis_race_id']
                or not re.fullmatch('[0-9a-f]{64}', race.get('source_sha256', ''))):
            raise BackfillError('invalid qualification race identity/stage')
        raced = datetime.strptime(race['date'], '%Y-%m-%d').date()
        if race['season'] != raced.year + (raced.month >= 7):
            raise BackfillError('invalid qualification season')
        entrants = set()
        for row in race['results']:
            native = row['fis_competitor_id']
            if (not native.isdigit() or native in entrants
                    or type(row['place']) is not int or row['place'] < 1):
                raise BackfillError('duplicate or unclassified qualification entrant')
            entrants.add(native)
        if not entrants:
            raise BackfillError('empty qualification field')
        key = (race['sex'], race['fis_race_id'])
        prior = by_key.setdefault(key, race)
        if prior != race:
            raise BackfillError(f'conflicting qualification race {key}')
    return {'schema_version': SCHEMA, 'races': sorted(
        by_key.values(), key=lambda r: (r['date'], r['sex'], r['fis_race_id']))}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--final-race-id', action='append')
    mode.add_argument('--merge-candidate', type=Path)
    parser.add_argument('--cache-dir', type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--accepted', type=Path)
    args = parser.parse_args()
    def cached(url):
        race_id = validate_results_url(url)
        raw = (args.cache_dir / f'race{race_id}.html').read_bytes()
        receipt = json.loads((args.cache_dir / f'race{race_id}.json').read_text())
        if (receipt['url'] != url or receipt['status'] != 200
                or hashlib.sha256(raw).hexdigest() != receipt['sha256']):
            raise BackfillError('cached source does not match receipt')
        return raw
    races = []
    if args.merge_candidate:
        candidate = json.loads(args.merge_candidate.read_text())
        if candidate.get('schema_version') != SCHEMA:
            raise BackfillError('unknown candidate qualification schema')
        races.extend(candidate['races'])
    elif not args.cache_dir:
        parser.error('--cache-dir is required for cached final acquisition')
    for race_id in args.final_race_id or []:
        if not race_id.isdigit():
            raise BackfillError('invalid final race ID')
        url = f'https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid={race_id}'
        races.extend(acquire_qualifications(cached(url), url, fetcher=cached))
    existing = json.loads(args.accepted.read_text()) if args.accepted else {'schema_version': SCHEMA, 'races': []}
    if existing.get('schema_version') != SCHEMA:
        raise BackfillError('unknown accepted qualification schema')
    document = merge_qualifications(existing['races'], races)
    _atomic_text(args.output, json.dumps(document, indent=2, ensure_ascii=False) + '\n')


if __name__ == '__main__':
    main()
