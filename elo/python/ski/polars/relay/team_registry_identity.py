"""Exact reviewed team-member identity, independent of rating availability."""
from pathlib import Path
import sys
from urllib.parse import urlparse, parse_qs

PARENT = str(Path(__file__).resolve().parents[1])
if PARENT not in sys.path:
    sys.path.append(PARENT)
from cross_country_athlete_registry import lookup, RegistryConflict
from cross_country_archive_identity import read_registry

class TeamIdentityHold(ValueError):
    pass


def member_provider_ids(element):
    """Retain native/code evidence from the member's own official anchor."""
    href = element.get('href', '')
    url = urlparse(href)
    query = parse_qs(url.query)
    native = ''
    if href:
        if url.hostname not in {'www.fis-ski.com', 'fis-ski.com'} or url.path != '/DB/general/athlete-biography.html':
            raise TeamIdentityHold('foreign/non-athlete member profile URL')
        if query.get('sectorcode', [''])[0].upper() != 'CC':
            raise TeamIdentityHold('member profile sector conflict')
        values = query.get('competitorid', [])
        if len(values) != 1 or not values[0].isdigit():
            raise TeamIdentityHold('invalid member native ID')
        native = values[0]
    cells = element.select('.g-lg-2.g-md-2.g-sm-3.hidden-xs.justify-right')
    if len(cells) > 1:
        raise TeamIdentityHold('ambiguous member code cells')
    code = cells[0].get_text(strip=True) if cells else ''
    if code and not code.isdigit():
        raise TeamIdentityHold('invalid member FIS code')
    return {'FIS_Competitor_ID': native, 'FIS_Code': code, 'FIS_Profile_URL': href}


def read_team_registry(root):
    # Existing loader merges reviewed legacy and unified bindings, with cache
    # invalidation and conflict checks. No CSV writes or name-based admission.
    return read_registry(Path(root) / 'fis_identity_registry.csv')


def registry_member_identity(row, scores, gender, registry_rows):
    """Return identity/accepted features or None for the unchanged legacy path.

    B-only identities receive NO new numeric prior here. The caller keeps its
    existing quartile features. A known A identity missing its state is held.
    """
    code, native = row.get('FIS_Code', ''), row.get('FIS_Competitor_ID', '')
    if not code and not native:
        return None
    sex = {'men': 'M', 'ladies': 'L'}[gender]
    try:
        binding = lookup(registry_rows, sex=sex, sector='CC', fis_code=code,
                         fis_competitor_id=native)
    except RegistryConflict as error:
        raise TeamIdentityHold(str(error)) from error
    if binding is None:
        return None
    aid = binding['canonical_athlete_id']
    if not aid:
        raise TeamIdentityHold('reviewed binding lacks canonical ID')
    records = [r for r in scores.to_dict('records')
               if str(r['ID']).removesuffix('.0') == aid]
    if len(records) > 1:
        raise TeamIdentityHold('multiple accepted states for canonical identity')
    if records:
        return {'ID': aid, 'Skier': records[0]['Skier'],
                'Identity_Source': 'reviewed_registry_provider_pair',
                'Rating_Source': 'accepted_history_by_canonical_id',
                'accepted_rating_row': records[0]}
    if binding.get('has_A') != '0':
        raise TeamIdentityHold('established/unknown A status has no accepted state')
    return {'ID': aid, 'Skier': binding['display_name'],
            'Identity_Source': 'reviewed_registry_provider_pair',
            'Rating_Source': 'existing_team_quartile_fallback_B_only',
            'accepted_rating_row': None}
