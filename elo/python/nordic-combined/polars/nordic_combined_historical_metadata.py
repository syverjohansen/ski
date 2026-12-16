"""Reviewed metadata-only newcomer descriptors; never a rated reference.

The externally pinned receipt is an explicit admission authority. Its raw-source
locators are reviewed evidence, not a claim that this loader rereads raw history.
No descriptor discovers an identity by name or supplies a rating/Exp value.
"""
from __future__ import annotations
import ast
import hashlib
import inspect
import json
from datetime import date, datetime
from pathlib import Path

SCHEMA = 'nordicnumbers.nc-historical-metadata/v1'
LAW = 'original-nc-metadata-required-base1300-exp0/v1'
METADATA_FIELDS = {'Date', 'Sex', 'ID', 'Skier', 'Nation', 'Birthday'}

class MetadataError(RuntimeError):
    pass

def require(ok, message):
    if not ok:
        raise MetadataError(message)

def digest(value):
    return hashlib.sha256(value).hexdigest()

def load_receipt(path: Path | None, expected_sha: str | None):
    require(bool(path) == bool(expected_sha), 'descriptor receipt and external SHA must be supplied together')
    if path is None:
        return None
    raw = path.read_bytes()
    require(len(raw) <= 65536 and digest(raw) == expected_sha, 'descriptor receipt hash/size mismatch')
    data = json.loads(raw)
    require(set(data) == {'schema','execution_authorized','initialization_law','producer_sha256','event','descriptors'}, 'descriptor receipt schema')
    require(data['schema'] == SCHEMA and data['execution_authorized'] is True and data['initialization_law'] == LAW, 'descriptor authority disabled or law unsupported')
    require(set(data['producer_sha256']) == {'nordic_combined_results_identity.py','nordic_combined_results_replay.py','nordic_combined_historical_metadata.py','nordic_combined_results_promote.py','nordic_combined_results_apply.py'}, 'producer inventory')
    for name, sha in data['producer_sha256'].items():
        require(digest(Path(__file__).with_name(name).read_bytes()) == sha, 'descriptor producer changed')
    require(set(data['event']) == {'date','sex','season','race','event_kind','race_type'}, 'descriptor event schema')
    require(date.fromisoformat(data['event']['date']).isoformat() == data['event']['date'], 'event date must be canonical ISO')
    require(type(data['descriptors']) is list and bool(data['descriptors']), 'empty descriptor inventory')
    keys=set(); natives=set()
    for item in data['descriptors']:
        require(set(item) == {'native','code','metadata','source','qualification'}, 'descriptor item schema')
        require(item['qualification'] == 'source_corrob' and all(type(item[x]) is str and item[x] for x in ('native','code')), 'descriptor typed provider key')
        m=item['metadata']; s=item['source']
        require(type(m) is dict and set(m) == METADATA_FIELDS, 'metadata-only fields required; raw Elo/Exp forbidden')
        require(all(type(v) is str and v for v in m.values()), 'missing metadata/Birthday')
        require(m['Sex'] in {'M','L'}, 'descriptor sex')
        try:
            born=datetime.fromisoformat(m['Birthday']).date(); observed=date.fromisoformat(m['Date'])
        except (ValueError, TypeError):
            raise MetadataError('invalid source Birthday/date calendar') from None
        require(observed.isoformat() == m['Date'], 'source date must be canonical ISO')
        require(born < observed < date.fromisoformat(data['event']['date']), 'descriptor Birthday/source date/cutoff')
        require(set(s)=={'role','path','blob','blob_sha256','blob_bytes','header_sha256','record','byte_offset','row_sha256','Birthday_precision','source_vintage'}, 'descriptor source schema')
        require(s['role']=='combined_raw_historical_metadata_only' and s['source_vintage'] and s['Birthday_precision'], 'descriptor source role/precision')
        filename = 'all_men_scrape.csv' if m['Sex'] == 'M' else 'all_ladies_scrape.csv'
        require(s['path'] == 'elo/python/nordic-combined/polars/excel365/' + filename, 'descriptor raw sector/sex/source-role path')
        for name,width in [('blob',40),('blob_sha256',64),('header_sha256',64),('row_sha256',64)]:
            require(type(s[name]) is str and len(s[name])==width and all(c in '0123456789abcdef' for c in s[name]), 'source hash syntax')
        require(all(type(s[k]) is int for k in ('record','byte_offset','blob_bytes')) and s['record']>1 and 0<s['byte_offset']<s['blob_bytes'], 'source locator')
        key=(m['Sex'],m['ID']); require(key not in keys and item['native'] not in natives, 'duplicate descriptor identity');keys.add(key);natives.add(item['native'])
    return data

def select(receipt, row, bindings, *, mapped=False):
    if receipt is None:
        return None
    expected=receipt['event']
    require(all(row.get(k)==v for k,v in expected.items()), 'descriptor event/cutoff mismatch')
    native=row['fis_competitor_id']
    items=[d for d in receipt['descriptors'] if d['native']==native]
    if not items:
        return None
    item=items[0];m=item['metadata']; binding=bindings.get(native)
    require(binding is not None and (binding['sex'],binding['canonical_athlete_id'],binding['fis_code'])==(m['Sex'],m['ID'],item['code']), 'descriptor registry native/code/sex/local conjunction')
    require(row['fis_code']==item['code'] and (row['sex']=='Mixed' or row['sex']==m['Sex']), 'descriptor observed native/code/sex')
    if mapped:
        require((row['canonical_sex'],row['canonical_athlete_id'],row['canonical_name'],row['canonical_nation'])==(m['Sex'],m['ID'],m['Skier'],m['Nation']), 'descriptor mapped canonical metadata changed')
    return item

def verify_original_law(candidate_row, base):
    # Source-bound original expression; descriptors cannot introduce another seed.
    tree=ast.parse(inspect.getsource(candidate_row))
    exp=[n for n in ast.walk(tree) if isinstance(n,ast.keyword) and n.arg=='Exp']
    require(base==1300.0 and len(exp)==1 and ast.dump(exp[0].value,include_attributes=False)==ast.dump(ast.parse('str(int(float(metadata.get("Exp") or 0)) + 1)',mode='eval').body,include_attributes=False), 'original initializer law changed')

def public_receipt(receipt, sha, used):
    return {'receipt_sha256':sha,'initialization_law':LAW,'metadata_only':True,
            'used_keys':sorted([list(key) for key in used]),'raw_ratings_or_Exp_used':False}


def validate_authority_inputs(evidence, receipt, receipt_path, receipt_sha, registry_path):
    """Exact two-file external authority inventory; never a generic extras allowlist."""
    if receipt is None:
        require(evidence is None, 'unexpected historical authority without external receipt')
        return {}
    expected = {
        'receipt': {'file': str(receipt_path.resolve()), 'sha256': receipt_sha},
        'registry': {'file': str(registry_path.resolve()), 'sha256': digest(registry_path.read_bytes())},
    }
    require(evidence == expected, 'historical external authority inventory mismatch')
    require(digest(receipt_path.read_bytes()) == receipt_sha, 'historical receipt CAS mismatch')
    return expected


def validate_report_event(receipt, report):
    if receipt is not None:
        observed = dict(report.get('event', {}), season=str(report.get('season')))
        require(all(observed.get(k) == v for k,v in receipt['event'].items()),
                'report event differs from externally approved metadata event')
