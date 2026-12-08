"""Source-only two-run inventory, display projection and isolated-plan bridge.

No downloads, rating calculation, accepted writes, activation or identity adoption.
The persisted engine remains the calculation authority; this module does not
extend any existing checkpoint/identity/reconciliation approval to new events.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date
import csv
import io
import os
import stat
import hashlib
import json
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from alpine_repair_common import canonical_bytes, object_hash, parse_json
from alpine_results_deferral import snapshot
from alpine_results_gap import MissingRace
from alpine_two_run_results import parse_two_run_results, seconds

CATALOGUE = 'nordicnumbers.alpine-migration-catalogue/v1'
INVENTORY = 'nordicnumbers.alpine-two-run-inventory/v1'
DISPLAY = 'nordicnumbers.alpine-race-observations-manifest/v1'
TECHNICAL = {'Slalom', 'Giant Slalom'}
EFFECTS = dict.fromkeys(('rating_generation_performed', 'accepted_histories_modified',
                         'publication_ready', 'activation_performed'), False)
EVENT_FIELDS = ('event_id', 'source_namespace', 'source_event_id', 'stage', 'sex',
                'date', 'season', 'race', 'discipline', 'city', 'country', 'source_url')
OBSERVATION_FIELDS = (set(EVENT_FIELDS) - {'city', 'country', 'source_url'}) | {
    'official_place', 'result_status', 'run1_status', 'run2_status',
    'run1_time', 'run2_time', 'total_time', 'run1_time_source',
    'fis_competitor_id', 'fis_code', 'name', 'nation', 'elo_eligible',
    'placing_points_eligible', 'elo_order', 'elo_group',
    'source_sha256', 'parser_sha256', 'canonical_athlete_id',
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(value):
    require(isinstance(value, str) and len(value) == 64 and
            all(c in '0123456789abcdef' for c in value), 'invalid SHA256')
    return value


def number(value):
    require(type(value) is int and value >= 0, 'nonnegative integer required')
    return value



def no_effects(value):
    return isinstance(value,dict) and set(value)==set(EFFECTS) and all(v is False for v in value.values())


def event_metadata(gap):
    """Source-qualified event identity; local race numbers are never native IDs."""
    query = parse_qs(urlparse(gap.results_url).query, keep_blank_values=True)
    url = urlparse(gap.results_url)
    require(url.scheme == 'https' and url.netloc == 'www.fis-ski.com' and
            url.path == '/DB/general/results.html' and not url.fragment and
            query.get('sectorcode') == ['AL'] and len(query.get('raceid', [])) == 1 and
            query['raceid'][0].isascii() and query['raceid'][0].isdigit() and
            int(query['raceid'][0]) > 0, 'invalid native final URL')
    require(gap.sex in {'M', 'L'} and type(gap.season) is int and
            type(gap.race) is int and gap.season > 0 and gap.race > 0,
            'invalid local event identity')
    date.fromisoformat(gap.date)
    native = query['raceid'][0]
    return dict(event_id=f'FIS:AL:race:{native}:final:{gap.sex}',
                source_namespace='FIS:AL', source_event_id=native, stage='final',
                sex=gap.sex, date=gap.date, season=gap.season, race=gap.race,
                discipline=gap.distance, city=gap.city, country=gap.country,
                source_url=gap.results_url)


def checked_event(event):
    require(isinstance(event, dict) and set(event) == set(EVENT_FIELDS),
            'closed event metadata required')
    gap = MissingRace(event['date'], event['sex'], event['season'], event['race'],
                      event['city'], event['country'], event['discipline'], event['source_url'])
    require(event_metadata(gap) == event, 'native/local event identity mismatch')
    return event


def inspect_source(body, gap, *, run1_pdf=None, run1_source_url=None):
    """Reparse one retained official event; canonical identity remains unresolved.

    Observation fields match the persisted v4 interface. Display can proceed
    without assigning canonical IDs or claiming any rating receipt.
    """
    parsed = parse_two_run_results(body, gap, run1_pdf=run1_pdf,
                                   run1_source_url=run1_source_url)
    event = event_metadata(gap)
    source_sha = hashlib.sha256(body).hexdigest()
    parser_sha = hashlib.sha256(Path(__file__).with_name('alpine_two_run_results.py').read_bytes()).hexdigest()
    rows = []
    for original in parsed['observations']:
        row = dict(original)
        for field in ('official_place', 'run1_time', 'run2_time', 'total_time', 'elo_order', 'elo_group'):
            if row[field] == '':
                row[field] = None
        row.update({k: event[k] for k in EVENT_FIELDS if k not in ('city', 'country', 'source_url')})
        row.update(source_sha256=source_sha, parser_sha256=parser_sha,
                   canonical_athlete_id=None)
        rows.append(row)
    return {'event': event, 'source_sha256': source_sha, 'parser_sha256': parser_sha,
            'run1_source_sha256': hashlib.sha256(run1_pdf).hexdigest() if run1_pdf else None,
            'observations': rows, 'effects': dict(EFFECTS)}


def source_receipt(inspection):
    """Metadata resume record, deliberately not a rating/identity approval."""
    checked_event(inspection['event'])
    require(no_effects(inspection['effects']), 'inspection effects mismatch')
    rows = inspection['observations']
    event = inspection['event']
    sha(inspection['source_sha256']); sha(inspection['parser_sha256'])
    require(rows and len({r['fis_competitor_id'] for r in rows}) == len(rows) and
            len({r['fis_code'] for r in rows}) == len(rows),
            'duplicate native observation')
    groups = {'FINISHED': 1, 'DNF2': 2, 'DNS2': 2, 'DSQ2': 2, 'DNQ': 3, 'DNF1': 4, 'DSQ1': 4, 'DNS1': None}
    ranking = []
    for row in rows:
        require(isinstance(row, dict) and set(row) == OBSERVATION_FIELDS,
                'closed source-only observation fields required')
        require(all(row[k] == event[k] for k in EVENT_FIELDS if k not in ('city','country','source_url')), 'observation local metadata mismatch')
        require(row['event_id'] == event['event_id'] and row['sex'] == event['sex'] and
                row['source_sha256'] == inspection['source_sha256'] and
                row['parser_sha256'] == inspection['parser_sha256'], 'observation source/event mismatch')
        require(row['canonical_athlete_id'] is None,
                'source inspection cannot adopt canonical identity')
        status = row['result_status']
        require(status in groups and type(row['elo_eligible']) is bool and
                type(row['placing_points_eligible']) is bool and
                row['elo_eligible'] == (status != 'DNS1') and
                row['placing_points_eligible'] == (status == 'FINISHED'), 'status eligibility differs')
        for field in ('fis_competitor_id','fis_code'):
            require(isinstance(row[field],str) and row[field].isascii() and
                    row[field].isdigit() and int(row[field]) > 0, 'invalid native athlete/code')
        require(isinstance(row['name'],str) and row['name'] and isinstance(row['nation'],str) and row['nation'], 'missing physical identity')
        group = groups[status]
        if status == 'FINISHED':
            require(type(row['official_place']) is int and row['official_place'] > 0, 'classified official place required')
            require(seconds(row['run1_time']) + seconds(row['run2_time']) == seconds(row['total_time']), 'classified time mismatch')
        else:
            require(row['official_place'] is None and row['run2_time'] is None and row['total_time'] is None,
                    'terminal result invented performance')
        expected_run1 = 'COMPLETE' if group in (1,2,3) else status[:-1]
        expected_run2 = {'FINISHED':'COMPLETE','DNF2':'DNF','DNS2':'DNS','DSQ2':'DSQ','DNQ':'NOT_QUALIFIED'}.get(status,'NOT_REACHED')
        require(row['run1_status'] == expected_run1 and row['run2_status'] == expected_run2, 'run status mismatch')
        if group in (1,2,3):
            seconds(row['run1_time'])
        else:
            require(row['run1_time'] is None, 'terminal first run invented time')
        if group is None:
            require(row['elo_order'] is None and row['elo_group'] is None, 'DNS1 has Elo order')
        else:
            require(type(row['elo_group']) is int and row['elo_group'] == group and
                    type(row['elo_order']) is int, 'rating order/group invalid')
            ranking.append(((group, row['official_place'] if group == 1 else seconds(row['run1_time']) if group in (2,3) else 0), row))
    previous, rank = None, 0
    for position, (key, row) in enumerate(sorted(ranking, key=lambda pair:pair[0]), 1):
        if key != previous:
            rank = position
        require(row['elo_order'] == rank, 'rating competition order differs')
        previous = key

    return {'event': event, 'source_sha256': inspection['source_sha256'],
            'parser_sha256': inspection['parser_sha256'],
            'run1_source_sha256': inspection['run1_source_sha256'],
            'observations_sha256': object_hash(rows),
            'observation_count': len(rows),
            'public_count': sum(r['result_status'] != 'DNS1' for r in rows),
            'eligible_count': sum(r['elo_eligible'] for r in rows),
            'classified_count': sum(r['placing_points_eligible'] for r in rows),
            'status_counts': dict(Counter(r['result_status'] for r in rows)),
            'unresolved_eligible_count': sum(r['elo_eligible'] for r in rows),
            'identity_authority_sha256': None, 'effects': dict(EFFECTS)}


def observation_export(inspections):
    """Pure bytes: caller writes only a separately reviewed isolated output.

    JSONL retains DNS1 internally. Public projection omits DNS1; ratings are
    absent, not zero and not copied from legacy classified history.
    """
    files, entries, local, native = {}, [], set(), set()
    for inspection in inspections:
        receipt = source_receipt(inspection); event = receipt['event']
        key = event['sex'], event['season'], event['race']
        require(key not in local and event['event_id'] not in native,
                'duplicate native/local export event')
        local.add(key); native.add(event['event_id'])
        name = f"observations/{event['sex']}-{event['season']}-{event['race']}.jsonl"
        raw = b''.join(canonical_bytes(r) + b'\n' for r in inspection['observations'])
        files[name] = raw
        entries.append({'event': event,
                        'observations': {'file': name, 'bytes': len(raw),
                                         'sha256': hashlib.sha256(raw).hexdigest()},
                        'observation_count': receipt['observation_count'],
                        'public_count': receipt['public_count'],
                        'status_counts': receipt['status_counts']})
    require(entries, 'empty observation export')
    return {'schema_version': DISPLAY, 'events': entries,
            'inputs': {'bundle_manifest_sha256': None,
                       'activation_authority_sha256': None}}, files



def discover_metadata(path, sex, expected_sha256, *, max_bytes=512*1024*1024):
    """One bounded consumed CSV stream; retain metadata only, never rating cells.

    Does not fetch native IDs or assume local Race equals FIS raceid. Repeated
    accepted rows/labels remain counted; Olympic aliases are not deduplicated.
    Earliest affected checkpoint cannot be inferred from this inventory alone.
    """
    require(sex in {'M','L'}, 'invalid metadata source sex')
    sha(expected_sha256)
    path=Path(path)
    require(not path.is_symlink(), 'metadata symlink input')
    fd=os.open(path,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0))
    groups={};total=0;digest=hashlib.sha256()
    class Consumed(io.RawIOBase):
        def __init__(self, file):self.file=file
        def readable(self):return True
        def readinto(self, buffer):
            nonlocal total
            size=self.file.readinto(buffer)
            if size:
                total+=size
                require(total<=max_bytes, 'metadata byte cap')
                digest.update(memoryview(buffer)[:size])
            return size
    with os.fdopen(fd,'rb',buffering=0) as file:
        before=os.fstat(file.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_nlink==1 and before.st_size<=max_bytes,
                'metadata input type/size')
        # Closing the wrapper does not own/close the separately scoped file.
        with io.TextIOWrapper(io.BufferedReader(Consumed(file)),encoding='utf-8-sig',newline='') as text:
            reader=csv.DictReader(text)
            fields=('Date','Season','Race','Distance','City','Country','Event')
            require(reader.fieldnames and all(f in reader.fieldnames for f in fields) and
                    len(reader.fieldnames)==len(set(reader.fieldnames)), 'metadata CSV columns')
            for record,row in enumerate(reader,1):
                require(None not in row and all(row[f] is not None for f in fields), 'malformed metadata CSV record')
                require(row['Season'].isascii() and row['Season'].isdigit() and row['Race'].isascii() and row['Race'].isdigit(), 'invalid metadata order')
                day=date.fromisoformat(row['Date']).isoformat()
                season,race=int(row['Season']),int(row['Race'])
                require(season>0, 'invalid metadata season')
                key=(season,race,day,row['Distance'])
                item=groups.setdefault(key,{'sex':sex,'season':season,'race':race,'date':day,
                    'discipline':row['Distance'],'accepted_rows':0,'first_csv_record':record,
                    'last_csv_record':record,'cities':set(),'countries':set(),'event_labels':set()})
                item['accepted_rows']+=1;item['last_csv_record']=record
                for target,source in [('cities','City'),('countries','Country'),('event_labels','Event')]:item[target].add(row[source])
            # DictReader has consumed the same stream through EOF, including its tail.
        after=os.fstat(file.fileno())
    signature=lambda value:(value.st_dev,value.st_ino,value.st_size,value.st_mtime_ns,value.st_ctime_ns)
    require(signature(before)==signature(after)==signature(path.stat(follow_symlinks=False)) and total==after.st_size,
            'metadata input changed while consumed')
    require(digest.hexdigest()==expected_sha256, 'metadata source SHA differs')
    events=[]
    for key in sorted(groups):
        item=groups[key]
        for name in ('cities','countries','event_labels'):item[name]=sorted(item[name])
        item['native_event_id']=None
        item['native_binding_status']='unresolved_not_inferred_from_local_race'
        events.append(item)
    return {'schema_version':'nordicnumbers.alpine-history-metadata-inventory/v1',
            'sex':sex,'source':{'bytes':total,'sha256':digest.hexdigest()},
            'events':events,'event_metadata_sha256':object_hash(events),
            'competitive_rows':sum(e['accepted_rows'] for e in events if e['race']>0),
            'noncompetitive_rows':sum(e['accepted_rows'] for e in events if e['race']==0),
            'two_run_local_events':sum(e['race']>0 and e['discipline'] in TECHNICAL for e in events),
            'historical_correction_complete':False,'effects':dict(EFFECTS)}


def catalogue(events, accepted_inputs):
    """Freeze a complete metadata selection before inspecting official results.

    Completeness is relative to the caller's source-bound retained catalogue,
    never inferred from the number of acquired or successfully parsed events.
    Includes all disciplines so later replay/K dependencies cannot disappear.
    """
    require(events and accepted_inputs, 'catalogue/source inputs required')
    for digest in accepted_inputs.values():
        sha(digest)
    events = [checked_event(e) for e in events]
    require(len({e['event_id'] for e in events}) == len(events) and
            len({(e['sex'], e['season'], e['race']) for e in events}) == len(events),
            'catalogue duplicate native/local mapping')
    ordered = sorted(events, key=lambda e: (e['date'], e['sex'], e['season'], e['race']))
    return {'schema_version': CATALOGUE, 'accepted_inputs': accepted_inputs,
            'events': ordered, 'event_set_sha256': object_hash(ordered)}


def build_inventory(frozen_catalogue, receipts=()):
    """Resume by event+source receipts without turning a partial tranche into success."""
    require(frozen_catalogue['schema_version'] == CATALOGUE, 'unknown catalogue schema')
    checked = catalogue(frozen_catalogue['events'], frozen_catalogue['accepted_inputs'])
    require(checked == frozen_catalogue, 'catalogue selection/hash/order changed')
    by_event = {e['event_id']: e for e in checked['events']}
    selected = [e for e in checked['events'] if e['discipline'] in TECHNICAL]
    require(selected, 'no two-run events in catalogue')
    completed = {}
    for receipt in receipts:
        event = checked_event(receipt['event']); eid = event['event_id']
        require(eid in by_event and event == by_event[eid] and eid not in completed and
                event['discipline'] in TECHNICAL, 'resume event differs or duplicates')
        require(no_effects(receipt['effects']) and receipt['identity_authority_sha256'] is None and
                number(receipt['unresolved_eligible_count']) == number(receipt['eligible_count']),
                'source receipt is not identity/rating authority')
        for name in ('source_sha256', 'parser_sha256', 'observations_sha256'):
            sha(receipt[name])
        if receipt['run1_source_sha256'] is not None:
            sha(receipt['run1_source_sha256'])
        counts = receipt['status_counts']
        require(set(counts) <= {'FINISHED','DNF2','DNS2','DSQ2','DNQ','DNF1','DSQ1','DNS1'} and
                sum(number(v) for v in counts.values()) == number(receipt['observation_count']) and
                number(receipt['eligible_count']) == receipt['observation_count'] - counts.get('DNS1', 0) and
                number(receipt['public_count']) == receipt['eligible_count'] and
                number(receipt['classified_count']) == counts.get('FINISHED', 0), 'resume counts differ')
        completed[eid] = receipt
    work = [{'event': e, 'status': 'retained_source_receipt_identity_pending' if e['event_id'] in completed
             else 'source_required', 'source_receipt_sha256': object_hash(completed[e['event_id']])
             if e['event_id'] in completed else None} for e in selected]
    return {'schema_version': INVENTORY, 'catalogue_sha256': object_hash(checked),
            'events': work, 'selected_events': len(work), 'retained_source_receipt_events': len(completed),
            'source_receipt_coverage_complete': len(completed) == len(work),
            'rating_ready': False, 'historical_completeness_certified': False, 'effects': dict(EFFECTS),
            'replay_dependency': {
                'status': 'requires_separate_boundary_and_K_authority',
                'formula': 'existing_formula_corrected_full_suffix',
                'earliest_checkpoint_assumed': False,
                'global_max_and_full_season_counts_required': True,
                'all_subsequent_events_and_season_rollovers_required': True,
                'catalogue_all_discipline_events': len(checked['events'])}}


def candidate_bridge(frozen_catalogue, inventory, plan):
    """Metadata-only bridge to an externally reviewed persisted-engine plan.

    An old nine-event/273 plan cannot cover new daily or historical events.
    No engine import, initialization, materialization, K or calculation occurs.
    """
    require(inventory['catalogue_sha256'] == object_hash(frozen_catalogue), 'inventory catalogue differs')
    require(catalogue(frozen_catalogue['events'], frozen_catalogue['accepted_inputs']) == frozen_catalogue, 'candidate catalogue changed')
    require(inventory['source_receipt_coverage_complete'] is True, 'incomplete official coverage')
    expected = [event_metadata(MissingRace(**p['event'])) for p in plan['events']]
    require(expected == frozen_catalogue['events'], 'candidate must replay entire frozen all-discipline cohort')
    require(plan['schema_version'] == 'nordicnumbers.alpine-persisted-repair-plan/v1' and
            plan['rating_policy'] == 'existing_formula_corrected_full_suffix', 'unsupported engine contract')
    # This bridge describes required review; merely copying a policy hash never authorizes execution.
    return {'schema_version': 'nordicnumbers.alpine-migration-candidate-bridge/v1',
            'plan_sha256': object_hash(plan), 'inventory_sha256': object_hash(inventory),
            'engine': 'alpine_persisted_repair.py', 'engine_scope_must_be_independently_validated': True,
            'existing_engine_season_format_supported': plan.get('season') == 2027 and all(e['season']==2027 and e['discipline'] in TECHNICAL for e in expected),
            'remaining_gates': ['revalidate_all_retained_raw_sources_and_receipts', 'complete_identity_and_state_authority', 'reviewed_replay_boundary_and_K_cohort',
                                'current_source_and_consumer_parity', 'resource_and_execution_release',
                                'saved_arithmetic_and_performance_review', 'separate_activation'],
            'execution_authorized': False, 'effects': dict(EFFECTS)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument('--catalogue', type=Path)
    selection.add_argument('--history', nargs=3, metavar=('PATH','SEX','SHA256'))
    parser.add_argument('--catalogue-sha256')
    parser.add_argument('--receipt', nargs=2, action='append', default=[], metavar=('PATH','SHA256'))
    args = parser.parse_args()
    def read(path, digest):
        descriptor, raw = snapshot(path, capture=True, limit=16*1024*1024)
        require(descriptor['sha256'] == sha(digest), 'pinned input hash differs')
        return parse_json(raw)
    if args.history:
        require(not args.receipt and args.catalogue_sha256 is None, 'history discovery cannot resume candidate receipts')
        path,sex,digest=args.history
        print(json.dumps(discover_metadata(Path(path),sex,digest),indent=2,sort_keys=True))
        return 0
    result = build_inventory(read(args.catalogue, args.catalogue_sha256),
                             [read(Path(path), digest) for path, digest in args.receipt])
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
