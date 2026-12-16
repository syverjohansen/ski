"""IBU-native identity records; source-qualified bridges, no actor activation.

Reuses the registry seed schema plus IBUId and LocalSourceRole. No histories,
provider requests, name-based admission, state/default rating or ID allocation.
"""
from __future__ import annotations
import csv,io
from pathlib import Path
import sys

try:
    import cross_country_athlete_registry as core
except ModuleNotFoundError:
    sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'ski/polars'))
    import cross_country_athlete_registry as core

SOURCE_ROLE='accepted_individual_updater'
SEED_FIELDS=(*core.SEED_FIELDS_WITH_LOCAL_ID,'IBUId','LocalSourceRole')
RegistryConflict=core.RegistryConflict


def validate_rows(rows):
    core.validate_rows(rows);local={}
    for row in rows:
        if row.get('sector')!='IBU' or not row.get('ibu_id'):raise ValueError('explicit IBU-native record required')
        role=row.get('local_source_role','');aid=row.get('canonical_athlete_id','')
        if row.get('firstskisport_id'):raise ValueError('this provider-import boundary cannot infer Firstski authority')
        if aid:
            if role!=SOURCE_ROLE or row.get('sex') not in {'M','L'}:raise ValueError('local bridge needs exact accepted updater role and known sex')
            key=(role,row['sex'],aid)
            if key in local:raise RegistryConflict('multiple IBU natives claim one local actor; explicit alias evidence required')
            local[key]=row['ibu_id']
        else:
            if role or row.get('has_A')!='0' or row.get('first_recorded_A_date') or row.get('first_A_date'):raise ValueError('unbound provider record requires no local role and A0/no A dates')
    return rows


def from_seed_row(seed):
    if set(seed)!=set(SEED_FIELDS):raise ValueError('IBU seed requires exact explicit role/native columns')
    row=core.from_seed_row({k:v for k,v in seed.items() if k!='LocalSourceRole'},sector='IBU')
    row['local_source_role']=seed['LocalSourceRole'];validate_rows([row]);return row


def seed_view(rows):
    validate_rows(rows)
    copied=[dict(row,_seed_explicit_local_id='1') for row in rows]
    exported=core.seed_view(copied,sector='IBU')
    for seed,row in zip(exported,rows):seed['LocalSourceRole']=row.get('local_source_role','')
    return [{k:seed[k] for k in SEED_FIELDS} for seed in exported]


def load_registry(path):
    with Path(path).open(newline='',encoding='utf-8-sig') as f:
        reader=csv.DictReader(f,strict=True)
        if reader.fieldnames!=list(SEED_FIELDS):raise ValueError('IBU registry header/order')
        rows=[from_seed_row(seed) for seed in reader]
    return validate_rows(rows)


def render_seed(rows):
    out=io.StringIO(newline='');writer=csv.DictWriter(out,fieldnames=SEED_FIELDS,lineterminator='\n');writer.writeheader();writer.writerows(seed_view(rows));return out.getvalue()


def provider_key(row):return ('biathlon','IBU',row['ibu_id'])
def local_key(row):
    return (row['local_source_role'],row['sex'],row['canonical_athlete_id']) if row.get('canonical_athlete_id') else None


def legacy_aliases(rows,*,source_role):
    """Same21 existing alias pairs, only in the explicitly accepted updater scope.

    Identity only: not an eligibility/history or state/default rating view.
    """
    if source_role!=SOURCE_ROLE:raise ValueError('unqualified/raw-source numeric identity is forbidden')
    validate_rows(rows)
    return {row['ibu_id']:row['canonical_athlete_id'] for row in rows if row.get('canonical_athlete_id') and row['local_source_role']==source_role}


def lookup_binding(rows,*,native,sex,source_role,local_id=None):
    if source_role!=SOURCE_ROLE:raise ValueError('binding query needs exact updater source role')
    if sex not in {'M','L'}:raise ValueError('binding lookup requires known typed sex')
    validate_rows(rows)
    matches=[row for row in rows if row['ibu_id']==native]
    if not matches:return None
    row=matches[0]
    if row['sex']!=sex:raise RegistryConflict('native/sex conjunction conflict')
    if not row.get('canonical_athlete_id'):return None
    if local_id is not None and row['canonical_athlete_id']!=local_id:raise RegistryConflict('native/local conjunction conflict')
    return dict(row)


def upsert(rows,incoming):
    """Exact idempotence/new native only. Changed records require explicit review."""
    validate_rows(rows);incoming=from_seed_row(incoming) if 'Sex' in incoming else dict(incoming);validate_rows([incoming])
    for row in rows:
        if provider_key(row)==provider_key(incoming):
            if row!=incoming:raise RegistryConflict('existing provider metadata/binding change needs explicit review')
            return [dict(r) for r in rows]
    return validate_rows([*[dict(r) for r in rows],incoming])
