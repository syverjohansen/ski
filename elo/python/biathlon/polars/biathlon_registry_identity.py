"""Opt-in catalogue authority for already reviewed updater identities only."""
from __future__ import annotations
import csv,hashlib
from pathlib import Path
import biathlon_athlete_registry as registry
from biathlon_official_adapter import IdentityResolver,load_aliases
from ibu_source_contract import IBUContractError

SOURCE_ROLE=registry.SOURCE_ROLE

class RegistryIdentityResolver:
    def __init__(self,histories,*,registry_rows,legacy_aliases,source_role,history_sources):
        if source_role!=SOURCE_ROLE:raise IBUContractError('explicit accepted_individual_updater role required; raw IDs cannot substitute')
        if set(history_sources)!={'M','L'} or any(Path(history_sources[s]).name!=('men_scrape_update.csv' if s=='M' else 'ladies_scrape_update.csv') for s in history_sources):raise IBUContractError('exact accepted individual updater source paths required')
        registry.validate_rows(registry_rows)
        expected=registry.legacy_aliases(registry_rows,source_role=source_role)
        if expected!=legacy_aliases:raise IBUContractError('registry/legacy alias equivalence failed; no extra/missing/changed link permitted')
        self.base=IdentityResolver(histories,dict(expected));self.records={r['ibu_id']:r for r in registry_rows}
        self.aliases=dict(expected);self.source_role=source_role
    def resolve(self,*,ibu_id,official_name,sex):
        row=self.records.get(ibu_id)
        if row is None:return None,'untracked_provider_intake_required'
        if sex not in {'M','L'}:return None,'source_sex_unknown'
        if row['sex'] not in {'M','L'}:return None,'provider_only_metadata_sex_unknown'
        if row['sex']!=sex:return None,'registry_source_sex_conflict'
        if not row.get('canonical_athlete_id'):return None,'provider_only_intake_required'
        profile,method=self.base.resolve(ibu_id=ibu_id,official_name=official_name,sex=sex)
        if profile is None:return None,'known_identity_missing_history'
        if (profile.sex,profile.local_id)!=(row['sex'],row['canonical_athlete_id']):raise IBUContractError('reviewed catalogue/updater conjunction conflict')
        return profile,method  # Same history object values/name/Birthday/method as legacy path.

def load_reviewed_resolver(histories,*,registry_path,aliases_path,source_role,history_sources):
    if aliases_path is None:raise IBUContractError('existing legacy alias source is required for equivalence')
    rows=registry.load_registry(registry_path)
    return RegistryIdentityResolver(histories,registry_rows=rows,legacy_aliases=load_aliases(aliases_path),source_role=source_role,history_sources=history_sources)
