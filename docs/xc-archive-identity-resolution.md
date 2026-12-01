# Cross-country archive identity resolution

Identity membership and World Cup rating history are separate. An athlete who
has never appeared in accepted World Cup chronology may already have an ID in
the wider FIS or Russian archive. Creating a fresh FIS-code ID before consulting
those archives splits that athlete's history.

## Daily results

Pass `--archive-root excel365` to cross_country_results_update.py. The archive
catalog reads combined, all-FIS and Russian raw histories for both sexes when
present. It indexes every historical name by canonical ID and sex, excludes
records on or after the earliest candidate race date, and records source hashes.
Missing configured archives fail rather than silently pretending a search ran.

Resolution order:

1. Reviewed stable FIS-code aliases.
2. Persisted FIS-code bindings (with page/code conflict checks).
3. Existing accepted FIS-code IDs or one exact normalized accepted name.
4. One exact normalized name/sex identity across the wider archives.
5. Genuine newcomer FIS-code identity if no exact or likely archive duplicate exists.

Multiple exact IDs, conflicting supplied birthdays or likely spelling duplicates
are quarantined in report.json with candidate evidence. Similarity at or above
0.88 proposes review; it never merges athletes. A current AIN designation or a
nationality change does not hide historical Russian/other-nation candidates.
Unresolved identity errors stop publication.

Archive matches retain their historical ID. Replay and promotion independently
check the archive match before assigning a first World Cup rating state. The
private, stable-FIS-identity lower-tier ledger supplies the starting Elo when
available; otherwise the existing 1300 prior applies. Raw identity archives never
supply Elo values. Athletes already in accepted rated history keep the existing
rating carryover path.

A successful mapping writes fis_identity_registry.csv alongside the isolated
identity candidate. It retains canonical ID, stable FIS code/page ID, first binding
method/date and archive evidence/hash. Subsequent names can change while that
binding remains stable. The companion blog workflow promotes the registry in the
same commit as validated accepted results. It does not alter reviewed aliases.
Merge the ski implementation before the companion workflow change.

## Predictions

The common FIS startlist parser preserves FIS code and competitor page ID while
retaining compatibility with two-value name/nation unpacking. Individual,
weekend and Tour de Ski official startlist builders consult the same registry
and archive catalog. Reviewed display-name mappings continue to work. Fuzzy
name guessing no longer decides those official roster identities.

Archive-only athletes keep their canonical ID even before a World Cup start,
using an explicit 1300 prediction rating prior when accepted ratings are absent.
Identity conflicts propagate as errors; they cannot silently reuse an old
startlist CSV. Prediction archive evidence is bounded by both race date and the
current UTC date. The existing simulation's history-free fallback remains in use;
this change does not calibrate that model or add Russian results to World Cup Elo.

## Acceptance evidence

Synthetic regressions exercise athletes absent from the alias table, archive-only
and Russian-only identity, nationality changes, returning renamed athletes,
persisted-ID/code conflicts, ambiguity, likely duplicates, future exclusion,
source ID parsing, accepted source immutability, replay/promotion and unchanged
lower-tier rating seeds. No production athlete names are required for these tests.

A separate November 29 holdout removed all three repaired athletes' accepted
rows and their reviewed aliases. The general resolver still found:

- VOLKOV Sergey → 10554
- KROUWEL Sander → 18660
- TURLYBEKULY Nartay → 17589

Completely changed names without any existing stable-ID link cannot be inferred
reliably from names alone. Those need additional identity evidence/review. This
implementation automates unambiguous archive matches and remembers their IDs;
it does not claim every spelling or unexplained federation-ID change is safe to
merge automatically. Team-result membership has its existing separate contract;
the new archive-root option is wired into the individual daily results stage.

## Archive catalog completeness (XC-ARCHIVE-GUARD-01)

Before an unbound athlete can be resolved from archives or allocated a newcomer
ID, the configured catalog must contain valid CSV headers for all four sources:
`combined_men_scrape.csv`, `combined_ladies_scrape.csv`,
`russia_men_scrape.csv`, and `russia_ladies_scrape.csv`. Optional `all_*` archives
supplement those sources; they cannot stand in for a missing required file.
This is the same catalog policy used by the results-update entry point, now
expressed once in `require_archive_catalog`.

A complete catalog with valid empty files, or only rows at/after the date cutoff,
is different from a missing catalog. The former can establish no prior match and
retain the existing stable FIS-code newcomer/1300-prior behavior. The latter
raises `IdentityError`; the race, weekend and Tour de Ski prediction callers
propagate it instead of falling back to a new ID. Header/read/body-parse failures
also propagate as identity errors. Cached prediction indexes are invalidated
when source file metadata changes and the required files are checked before use.
Source checksums remain attached to results-mapper evidence.

Already accepted identities and reviewed alias/registry bindings retain their
existing path and ratings without requiring newcomer archive lookup. Direct
`map_identities(..., archive_root=...)` loads the same complete catalog when
archive resolution is needed, so a partial or opposite-sex-only catalog cannot
justify a new identity. Its unresolved report retains the catalog error and no
mapped-results/registry output is emitted. The legacy direct call with no
`archive_root` remains optional; the configured hosted update requires all four
sources before acquisition when a result gap exists.

`test_cross_country_archive_catalog_guard.py` exercises missing, partial,
opposite-sex-only, optional-only and invalid catalogs; valid complete/empty/
future-only catalogs; a reviewed binding; a changed cached catalog; and the
actual three startlist function declarations with synthetic acquisition and
score inputs. Successful caller tests stop immediately after real identity
resolution; they do not run a network scrape or a complete prediction pipeline.
The results updater is also checked for rejection before acquisition. No fuzzy
identity selection, archive Elo import, new athlete alias or rating-policy
change is included.

### Semantic catalog validation

All CSV headers must be unique and nonblank, without surrounding whitespace;
this rejects duplicate identity/date/metadata columns before `DictReader` can
silently choose the last cell. Archive `Date` values must be real calendar days
in exact `YYYY-MM-DD` form, including leap-day rules. Blank, malformed,
impossible, compact or suffixed dates reject as unknown/invalid evidence.
The shared index validates date and nonblank ID/name on every row **before**
applying the temporal cutoff, including rows that look future-dated. Missing
or invalid dates cannot be treated as an empty prior-history match set.

Valid header-only catalogs still establish no match. Valid future-only rows
remain excluded, a row exactly on the cutoff remains excluded, and real leap
days remain usable prior evidence. Existing accepted/reviewed/registry identity
paths and optional `archive_root=None` semantics are unchanged. The semantic
regression matrix runs prediction, configured direct mapping and all three
actual startlist declarations; blocked cases emit neither mapped results nor a
registry. This validation does not assert that any real source archive contains
the synthetic corruptions found in review, or certify every real archive row.
