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
