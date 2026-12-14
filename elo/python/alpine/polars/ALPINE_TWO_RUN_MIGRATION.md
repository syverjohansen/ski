# Ongoing and historical two-run correction

This is the first source unit of the correction, not a completed migration or execution grant. No existing rating, K, rollover, experience, identity, admission or parser policy changes here. `alpine_two_run_migration.py` is separate from the reviewed persisted-engine fingerprint. Existing daily/recap source and accepted files are unchanged.

## Root cause and continuity

The legacy results CSV is classified performance only. Treating its 27 Killington finishers as the full participation/rating field loses terminal and nonqualified athletes. The ordinary updater correctly blocks the expanded parser view before its classified-only replay/promoter. Removing that guard would mix Elo order with official Place and contaminate performance labels. The site currently reads that same classified CSV; displaying all its rows cannot recover omitted observations.

The reviewed existing-primary v4 bundle (manifest `eea8808b808f9d1bb3f333c56034e07287d734017b1b88156f84f4405c18f9fd`) already demonstrates the separation for nine events: 629 observations, 626 eligible transitions, 237 classified performances and 273 identities. The accepted private install is evidence, not production activation or permission to enlarge its exact event/checkpoint/identity authorities. The new source reuses the actual parser and defines a metadata bridge to `alpine_persisted_repair.py`; it does not reimplement Elo.

Confirmed order: finishers by official final order; DNF2/DNS2/DSQ2 next by run-one time; DNQ next by run-one time; DNF1/DSQ1 tied last. DNS1 remains internal, has no Elo and is omitted publicly. DNS2 remains public. One event/experience update; no invented official places or World Cup points.

## Concrete source interfaces

1. `discover_metadata(path, sex, expected_sha256)` streams one accepted CSV through EOF, binds its consumed bytes/type/stability, and retains only event metadata and counts. It accepts BOM, CRLF and quoted multiline records, preserves every repeated accepted row and label, includes all disciplines/Offseason for dependency accounting, and never returns ratings/experience. Native event IDs remain explicitly unresolved, never copied from local Race. Its CLI is `python alpine_two_run_migration.py --history PATH M EXPECTED_SHA`. No real historical scan has run in this source unit.
2. Freeze source-bound native event catalogue before acquisition. `catalogue` rejects conflicting/duplicate local/native mappings. Missing official/native bindings, source identity ambiguities and venue/category discrepancies remain work items. `inspect_source` reparses retained official bytes with the reviewed parser; no networking or canonical ID allocation occurs. `source_receipt` retains source/parser/observation hashes and exact status/eligible/classified counts.
3. `build_inventory` resumes by immutable per-event receipts. It preserves missing events and distinguishes receipt coverage from real raw-source revalidation, canonical/state readiness and complete historical coverage. A filtered tranche cannot claim all history is corrected. The CLI requires the frozen catalogue hash and each resumed receipt hash; it prints metadata only, never starts a builder. Resume files are not identity/replay authority and are revalidated before a future candidate.
4. `observation_export` returns manifest and per-event JSONL bytes without writing them. Manifest schema is `nordicnumbers.alpine-race-observations-manifest/v1`; `inputs` contains null bundle/activation SHA fields. Each event entry binds the source-qualified registry event, safe relative observations filename/bytes/SHA, internal observation count, public count excluding DNS1, and full status counts. Rows retain the existing persisted observation fields. Canonical IDs and all rating authority are null/absent; there is no legacy-rating join. Proposed eventual tracked location: `race_observations/manifest.json` and `race_observations/observations/<sex>-<season>-<race>.jsonl` under this directory. D owns the explicitly pinned/default-closed site consumer; no tracked output is installed by this PR.
5. `candidate_bridge` checks a separately supplied persisted plan covers the entire frozen all-discipline event cohort and uses the existing full-suffix K formula. It outputs required gates and always `execution_authorized:false`. It neither imports nor calls any state/initializer/K/update/builder API. It explicitly reports the existing engine's season/technical format limit. A historical/mixed-discipline or enlarged-identity plan requires a subsequent reviewed engine/authority extension; this bridge does not bypass those limits or the ordinary updater guard.

## Historical coverage and correction plan

Reuse the frozen 2026 and 2025 source audits instead of reacquiring them: 2026 has 44 native technical views with canonical, venue and Olympic alias holds; 2025 has 41 compatible views and three explicit WSC parser incompatibilities. These are source tranches, not accepted corrected history. Earlier retained SL/GS events must be enumerated from the accepted metadata stream before source inspection, with exact source inputs, local/native mapping, category, attempt/parser status, acquisition/raw hashes, unresolved identity counts and holds. No claim that those two seasons cover all retained history is made.

Next bounded operations require a reviewed inventory plan before execution: hash/scan only the accepted metadata inputs, bind every local event to native sources without guessing, reuse retained captures, then acquire bounded missing tranches with resumable receipts. Unknown status, conflicting identity/code, unsupported format, venue mismatch, malformed bytes or unresolved eligible members block rating for the coherent cohort. They do not permit a resolved-only replay. Observation-only display can keep canonical identity and ratings null.

Replay boundaries cannot default to the first omitted row. The unchanged K rule uses full-season entry counts and historical maxima; a participation/count correction may affect earlier events/seasons as well as subsequent events. All disciplines feeding Overall/Speed/Tech and the stream count histories, held Olympic aliases, season rollovers and later returning athletes must be accounted for. A separate, exact reviewed dependency/K-cohort authority must establish the safe checkpoint and complete subsequent event closure. No new formula is selected here. The prior proposal's cumulative-season suffix recomputation versus immutable incremental-batch boundary is an explicit operational-policy subject, not silently resolved by this source unit.

A future ordinary daily adapter must use the released versioned plan/bundle and complete event/identity/checkpoint scope, rather than append expanded rows to legacy chrono. Historical execution then partitions only along independently established coherent dependency boundaries, retaining original prefixes and every accepted raw row. Resource measurements and caps must be reviewed for the actual cohort; the nine-event resource evidence does not certify the full history workload. No bulk replay, cap increase or automatic retry is authorized by these interfaces.

## Before/after and downstream gates

For every isolated candidate: retain immutable accepted-input hashes and raw prefixes; all observations/native keys/statuses are source exact; DNS1 has no transition; all eligible identities have one transition; inactive stream cells and the existing update/rollover/experience rules are preserved; each classified event+canonical key joins exactly one transition and retains official Place/metadata/point-label projection. No DNF/DNS/DSQ/DNQ row becomes a zero-point performance label. Compare labels independently from numerical state.

After separately released numerical execution, require saved arithmetic/state-chain/order/K/count and raw-source/identity proof review plus real consumer compatibility. Promotion must bind observations, state and classified history in one version, with predecessor rollback and source lineage. Site result display consumes observations, current rankings/charts consume accepted state, and training/recap/points consume classified performance. Subsequent forecasts/models require their own correct state/performance inference inputs and invalidated old-fit fingerprints, not relabelled old artifacts. No selection, canonical write, model, publication or activation is included in this PR.


## Operational cutover: accepted-prefix-incremental-batch/v1

The normal updater has an explicitly gated incremental path. The accepted
chronology remains authoritative and byte-identical. The original K formula
computes the new batch's factors from the declared accepted count history plus
that candidate cohort. This is not annual full-batch equivalence and does not
repair historical participation. Speed events retain the legacy classified-only
policy; technical events retain the selected two-run participation ordering.
DNS1 is observed but not rated. Only classified finishers enter chronology.

Initial adoption requires a separately reviewed, exact-hash bootstrap resource,
not a flag to bypass source checks. It binds producer, two accepted chronology
hashes and the complete scheduled cohort. Every rated actor must resolve to an
existing identity and a finite, source-located eight-stream prior. No implicit
newcomer initializer is permitted. A blank accepted scalar needs an exact
actor/stream/row-hash/column rule; an unreviewed blank remains blocked.
`--participation-preflight` reports these source cells and proposed blank rules
without initializing priors or calculating transitions. This does not authorize
those proposals. Raw pages must be retained and source-bound; the classified
results CSV cannot substitute for the full technical field.

The generated promotion inventory is exactly:

- `men_chrono.csv` and `ladies_chrono.csv`;
- `alpine_participation_observations.jsonl`;
- `alpine_participation_transitions.jsonl`;
- `alpine_participation_state.json`.

Both ordinary publishers apply the complete preimage-guarded inventory and
stage these five files in one Git commit. Local apply validates everything
before replacing targets and rolls back all replacements on failure. The
checkpoint binds accepted output hashes, prior checkpoint/generation, producer,
source and identity inputs, event membership, counts and actor states. A later
normal update authenticates it against accepted Git bytes, including no-change
builds; deleted or altered products do not trigger a legacy fallback. Technical
nonfinishers' states persist even when no classified row was appended.

Event membership, native source identity, date, sex, race numbering, full pending
schedule and strict prior cutoff are checked before update. An accepted event
cannot be partially appended under another actor or local race number. The
normal season-close step refuses chronology-only rollover once this checkpoint
is active; a checkpoint-aware rollover must be reviewed before season close.

This source change alone does not issue the real bootstrap, acquire missing
source pages, authorize actor initializers or publish accepted numerical data.
Source acquisition must retain raw final HTML and parsed two-run views even
when a migration guard fails. An exact retained-cache fetcher has no HTTP
fallback. Linked RUN1 documents are not automatically fetched by this new path;
missing required RUN1 evidence remains a closed dependency. Downstream model
features still consume the classified chronology unless separately integrated;
these products do not claim a complete historical participation/model migration.


### Explicit known historical-reference newcomers

A selected metadata resource can represent an existing source-backed actor who
has no primary/checkpoint rating state. This is the original replay_sex policy:
all strictly prior same-sex reference rows must agree on a nonblank Birthday,
latest name/nation must match the existing canonical identity, and age must be
nonnegative. It is not a generic default for unrecognized athletes. The exact
root-reviewed initializer descriptor binds local/native/code/sex, first new
event, complete reference membership, source/seed hashes and canonical metadata.
Only that allowlist may construct Exp0/BASE1300 at numerical execution; a present
primary or checkpoint state takes precedence and cannot be reset.

The reference projection contains metadata only, never B Elo or K count rows.
Its source EOF receipt, actor/row membership, source locators and CSV/manifest
hashes are retained. Read-only preflight may report validated descriptors but
never construct a state. Numerical mode rejects observation-only or unreleased
bootstrap resources. Subsequent checkpoints persist initializer provenance and
nonfinishers' state; an accepted new-event member cannot silently lose its state.

Both normal publishers pass the separately pinned selected-reference manifest
when present. The participation path does not read legacy raw-reference CLI
arguments, and it never uses their rows in K. Five-product apply also verifies
genuine accepted Git revision and history preimages immediately before writes.
A virtual-path observation shim is not part of production execution or apply.
