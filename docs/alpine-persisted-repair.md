# Conditional Alpine persisted repair bundle v1

This tool prepares an isolated replacement for the **complete current 2027
technical suffix**. It never overwrites accepted histories, writes shared aliases,
allocates a legacy numeric ID, selects production data, invokes a model, or runs
from a production workflow. Default invocation only validates input semantics.
Real rating calculations require a separately reviewed, hash-pinned execution
release. Source review/merge is not that release.

## Inputs and authority

`alpine_persisted_repair.py` consumes a separately frozen JSON plan, schema
`nordicnumbers.alpine-persisted-repair-plan/v1`. The caller supplies the exact
plan file SHA256 independently; the plan pins the exact source aggregate SHA256.
Every file reference is `{path, sha256}`. Duplicate JSON keys, duplicate CSV
headers, nonfinite numbers, changed file bytes and missing required fields fail.
`source_code_sha256()` hashes the full seven helper/parser/replay source modules
plus the admission module; this is content binding, not a code-review signature.
The independently approved plan/release is the trust boundary: hashes alone do
not prove who approved a record or when a source became available.

Required plan fields:

| Field | Meaning |
| --- | --- |
| `season` | Exactly 2027 for this version |
| `source_code_sha256` | Exact aggregate returned by the source helper |
| `rating_policy` | `existing_formula_corrected_full_suffix` |
| `generation_provenance` | `accepted_checkpoint_conditional_uncertified` |
| `histories` | M/L immutable primary-history file references |
| `events` | Chronological complete event specs, each with MissingRace `event`, `official_body`, `candidate` references |
| `expected` | Exact events/observations/rating_eligible/classified_performance counts |
| `identity` | Pinned original proposal/profiles, original and updated individual decisions, evidence manifests, expected_supported_bindings |
| `state_admissions` | Explicit reviewed actual prior-state records; never an implied 1300 |
| `state_admission_authority` | Independently reviewed exact approved records and identity-map hash |
| `newcomer_admission` | Optional separately reviewed N1/P1 request/policy/biography/adapter/collision/registry authority; absence does not drop an eligible row |
| `candidate_output_root` | Exact approved isolated output directory |
| `predecessor_bundle_sha256` | Accepted predecessor bundle binding |
| `input_vintage` | Snapshot/as-of labels with availability uncertainty explicit |

The real scope is nine frozen events /629 observations /626 eligible /237
classified, both sexes, local race sequences starting at1. Each source final is
reparsed using the merged strict provenance/status/time/identity parser; the
retained candidate must equal those source observations. Complete
Date/Season/Race/City/Country/discipline and source event identities are checked;
there is no date-only or local-counter-to-FIS-ID inference. The small unit-test
plan deliberately uses a fictional two-event field instead of real repair data.

The identity importer admits only individual support dispositions from the
updated E-ALPINE-IDENTITY-02 decisions, preserving the earlier36 decisions
unchanged. The reviewed real set is38 IDs covering56 formerly unresolved rows.
It independently compares name/code/sex/nation/full-DOB/year/precision against
retained official biography bytes, not just the proposal digest. Both original
and follow-up evidence manifests are verified. Existing IDs, DOB conflicts,
year-only precision and nation changes remain evidence; none rewrites accepted
metadata. The original candidate's prior resolved bindings stay separately
bound to that reviewed input. Any unresolved eligible row rejects the whole
build, before the rating helper. DNS1 remains observation-only.

An archive identity does **not** provide prior ratings. Generic state admission
requires an actual dated prior rating event, explicit eight numeric finite
ratings, integer experience, source-row evidence, and independently reviewed
policy/decision records. It does not manufacture an event from a reference
performance date. The25 archive-only IDs remain blocked until their particular
prior/init authority and consumer representation are reviewed; the23 passing
reference-domain checks and two DOB conflicts do not auto-initialize here.

### Sole newcomer policy seam

N1/P1 uses the externally supplied root decision, not an approval flag in a
manifest. For the reviewed real policy this is Nikolina, FIS AL/L profile245736,
code715185, proposed persistent namespace `registered_fis_alpine_token_v1`,
`fis-l-245736`, first repaired eligible FIS131579 on2026-11-14. The request,
policy review, exact persisted/consumer adapter review, retained biography,
effective final body and all scope fields must agree. The policy and prior
vector both require exact int/float types, eight finite1300 values and integer
experience0; bool/string/nonfinite authority values reject. This new policy is
not an existing reference-loader default or blanket archive initializer.

The cold checkpoint state has `last_event:null`, a full
`admission_effective_event`, `admission_receipt_sha256` (root policy file hash)
and `admission_provenance:declared_cold_start_not_recovered_prior`. It invents no
prior event/date or career experience. Its first transition must exactly match
that effective event; after it, ordinary dated state chaining applies. Earlier
inference cannot hydrate this state as historically available.

Before candidate admission the writer holds an exclusive reservation lock,
revalidates the five pinned current catalog/alias inputs and current registry,
checks in-flight source/canonical reservations and writes a pending reservation
in the **isolated candidate ledger**. The complete eight-stream state is already
validated before reservation. Success commits that candidate entry; ordinary
failure removes this attempt's pending entry and preserves the failed attempt
receipt. A crashed pending entry blocks a later job until reviewed reconciliation;
there is no forced takeover. This is scoped to the plan's authoritative current
registry inputs and shared candidate reservation directory, not a claim of global
novelty or a production registration. All cooperating admissions must use that
same reviewed ledger/lock. No real reservation/adoption is performed by tests.

## Checkpoint and rating calculation

All Season2027 rows are excluded from checkpoint and historical K counts.
Latest pre2027 accepted states are conditional inputs. A latest2026 Offseason
representation is discounted from stored Pelo exactly once (`.85*Pelo+.15*1300`);
older/latest ordinary rows use stored Elo. Missing/nonfinite stream values reject
instead of silently filling. Source row/line/hash, rollover receipt, experience
and per-stream update references are retained. This does not certify how the
accepted historical ratings or global-season maxima were generated.

The unchanged `calculate_k_factors` computes each stream from accepted pre2027
season counts plus the **complete corrected eligible suffix**. DNS1 is absent
from the denominator. Historical aliases/duplicates remain unchanged. Full-suffix
maxima are retrospective and not prefix-causal. Each event updates Overall,
Technical and its GS/SL stream through `update_ordered_ratings`; all other five
streams carry unchanged. Eligible terminal results increment experience and
persist post-state. Official place never substitutes for EloOrder.

Classified outputs join by source event **and sex-scoped canonical athlete**.
Original237 official places, Points cells (including valid zero), metadata and
performance slots are preserved. Only the eight pre/post rating columns and
experience change in their compatibility suffix. Terminal/DNQ/DNS records never
become Point targets or performance-history slots. Every complete pre2027 CSV
record and original header is copied byte-for-byte; there is no global replay,
Olympic cleanup, DOB repair or new K policy.

## Output contract

The candidate directory is content-addressed from plan/code. Files are written
under a private staging directory, flushed/fsynced, semantically validated and
renamed atomically. Existing versions and attempt ledgers cannot be overwritten.
A failed attempt retains its ledger and does not expose a candidate subset.
An output budget of100MiB is checked before commit. Final-head source tests use
only synthetic vectors/fields; no actual nine-event ratings are generated.

`manifest.json`, schema `nordicnumbers.alpine-repair-bundle/v1`, contains
`bundle_id`, predecessor/plan/source/history hashes, provenance and `files`.
Each file entry has relative `path`, exact byte `sha256`, and `rows` where
applicable. Paths cannot traverse out of the bundle or alias via symlinks.
`checkpoint_sha256`, `identity_map_sha256`, `event_registry_sha256` and
`K_receipt_sha256` are **file-byte hashes**, including the emitted newline.
Per-row state/observation/transition hashes are SHA256 of canonical UTF-8 JSON
(sort_keys, compact separators, ensure_ascii=False, allow_nan=False), excluding
only their own hash field. `publication_ready` and `production_selection` are
false. They are not release toggles.

| Logical file key | Physical file / contents |
| --- | --- |
| `observations` | observations.jsonl; every source status/timing/eligibility row; official_place int/null |
| `checkpoint` | checkpoint.jsonl; eight-stream initial states, receipts, last_event or explicitly reviewed cold variant |
| `rating_transitions` | rating-transitions.jsonl; eight finite pre/post values, active K, experience, predecessor and full post_state, observation link |
| `latest_rating_state` | latest-rating-state.jsonl; complete final state, including terminal updates and untouched athletes |
| `classified_performance` | classified-performance.jsonl; authoritative event fields, exact original legacy_row, corrected pre/post ratings, transition/observation links |
| `event_registry` | event-registry.jsonl; full event fields, source URL/body/parser hashes |
| `identity_map` | identity-map.jsonl; reviewed scoped bindings and retained metadata conditions |
| `K_receipt` | K-receipt.json; per-sex/stream factors and full-suffix count/input receipts |
| `men_classified_history`, `ladies_classified_history` | CSV compatibility views: raw accepted prefix + classified-only corrected suffix |
| `attempt` | attempt.json; complete event list, input/output hashes, timing, terminal status/error |

Every event row carries `event_id=FIS:AL:race:<raceid>:final:<sex>`,
`source_namespace`, `source_event_id`, `stage`, `sex`, `date`, `season`, `race`,
`discipline`. Canonical/source IDs remain strings in JSON. State hash chains use
the complete predecessor state, not a prior transition hash. `post_state` and
`post_state_sha256` expose the exact next state to the independently reviewed
consumer. An archive binding never supplies that state by itself.

`validate_bundle` verifies bytes, row hashes, event/identity/source bindings,
complete eligible transitions, state chains, inactive streams/K receipts,
classified labels/joins/compatibility fields, unchanged prefix hashes, final
state and a completed bound attempt ledger. This is a source integrity and
semantic check; an independent arithmetic review of the actual candidate is
still required. `select_candidate_bundle` requires an externally pinned
post-build arithmetic/consumer review receipt and predecessor-index hash under
an exclusive lock. It selects only an isolated candidate index, not production.
Rollback selects the complete reviewed predecessor bundle; never subtract Elo
deltas or mix old/new site/model inputs.

## Review and bounded execution

First freeze/review source, exact39 identity decisions, N1/P1 adapter, all prior
state/init authorizations and the real plan. Source merge does not authorize a
rating job. Default validation (no rating update/output) is:

```sh
python alpine_persisted_repair.py --plan /owned/inputs/plan.json --plan-sha256 <reviewed-plan-sha256> --output-root /owned/candidates
```

Only after a separately reviewed root execution receipt binds phase
`isolated_rating_candidate`, plan SHA, source SHA and execution release may the
same command add `--execution-release /owned/release.json
--execution-release-sha256 <independently-reviewed-release-sha256>`.
No such real job was run while implementing this source. Proposed budget remains
one single-thread rating job,600seconds, monitored1GiB RSS,100MiB new artifacts
and2GiB free-space reserve; fits/draws0. A job launcher must enforce/record the
wall/RSS/free-space budgets before release (runtime is unmeasured); the builder
enforces output isolation/size and does not start background jobs. The real
workload is9 events/626 eligible/27 stream-event updates, not a whole history
rebuild. Publication, model refits and live bundle activation require separate
review/release after candidate arithmetic/consumer checks.


## Reviewed archive-reference initialization extension

`archive_initialization` is a separate optional plan authority, implemented in
`alpine_archive_init.py`. It does not use the Nikolina namespace/cold-start policy.
Its real root decision is the exact25-record R1/R2/R3/R4 policy
`9253859da66d87ce588be9bdfb44247b4e6578fe5ae55e9b14735fa0f5922f5f`.
The spec pins `policy`, `proposals`, `decisions`, `evidence`, `source_evidence`,
`evidence_manifest`, `policy_review`, `profiles`, `references` by sex, exact
`authority_as_of` (root issue label), `expected_records`, and `expected_cases`.
Reference inputs support either pinned read-only CSV paths or pinned Git objects;
Git streaming avoids materializing/copying full archives. Root/proposal/E-record
hashes use their original ASCII-escaped canonical JSON convention; raw CSV rows,
rowsets and bundle states retain the UTF-8 canonical convention. Neither is
silently retagged as the other.

The loader independently hashes the full raw catalogs, retains selected raw
reference dictionaries and verifies strict-earlier date membership, every raw
row/seed hash, birthday-group counts, canonical seed name/nation, actual retained
compressed/uncompressed biography bytes and all official biography fields.
Birthday calendar projection is explicit; the raw strings/rows stay unchanged.
R1 requires the exact23 individually approved reference-domain cases. R2 is only
L5945's exact three official-DOB2006-11-15 rows, while all seven raw rows remain
evidence. R3 is only L6226's explicit official-DOB2007-06-26 metadata exception,
with zero matching accepted-reference birthdays and all six conflicting rows
preserved. The initializer never copies reference experience, Birthday/Age or
nation into performance data. Any primary identity, unlisted key, changed role,
as-of, source binding, event/body, DOB subset or policy vector fails closed.

The distinct state has `admission_kind:reviewed_archive_reference_init`,
`admission_provenance:declared_reference_initialization_not_recovered_prior`,
`last_event:null`, exact `admission_effective_event`, per-record root/proposal/E
hashes, root policy byte hash and full `archive_reference_authority` descriptor.
The eight provided numeric1300 values and integer scope experience0 come from
the root authority, not an observed prior or a loader default. First transition
must equal the approved own effective event. All admission/source evidence stays
identical through subsequent transitions. No reference performance date becomes
a rating-event date; earlier inference cannot use the null-predecessor state.

Dry `prepare_inputs` validates descriptors and coverage but never materializes
archive states. Only released execution passes `initialize_archive_states=True`.
The writer emits exact byte copies `archive_init_policy`,
`archive_init_proposals`, `archive_init_decisions`, `archive_init_evidence`, plus
`archive_init_metadata` JSON (`schema_version` and `records`). Consumers must
independently verify that authority chain and recompute raw rowset/subset hashes
against externally supplied, pinned reference sources. Producer-generated hash
strings alone are insufficient. The existing observed checkpoint calculation is
unchanged; this extension supplies no missing-stream1300 fallback.

Read-only real-input preflight of all626 eligible rows found273 canonical
sex/ID keys:247 with pre2027 primary rows,25 archive policies and one newcomer
policy. No other first2027-only primary identity was found. Separately,225 of
those247 prior rows fail PR166's strict required-stream-field check (535 event
rows); only22/56 rows currently pass it. This is a representation restriction
relative to the legacy loader's explicit blank-to-BASE rule, not proof of lost
rating history. The evidence is routed to a separate stream-checkpoint review;
this source leaves that gate unchanged and must not run the real job yet.


## Reviewed mixed-cell checkpoint and exact repair-field scope

The optional `stream_checkpoint` plan spec is separately bound to root policy
`17f22aabfe3f1c05a3432bfe3fbd21d822783450786fd46d71c943c75f59f06c`.
It pins `policy`, `evidence`, `proposal`, `source_pins`, `evidence_manifest`,
`policy_review`, `authority_as_of`, and expected identity/cell/branch counts.
`alpine_stream_checkpoint.py` independently rederives the selected prefix row,
required source column, every raw cell, earlier finite values in both stream
columns, participation and actual last accepted stream update. Duplicate latest
orders, missing/malformed/nonfinite fields, earlier-finite-but-latest-blank and
blank cells with stream participation reject. No forward-fill, floor or generic
BASE default is introduced.

The exact247 identities have1976 audited cells:1112 retain their stored finite
scalar and864 are explicitly `declared_legacy_blank_BASE` inputs under the
existing source rule. They are not all observed stream ratings. Each blank must
still have no earlier finite value in either stream column and no accepted
prefix participation. Source file/row/cell/root-record hashes and raw values
remain bound. The233 selected2026 Offseason rows use Pelo*.85+1300*.15 once;
14 older rows use stored Elo directly, without a new multi-year discount. The
numeric materializer is separate from metadata validation. Its immutable cell
receipt says which transform was applied once and whether its input was finite
accepted evidence or a declared BASE. Actual prefix stream updates remain actual
row descriptors or null, never a fictitious BASE event.

The new checkpoint representation is `reviewed_stream_cells/v1`, with
`stream_checkpoint_policy_sha256`, `stream_checkpoint_record_sha256`,
`stream_checkpoint_metadata` and `stream_cell_provenance`. It retains source
experience and row evidence and never claims causal historical generation.
The bundle emits exact `stream_checkpoint_policy`, `stream_checkpoint_proposal`,
`stream_checkpoint_evidence` bytes and `stream_checkpoint_metadata` JSON.

The separate `checkpoint_scope_policy` binds root decision
`1ce54c718899d875db67fb30b6d9557e36cd93d76f79746cef5d970c75ef1895`.
The producer rederives **every** eligible canonical event member, requires626
rows/273 sex-scoped keys, and checks exact equality to247 observed checkpoint
keys +25 distinct archive initializers +the sole newcomer. Unresolved athletes,
missing/extra/category-overlapping keys or altered authorities block. Only those
247 observed checkpoint identities are generated in this scoped path. Every
pre2027 CSV byte, including unrelated IDs, remains unchanged. Unlisted legacy
checkpoint calls retain their prior strict behavior.

`state_coverage`, schema `nordicnumbers.alpine-checkpoint-coverage/v1`, is present
in both manifest and an independently hashed file. It binds covered keys,
eligible-event field/key hashes, root scope policy and category counts. It states
`full_historical_pool_coverage:false` and requires future uncovered identities to
fail with no fallback. This is complete coverage of the reviewed repair field,
not a declaration of all historical/future forecast state coverage.

Default preparation validates stream descriptors/scope without creating mixed
checkpoint vectors; released execution explicitly opts into materialization.
Current real metadata proof rechecked all629 observations,626 eligible rows and
all1976 cells with an error sentinel on the numeric materializer. No real vectors,
archive/newcomer state, Elo update or bundle was created. Producer/consumer
personal source review, coherent source integration, current input/authority
receipts and a new resource-bound execution release still precede any real job.

Saved-bundle validation reconstructs the complete mixed-cell descriptor from the
actual pinned policy/evidence records and root-approved raw prefix record before
materializing it. Exact typed source/origin/raw/column/transform/update proof and
top-level metadata must match; membership in the bundle's own metadata and a
copied policy-record hash do not provide authority. A declared blank BASE cannot
be retagged as observed1300 even when all internal hashes and numeric ratings
remain consistent. Root/athlete/source/experience bindings are checked separately
from the candidate's self-consistency.

Archive reference validation hashes the exact single stream consumed by the CSV
parser (FILE and immutable Git inputs), verifies parser EOF and the byte digest
before returning metadata, and retains only selected rows. A replacement between
separate opens cannot supply unhashed rows; there is no second parse open. The
hashing wrapper does not own the Git pipe, whose process exit is checked normally.
