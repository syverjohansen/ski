# Scoped checkpoint source selection

The isolated Alpine repair builder accepts an explicit `checkpoint_selection`
plan member containing `{ "path": "root-selection-policy.json", "sha256": "..." }`.
The implementation pins the reviewed root authority file to
`fa19f481548b2e77eabe375791391e96c1ea80fa93bf3b39846a1f4f13e4b8e7`.
The existing root17f mixed-stream scope requires this member. Ordinary unscoped
checkpoint callers retain their prior rules.

The pure `alpine_checkpoint_selection.select_sources` pass runs immediately after
verified history ingestion, before admission initialization or state transforms.
It scans the complete strictly pre2027 scoped prefix, with a bound supplied by
that authority, retaining compact order signatures and unique final records.
It rejects every final-order multiplicity, including identical rows. Earlier
multiplicity is allowed only for the exact 155 reviewed source pairs: sex/ID,
order, physical lines, raw/full-row hashes, all non-Event fields, exact literal
Event values and unique ultimate checkpoint binding must match. Unlisted or
substantively changed earlier ties reject. This grants no global Event alias,
row deletion, deduplication, or change to K inputs.

Each stream's source is the maximum `(Date, int(Season), int(Race), physical line)`
under the existing participation predicate, excluding Offseason. No participation
produces null. LAST means physical line rather than a preferred Event label.
References must match the existing root17f identity and cell evidence. The
materializer consumes the verified selection and rechecks its row/stream
references against independently validated stream descriptors.

Default no-release invocation still performs no rating calculations and creates
no candidate output; it now returns `checkpoint_selection_proof` when enabled.
Selection failures carry structured `checkpoint_selection_diagnostics` in CLI
error output. No real invocation or retry is authorized by this source change.
Both previous real releases remain consumed.

Saved candidates add only manifest members, preserving checkpoint state shape:

- `checkpoint_selection_policy`: exact root authority bytes.
- `checkpoint_selection_<dependency>`: pinned scope/stream authority, tie evidence,
  complete reference diagnostic, evidence manifest and personal review bytes.
- `checkpoint_selection_proof`: metadata-only chosen sources and stream references.

Saved validation loads the independently pinned authority, parses the actual
compatibility CSVs through one EOF-checked digesting stream, rederives the whole
scoped selection, and compares the saved proof. It does not trust copied proof
hashes alone. Original primary history hashes remain distinct from compatibility
CSV hashes; prefix bytes are verified against the externally selected bundle's
prefix receipt. Existing consumer validation independently binds original pinned
histories and root17f references. The new authority/proof members need fresh
root/E adapter and plan bindings; current consumer convention parity alone is
not approval of this new source or a real candidate.

Tests use only invented histories and temporary authority pins patched in the
test module, never a production CLI trust override. They include an independent
max-order/line oracle, final and unknown earlier duplicates, field/line/raw hash
mutations, missing/wrong-sex/cutoff inputs, authority changes, unsorted encounter
order, null streams, no-math preflight sentinels and actual tiny fictional
writer/saved-validator parity. No accepted CSV, state, identity registry, rating
stream, model or active index is modified by the tests.
