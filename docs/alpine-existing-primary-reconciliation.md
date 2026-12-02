# Existing-primary Alpine reconciliation

This source implements the externally adopted, closed Nikolina reconciliation
contract. It does not activate a bundle or authorize a new rating run. The old
75217 candidate remains held. There are no raw captures, accepted histories,
rating outputs, or production configuration changes in this patch.

The root adoption is SHA256
`b4895ba9ae0dc54634ce18516f9a054603b46d14a1d9cb21abbf1ef42615b5cc`.
It binds the exact R/S/C/T/M tuple reviewed in
`E-ALPINE-NIK-FINAL-CONTRACT-01`. The implementation policy R is distinct from
the earlier planning decision f766. The exact adoption, contract, finite control
inventory, seven-role map, and semantic declaration are embedded as data in
`alpine_reconciliation_constants.py`; every embedded byte string is checked
against its fingerprint before use. Evidence scripts are never executed.

## Input and saved-proof boundary

A replacement plan must explicitly provide `identity_reconciliation` with two
closed maps:

* `witnesses`: the exact 24 roles in witness transport 66689;
* `controls`: the finite external control roles in the adopted inventory.

Each locator is an absolute regular `FILE`, or a local `Git` repository/full
commit/blob path descriptor. Paths in authority JSON are provenance, not files
to follow. Git replacement objects and lazy fetching are disabled. There is no
URL downloader, arbitrary import, or production trust-pin override.

Controls are read once into owned byte snapshots and checked before parsing.
Raw bodies are bounded, single-member gzip where declared; compressed and
decoded lengths and digests must match. The two original catalogs are streamed
through the CSV parser and hashed through EOF; only subject metadata needed for
the proof is retained. UTF-8, exact headers, raw rows, physical lines, full DOB
precision, source profile/code/sex, dated result bridges, and positive official
placing are checked against the adopted semantic declaration. The declaration
is a source-fingerprinted control, not a 25th witness.

The contract limits remain 64 MiB stored witnesses, 72 MiB decoded witnesses,
32 MiB controls, and 120 seconds per proof verification. These are fail-closed
limits, not a claim that the complete real replacement job has been measured.

The saved bundle carries the seven logical reconciliation members plus the
existing expanded stream, scope, and selector members. Saved validation repeats
the independent raw proof. Runtime locators may be passed to `validate_bundle`
as `reconciliation_inputs`, or supplied in
`NORDIC_ALPINE_RECONCILIATION_WITNESSES` and
`NORDIC_ALPINE_RECONCILIATION_CONTROLS`. Bundled control roles are resolved from
exact member bytes; a redundant external role must independently match. The
witness-index member binds 66689; the original B evidence manifest remains a
separate pinned witness. No extra capture or CSV copies enter the bundle.

## Identity and checkpoint behavior

For this exact replacement scope, FIS:AL/L profile 245736, code 715185 binds to
existing canonical 4180. The importer preserves historical name, DOB, nation,
and experience metadata. It does not rewrite a catalog, create an alias, recover
a prior from biography data, or allocate a new ID. Reconciliation forbids the
old N1 newcomer/token branch and requires both expanded stream and selector
authorities. Unreconciled legacy paths retain their existing behavior.

The expanded scope is 248 primary checkpoints plus 25 separately reviewed
archive initializers, with no newcomer checkpoint. Source selection remains
mandatory. The selected 4180 row is an actual dated primary checkpoint: four
finite source Elo cells use the existing direct branch, and four explicitly
proved empty streams use the existing declared BASE rule. The hash-only
extension does not borrow values or fabricate an earlier event. All original
247 evidence records remain byte-bound to their prior authority.

The ordinary checkpoint shape, all numerical K/update/discount functions,
archive-25 initialization policy, and E38 importer are preserved. Source
fingerprinting now includes the three reconciliation modules, so any later
execution plan, adapter authority, recovery inventory, and release must bind
all 15 runtime files. A prior runtime aggregate is insufficient.

## Verification

The tests build a fully fictional eight-identity corpus and a tiny saved bundle
using the actual writer, with test-local trust constants. They cover consumed
snapshot changes, EOF and tail drift, gzip and size limits, malformed roles and
authorities, wrong profile/date/place/code/DOB evidence, missing saved proofs,
legacy fallback, conflicting external controls, and rehashed provenance retags.
They also keep metadata preparation behind materializer/K error sentinels.

No real 4180 history scan, checkpoint vector, initialization, rating replay,
selection API, model fit, or publication is part of these tests or this source
integration. A real replacement requires a separately reviewed current plan,
resource bounds, source/consumer compatibility, and a fresh root execution
release; old execution releases remain consumed.
