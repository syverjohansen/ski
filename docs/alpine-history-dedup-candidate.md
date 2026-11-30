# Alpine Olympic alias candidate

Use this offline tool to reproduce the reviewed, deletion-only candidate for 369
Olympic alias pairs in the two primary Alpine chronologies. It does **not**
produce certified repaired ratings, run automatically in daily jobs, or publish
data. The SJ proposal scaffold is separate and is not included here.

## Inputs and selection

The [explicit mapping](evidence/alpine-olympic-alias-map-20261130.json) pins the
exact accepted input bytes at ski revision
`a42b30e8d8d07fcd71d97bf00fb11825999ade98`. A different input hash requires a
separate reviewed mapping; do not update hashes just to make a run pass.

The eight event bindings join official FIS URLs from the pinned championship
schedule to chronology sex, season, date, discipline, venue and local Race.
Schedule and chronology Race counters differ for men's Downhill and all four
women's events; the mapping records both. `Milano-Cortina` in the schedule does
not replace the existing Bormio/Cortina chronology venue. These bindings support
the reviewed alias comparison; they are not a fresh verification of official
historical finishing places.

Within a mapped event and canonical athlete ID, a pair must contain exactly one
`Olympic Games` record and one `Olympic Winter Games` record. The latter is the
explicitly selected existing record. Every source column is compared, including
all sixteen Elo/Pelo columns and blanks. The only additional permitted difference
is the exact `Franjo Von Allmen`/`Franjo von Allmen` pair for stable ID 5674 in the
mapped men's Downhill. No row-order choice, name similarity, numeric tolerance,
or generic event-label normalization chooses a survivor.

A third observation, contradictory field, undeclared name/label, event-shape
mismatch, changed input hash or unexpected pair count blocks the complete
candidate. Separate same-day races remain separate. Unmapped observations and
all retained record bytes/order are preserved.

## Manual candidate-only invocation

Run from the ski repository with Python 3.12; no extra packages are required.
The pinned revision must be available locally. Use a new temporary directory
outside accepted inputs and never point output at an accepted data path:

```bash
task_root=$(mktemp -d "${TMPDIR:-/tmp}/alpine-alias-candidate.XXXXXX")
git show a42b30e8d8d07fcd71d97bf00fb11825999ade98:elo/python/alpine/polars/excel365/men_chrono.csv > "$task_root/men-input.csv"
git show a42b30e8d8d07fcd71d97bf00fb11825999ade98:elo/python/alpine/polars/excel365/ladies_chrono.csv > "$task_root/ladies-input.csv"
python3 elo/python/alpine/polars/alpine_history_dedup_candidate.py \
  --men-history "$task_root/men-input.csv" \
  --ladies-history "$task_root/ladies-input.csv" \
  --mapping docs/evidence/alpine-olympic-alias-map-20261130.json \
  --output "$task_root/candidate"
```

Inspect the seven output files: `M_chrono.csv`, `L_chrono.csv`, two decision
JSON files, two CSV diffs and `receipt.json`. The receipt records input/mapping/
candidate hashes, pair coverage, 187 men's plus 182 women's removals, zero edits
to retained records and zero rating-cell edits. Decisions identify original
keep/drop line spans, record hashes, compared columns and permitted differences.
The output directory must not already exist. All inputs pass before candidate
files are staged, and inputs are rehashed before the directory is installed.

Repeating the command with the same inputs/map and a different new output path
reproduces every output byte. Expected hashes and the independent review scope
are retained in the [candidate proof](evidence/alpine-olympic-candidate-proof-20261130.json).
No copy-back, promotion or production cleanup command is provided. On failure,
retain the error/input hashes for review rather than relaxing the checks.

## Rating and publication gate

**Do not install these chronology files as repaired rating history.** Deleting a
duplicate observation while retaining Elo cells does not establish that ratings
or model inputs are unchanged or correct.

The [dependency receipt](evidence/alpine-olympic-rating-dependencies-20261130.json)
pins the legacy K code and bounded projections. `elo.py` calculates a maximum
season-entry count across the full input before its season loop, then applies
`max(1, min(5, global_max_entries / season_entries))`. Removing the declared
aliases changes that global maximum in several streams. Under that pinned rule,
conditional dependencies reach men's GS/Tech and women's Slalom in 1968, women's
Downhill in the 1972 season, overall in 1976, and Speed in 1984. These are
hypothetical rerun dependencies, **not** proof that accepted historical ratings
were generated using today's maxima. Accepted generation provenance remains
unresolved. Incremental 2027 K staying at its cap of 5 does not certify unchanged
starting states.

Only the two primary chronologies have validated deletion candidates here.
Raw scrape/rating-stream label filtering was a count-only projection, not a
validated semantic repair of those files. The bounded previous-points feature
replica also changes retained inputs; it reproduces the existing same-date row
ordering, not a new causal feature policy. Python parity checks did not fit GAMs,
run R, replay ratings or evaluate forecast quality.

Before publication, separately review coherent raw/stream candidates, establish
rating-generation provenance or explicitly declare it missing, and resolve the
rating/input policy with model research and independent evaluation. Choose
checkpoints only after that decision; the receipt's ranges are conditional on
the pinned legacy rule. Raw scrape history ends in March 2026, while accepted
incremental 2027 and downstream products extend through November 29. A reviewed
replay must account for that continuation, carryovers and derived features.
This source integration authorizes none of those operations.

## Regression checks

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s elo/python/alpine/polars -p 'test_alpine_history_dedup_candidate.py' -v
```

Tests cover explicit aliases and the ID 5674 spelling pair in either order,
conflicts in every rating column, metadata/place/name conflicts, third rows,
repeated canonical labels, legitimate doubleheaders, unrelated labels,
reproducibility, changed hashes and existing-output rejection. The existing
Alpine offline CI discovers these synthetic tests; it does not invoke cleanup
against accepted histories.
