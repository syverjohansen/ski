# Alpine two-run observations and separate Elo ordering

Technical finals now have three explicit views. They are observation/schema
candidates, not a release of repaired ratings or a new DNF point-target policy.

* `observations`: all officially listed finishers and supported stage/status
  groups, with source FIS identities, official place (blank when unclassified),
  Run1/Run2/total time strings, stage statuses and eligibility flags.
* `rating_inputs`: run2 finishers in official final order/ties; run2 DNF/DNS/DSQ
  ordered by completed Run1 time/ties; DNQ by completed Run1 time/ties; run1
  DNF/DSQ in one bottom tie. `elo_order` is only a rating comparison input.
  Run1 DNS is retained in observations and excluded from this view.
* `classified_performance`: the exact existing classified result projection,
  with official numeric `place` and the same identity cells. Never substitute
  `elo_order` for `place`, `Place`, `Points`, target labels or history slots.

`alpine_two_run_results.py` reuses the existing strict final event identity and
scoped Official Results/header checks. Status headings must belong to that same
section and match explicit supported run/status labels. Duplicate FIS page IDs
or FIS codes reject. Every result/terminal `.table-row` must have one complete
HTTPS FIS Alpine competitor link before the classified projection runs; missing,
malformed, duplicate-ID or foreign-sector links reject the entire event. Changed
row tags cannot silently remove athletes. Only the structurally distinct
five-column Sanctions table is excluded from results; malformed sanctions schema
also rejects. Failed observation acquisition retains the raw body and a
`blocked_source_observation` receipt without emitting that event's result/views.
Unknown labels, contradictory stage cells, malformed times,
missing required completed Run1 times and conflicting final totals reject.
No ordering comes from bibs, athlete names or source row position. Equal
comparison keys tie even if their source rows appear in a different order.

Most current finals contain the required Run1 times even on unclassified rows.
If a required time is absent, `parse_two_run_results` fails closed unless given
`run1_pdf` bytes and their exact `run1_source_url`. The parser requires the one
Results 1st run document linked by the already validated final page, same sex
and codex, and matching PDF date/discipline/codex/RESULTS RUN1 headers. It compares
all completed Run1 identities/times with the final observation contract and
rejects coverage/time contradictions. It never accepts a startlist or first-run
page as final-event proof. PDF parsing requires the declared pypdf dependency.
No guessed run URL or timing inferred from run1 rank/bib is used.

Acquisition keeps the old `results.csv` classified projection and writes the
separate views under `two-run/`. If the Elo-eligible field expands, its report
requires a rating/performance view migration. `alpine_results_update.py` writes
a blocked report and stops before identity, legacy replay and promotion. This
prevents a source merge from silently continuing finishers-only ratings or
feeding unclassified rows into old model/recap targets. Existing accepted races
are not replaced by the gap updater; historical observation repair stays in an
isolated candidate. No candidate is automatically applied.

`update_ordered_ratings` is an explicit rating-only helper for tests and a future
persisted-state adapter. It requires resolved canonical athlete IDs, uses only
`elo_order`, and excludes DNS1. No real history rebuild is invoked here.

## Observation schema

The schema marker is `nordicnumbers.alpine-two-run-observations/v1`.
`official_place` is a positive integer only for FINISHED, otherwise an empty
string; `result_status` is FINISHED, DNF2, DNS2, DSQ2, DNQ, DNF1, DSQ1 or DNS1.
`run1_status`/`run2_status` state completed, terminal, not-qualified or not-reached
stages explicitly. Time fields retain source strings (`ss.hh`/`m:ss.hh`) and
remain empty when no time is established. `elo_order` is a positive integer
only for eligible rows, otherwise empty; `elo_group` is 1–4 or empty.
`elo_eligible` and `placing_points_eligible` are booleans, not status guesses.
FIS code, competitor page ID, name and nation remain source evidence; a future
rating-state consumer must resolve and retain the distinct canonical ID.

Acquisition binds all views to the full event metadata, validated final URL,
body SHA256 and captured raw body. This is content provenance, not a trusted
pre-race availability or historical rating-generation certification.

## Consumer trace and minimum coherent follow-up

At reviewed blog `337265dd77d4f16446bc740df03f69df7e66eea2`:

* Alpine [race-picks-simulation.R](https://github.com/syverjohansen/blog/blob/337265dd77d4f16446bc740df03f69df7e66eea2/content/post/alpine/drafts/race-picks-simulation.R#L265):265–272 filters Place!=0, while :324–342 uses
  Points if present or derives them from Place. :544–599 fits Points directly.
* Alpine [race-recap2.R](https://github.com/syverjohansen/blog/blob/337265dd77d4f16446bc740df03f69df7e66eea2/content/post/alpine/drafts/race-recap2.R#L341):341–356 has no shared status eligibility guard;
  :485–495 maps NA placing to zero; :708–728 can include terminal rows in history.

Therefore blank/zero Place is not a safe migration for all consumers. This PR
preserves the classified performance projection and introduces no zero-DNF GAM
label, no synthetic official place and no broader performance-history slots.

Before removing the promotion gate, a coordinated source change must:

1. Resolve remaining observation identities through reviewed existing identity
   workflows, preserving ambiguous/unseen cases; no new aliases are invented.
2. Persist a versioned rating-state/history view with canonical IDs, source event
   identity, eligibility and EloOrder. DNS1 cannot change Elo, K entry counts or
   rating experience. Stream-specific updates and season-boundary seeds must be
   audited with the expanded field; do not silently choose a different K policy.
3. Provide all daily GAM/lag/history and recap/points consumers an explicitly
   classified performance projection. Require identical classified event/athlete
   keys, official Place/Points and performance-history slots across migration.
   Separate source-policy review is required to adopt any nonfinisher target.
4. Display official rank/status and run times separately from EloOrder. Terminal
   rows must not appear as officially ranked or as point-winning from EloOrder.
5. Review exact current-season replay dependencies and resulting candidate
   ratings in isolation before release. The nine-race observation candidate
   computes no ratings and does not authorize that replay.

This work is independent of the unpublished 369 Olympic alias cleanup and the
retroactive global-K policy question. Existing rating-generation provenance is
not certified by this parser or by unchanged retained cells.
