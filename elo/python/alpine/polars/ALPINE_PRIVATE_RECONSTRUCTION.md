# Private reconstructed Alpine history and paired features

This opt-in tool builds a **descriptive retained-source-order index** from two explicitly pinned male result sources. It never overwrites accepted primary history, recorded ratings or production defaults. Reconstructed reference states are not original recorded WC anchors. Source status, phase and physical intraday order are not recovered, and no ability, calibration, predictive skill or scientific-benefit claim follows from a successful run.

The two stages are deliberately separate:

1. `alpine_private_reconstruction_candidate.py preflight --descriptor ... --descriptor-sha256 ... --output ...` authenticates the two complete input buffers through stable regular no-follow FDs, validates records, builds a complete correspondence/disposition ledger and freezes a qualified compressed plan and source index. It performs no rating arithmetic. The descriptor must explicitly select `PRIVATE_RECONSTRUCTION_PREFLIGHT` with `execution_authorized: true`. Source paths, byte counts, SHA256, cutoff and optional exact-preimage official-status annotation are caller bound. Disabled proposals fail before source reads/output creation.
2. `... construct --descriptor ... --descriptor-sha256 ... --output ...` consumes only the bound plan/index, with explicit construction authority and independently pinned source-review status. It verifies their full integrity, combined compressed64MiB/decoded256MiB limits and output bound before output creation/arithmetic. It never rereads original inputs. External operator authority, runtime isolation, concurrency, one-attempt, CPU/RSS/disk/output supervision remain separate requirements; JSON hashes are correspondence checks, not signatures or permission.

Do not use a CLI example as execution authority. Output directories must be new; a failed attempt has no automatic retry. The intended bounded workflow is isolated/private and requires an exact reviewed source manifest and external operative.

## What is reconstructed

Eight streams share the same versioned private history universe: overall, Downhill, Super G, Giant Slalom, Slalom, Combined, Tech and Speed. The retained primary competitive view defines a **new reconstructed reference**, using the original full comparison kernels. Supplemental results use the original partial fixed-anchor comparison kernels against reference membership and states established strictly before that date, separately per stream. No prior reference member in a supplemental race means no supplemental update.

Base1300, logistic difference400, season shrinkage0.85 and Combined factor0.8 are retained. The K convention deliberately changes to the ratio of **prior-date applied reference entry counts**, capped1..5 with cold5, per stream and private calendar season. The private season rolls May1 and missing-season shrinkage applies once per elapsed season. These eligibility, chronology, K and quarantine conventions do not claim legacy historical-law parity or XC production-consumer equivalence.

Within-date ledger updates use a disclosed retrospective source-local order, not demonstrated wall-clock order. Every TRAIN/query predictor is from the same strictly prior-date private feature contract. Post-event ledger state is not a TRAIN feature. Original labels remain external and immutable, linked by original primary record ordinal; this library does not independently authenticate their values or admit a model fit.

## Preservation and quarantine

Every source occurrence retains its role, ordinal and full logical-row SHA, bound to the original complete source-file SHA. Identical observations retain all locators. Conflicting alternatives are never resolved by choosing a first/better Place. Separate source races and phase/team evidence are retained.

Exact cross-source aliases require complete context/cohort/outcome correspondence plus supplied native/domain and event-semantic agreement. Unqualified native identities and inconsistent per-event MS/Technique variants cannot silently alias. All semantic variants and every source-event counterpart/disposition are retained in metadata. Primary-only reference events are explicitly accounted; lacking a raw counterpart alone is not a reason to discard them.

Ambiguous cohorts, unsupported status/phase/context, contradictory observations and other declared failures cause **whole-event no-update for every actor**, while deterministic calendar shrinkage still applies. Source rows, alternative results, peers, ties and gaps are preserved, without rank shifting or silent cohort intersection. This is a private methodological exclusion, not an adopted correction of official outcomes. Skipping events changes later reference states, membership and K globally; direct quarantine-count annotations are not a transitive dependency or uncertainty certificate. Positive integer Place without reliable status is only a legacy ordering proxy, not an asserted classified finish rank.

## Outputs and consumer

Outputs include eight `pred_*.csv` ledgers, event features, daily states, every original primary competitive occurrence's TRAIN feature row, query features for every pre-cutoff source actor (including explicitly labelled metadata-only initialization), full source-index and event/correspondence metadata, and a manifest written last.

`alpine_private_reconstruction_features.py` requires `mode='private-reconstructed-v1'`, exact manifest/product bindings and cutoff. `training_rows` enforces the caller-specified complete original primary record/ID cohort; `query_rows` requires every requested canonical ID. Both expose exactly eight `ReconstructedPrior_*` columns. No alias/default-for-unknown-ID, inner-join/filter, B-tier response, model-fitting or normal forecast CLI activation is provided. Full model admission deliberately remains HOLD; quarantine does not authorize fitting a smaller cohort.

## Representative end-to-end acceptance

From this directory, run the four `test_alpine_private_*.py` unittest modules in a bounded isolated test environment with NumPy installed. The representative test is `test_real_cli_history_features_e2e_duplicates_quarantine_repeat_peer_preservation`: actual preflight CLI, actual A reconstruction and B replay, real CSV/gzip persistence/reload and the paired feature consumer, twice on identical source bytes. Synthetic authority and CSV inputs are external test boundaries; no transformation, kernel, writer or feature consumer is stubbed. It checks conflicting whole-event quarantine, identical locators, unchanged peers/source fields/order/ties/gaps, metadata-only actor coverage and matching features. Focused invalid cases support this scenario.

This establishes bounded representative **history/features E2E** only. Actual full-data qualification/construction, independent exact-head review and CI are separate states. Fit, prediction, sampling, shared scoring, live publication and empirical quality are unexercised and unapproved by this source tool.
