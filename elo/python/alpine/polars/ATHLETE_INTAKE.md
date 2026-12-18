# Alpine athlete intake in the normal updater

The updater separates identity from starting ratings. A registry link identifies
an athlete; it does not, by itself, authorize an invented rating or biography.
This process applies after the participation checkpoint has been adopted. Initial
adoption still requires the existing reviewed bootstrap.

```mermaid
flowchart TD
    A[Incoming participant] --> B[Existing identity mapper]
    B --> C{Starting state available?}
    C -->|Saved checkpoint state| D[Reuse it]
    C -->|Accepted primary history| E[Original starting-state rules]
    C -->|Reviewed reference bundle| F[Existing reference initializer]
    C -->|Exact registry or reviewed alias link| G[Verify prior historical metadata]
    G --> H[Original reference initializer once]
    B -->|Ambiguous or conflicting| I[Stable review case]
    G -->|Missing or conflicting metadata| I
    D --> J[Normal race update and atomic checkpoint]
    E --> J
    F --> J
    H --> J
```

## What proceeds automatically

- A saved state always takes precedence. It is not reset from a registry row or
  raw historical source.
- An athlete in accepted primary history uses the original starting-state loader
  policy, including annual rollover. Only literal empty rating cells use the
  existing1300 fallback; malformed nonempty values still stop the candidate.
  The source column, row hash and fallback are recorded.
- Existing reviewed reference bundles retain their current validation.
- An exact provider/code/sex/local-ID conjunction from the registry, or a reviewed
  alias, can use prior metadata from the supplied accepted historical CSV.
  Its local ID, name, nationality and available registry birth date must agree.
  The explicit accepted registry note `Birthday YEAR-only Jan1 precision placeholder`
  means a year comparison, not an observed January1 birth date. An unmarked full
  date still requires a full-date match. The original reference policy checks
  retained birth-date consistency and the cutoff.
  It uses BASE1300/Exp0, never ratings or experience from that raw source.

The historical source must be the proper `all_men_scrape.csv` or
`all_ladies_scrape.csv` beside the accepted histories. Its complete bytes must
match the current Git object. The projection consumes the CSV to EOF, checks file
stability, retains selected metadata only, and records raw row hashes/locators.
Only dates strictly before the athlete's first new event are admitted.

The normal CLI already accepts `--men-reference` and `--ladies-reference`; the
participation path now uses those arguments. No extra workflow flag or provider
request is needed. Metadata is scanned only when an exact known identity lacks
both accepted primary history and saved state.

## Durable restart behavior

A newly initialized historical actor gets a hash-bound metadata receipt in the
same atomic checkpoint transaction as the state and result journals. It retains
only the canonical metadata needed for later output rows, with its source and
identity authority. A non-finisher can therefore return later without the raw
source being supplied again. The saved state is reused, and no synthetic finish
or extra K-count entry is created from reference metadata.

Prior checkpoints from the single explicitly named predecessor remain readable
only while the original rating/K/parser source files match their reviewed
hashes. Other producer changes still reject. The next real update records both
producer hashes. A no-op does not migrate or rewrite ratings.

## What still needs review

Identities not resolved by the existing mapper, conflicting IDs/sex/codes, incompatible metadata, missing
prior metadata, and invalid nonempty primary values stop the whole candidate.
There is no fuzzy-name automatic join, ID allocation or fabricated birth date.

Each attempt writes these files under its existing `participation/` artifact:

- `athlete-intake.json`: readiness, chosen source and empty-cell rules.
- `intake-review-queue.json`: unresolved cases keyed as `AL:<sex>:FIS:<native>`.

The stable key lets repeated attempts refer to the same case. This is a per-run
queue in the existing evidence artifact, not a new central issue database. Review
a genuine identity once using the existing registry/alias process. Its accepted
link is reused on later runs. Display-name overrides remain separate.

Use the existing `--participation-preflight` mode for a metadata-only inspection;
it must not construct a state or update ratings. The normal cached-acquisition
option can verify a retained event without contacting the provider again.

## Scope and follow-up

This first implementation covers Alpine participation updates. It does not claim
that every sport's consumer is integrated. Other sports should reuse the same
identity/source/readiness contract through their existing initialization rules.
Keep initial adoption, routine intake and identity review separate. Revisit the
source-size bound if the accepted raw files outgrow128MiB; do not truncate them.
