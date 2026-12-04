# Six source-scoped identity proposals (disabled)

This change adds exact proposal data and a pure, unwired selector. It does not
change the resolver, automatic promoter, history loader, workflow, R model,
publication gate, aliases, or current fantasy picks. No caller imports it.
The returned phase is `source_identity_proposal`; every runtime permission is
false and every readiness value is null. The registry's byte digest is fixed
in source and cannot be replaced by a caller-supplied expected hash.

The six proposals preserve the original FantasyXC status, raw spelling,
published timestamp, source object hash, sex/country context, target Trondheim
weekend and native profile/code. Exact matching includes the native tuple and
country; this API checks a supplied proposal selector, rather than guessing a
native identity from a name. A different source capture or corrected text
requires assessment and a separately reviewed source revision. Provenance paths
are descriptive references, never paths the library follows or executes.

| Original source literal | Canonical ID | FIS profile / code | Qualification |
|---|---|---|---|
| Erik Johansson | 20542 | 238925 / 3502067 | Explicit user-confirmed current pairing; 4506 remains separate |
| Maria Gismond | 10867 | 240593 / 3295498 | Exact Italian source typo relation, not generic spelling repair |
| Katharina Hennig | 1618 | 167367 / 3205460 | Exact German source short-name relation, not surname deletion policy |
| Mike Ophof | 12702 | 208806 / 3150674 | Exact source single-f / official double-f relation |
| Lea Stabæk Wenaas (20K) | 6795 | 224912 / 3427162 | Archive identity only; derived/primary membership not granted |
| Karsten Andre Vestad (s+20K) | 12337 | 223722 / 3424466 | Archive identity only; derived/primary membership not granted |

Review: `XC-SEVEN-IDENTITY-AND-USER-ERIK-independent`, report SHA256
`a46f287bc90cd10d70a133d1f7884254f18dd7328fb1289263520b155d9dec49`,
decisions SHA256
`a4dc9bdb8ab4f8ee8f9dd82461ebc2eb70449bad3ab364b3e8bab6dd0cd4049b`.
Each proposal also pins its complete decision object, official native witness,
raw/normalized source objects and canonical metadata witnesses. These review
recommendations are not runtime adoption or a history-continuity certificate.

## Separate future runtime decision

A future reviewed adoption/adapter must bind these exact proposal bytes and
its allowed phase. It must independently validate current relevant source
context and preserve conflict holds, official-startlist precedence and
unknown-versus-negative participation semantics. It must not replace source
text or silently turn the potential event scope into confirmed participation.

The existing promoter accepts a known legacy identity only when supplied
prediction chronology contains it, or when an optional validated prediction
ledger provides an unambiguous sex/name identity with matching `fis:<profile>`
and code. Merely passing this proposal into that route is insufficient:
legacy canonical IDs and `fis:<profile>` prediction IDs are distinct
namespaces. A separate adapter must verify the exact ledger row/profile/code,
prevent duplicate persons across official and announced projections, retain
both namespaces, and leave actual source/history/feature eligibility to their
existing gates. This change does not supply a ledger or claim its join ran.

Wenaas and Vestad remain blocked for runtime admission until that exact route
and its source/feature policy are reviewed. No invented career rows, priors,
rating values or enrollment follow from archive identity. The existing 0.8
history gate remains unchanged and unexecuted; primary membership alone is not
GAM feature coverage. All seven original cases remain visible. Gabriele Matli
is excluded from the six proposals: legacy19932, primary3290955 and
`fis:265468` remain a namespace-reconciliation hold, not an automatic merge.

A contextual current/previous-season World Cup candidate rule is a separate,
unadopted policy proposal. It is not implemented by this exact six-case table.

## Verification

Run `python -B -m unittest test_cross_country_source_identity_proposals -v`
from this directory. Eight synthetic/metadata-only methods cover exact six
bindings, all selector fields, no coercion or capability upgrades, changed
registry bytes, Matli exclusion, archive readiness separation, user-directed
Erik without 4506 merge, result isolation and input bounds. No HTTP, CSV/history
scan, producer/consumer invocation, model or publication occurs.
