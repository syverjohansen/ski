# Two Alpine source identity aliases

The normal December 27 results attempt `52241470293` stopped on two source identities from the December 22 women's event `FIS:AL:131607`. These aliases refer to existing Alpine women's catalogue IDs. They do not create athletes, initialize rating states, approve queue decisions or establish history eligibility.

| Namespace | FIS competitor | FIS code | Exact FIS name | Existing local ID | Existing local name | Country | Source year |
| --- | --- | --- | --- | --- | --- | --- | --- |
| AL / L | 238534 | 516722 | BRAENDLI Anuk | 5277 | Anuk Brändli | SUI / Switzerland | 2003 |
| AL / L | 260414 | 507297 | LANDSTROEM Moa | 5364 | Moa Landström | SWE / Sweden | 2005 |

The exact retained official result page is 502,845 bytes, SHA256 `256d4ba2204dfe971819f3d05efc1cbbff70b20583a10f2ef1cc870312415487`, captured on December 27 at 14:51:04 UTC. It contains one occurrence of each native competitor/code/name/country/year tuple in the “Did not qualify” context. The name comes from `.athlete-name`; the separate equipment manufacturer is excluded structurally. This page is not claimed byte-identical to the later failed workflow's acquisition, and it establishes no pre-race issuance.

The finite cached metadata projection selected all variants for only Alpine women IDs `5277` and `5364`. Each has a single consistent name/country/year tuple in both `all_ladies_scrape.csv` and the historical `ladies_chrono.csv` catalogue. The cache exports source year only; no birthday is inferred. Other literal name-search hits were different full names or years and were not selected. This is an explicit, finite reviewed binding proposal, not a new automatic transliteration or fuzzy-name rule.

The accepted raw reference Git blob `caa7a613124c4b2de3eac46d18a1b251567952b4` exactly matches the cached raw provenance. The normal invocation supplies this reference, and the existing identity loader merges its existing IDs and name variants before checking aliases. The current primary chronology is a different blob from the cached chronology: current rating-state or eligibility equality is not asserted. Identity catalogue membership and rating admission remain separate.

The prior 1,436-byte alias config, Git blob `1bce98a43d2cd66251a74434827a472c1d37be3c`, SHA256 `4e9cb1573c0df470dd781afcc59a015eb0807b788e9001288e138b9725f1d78e`, is preserved as an exact byte prefix. Its 26 rows have no collision with either proposed native ID, FIS code or women/local-ID target. The failed workflow's selected identity report records both native IDs as unresolved; no broad unified-registry scan is claimed.

The bounded evidence is retained in `audit/alpine-two-ladies-identity-20261228/`: official metadata, source-config preimage, discovery projection, two exact-ID variant projections, schema/index/stability receipts and execution terminals. The first output-budget failure remains preserved; subsequent explicitly authorized units passed. No provider fetch, history CSV scan, persistent identity approval or rating-state edit was performed for this proposal.

# Normal failure reporting

A later identity exception must not inherit an independently held provider component's pending class. The normal CLI now reports `identity_mismatch` with `error_code=identity_resolution_failed`, preserving the exact exception and the provider receipt/hash plus `provider_failure_class` separately. Other unexpected exceptions stop as `unknown_failure`; a fatal typed provider-readiness exception remains `invalid`. The existing supervisor already treats these as stop classes. Explicit registry intake remains opt-in and keeps its nonfatal pending behavior.

The exact accepted `affc5240…` predecessor remains compatible only under the existing five unchanged law pins. This reporting change does not alter the rating formulas, status policy, queue approvals, default workflow inputs or scientific component boundaries. Real result publication and site readback still require their own operation receipt.
