# Ski-jumping final classifications, November 30, 2026

The accepted 2027 individual rows were acquired through qualification/start-list
links. The importer treated numeric first cells as finish ranks without proving
that the table was a completed final classification. This corrupted displayed
places and the subsequent Overall/hill Elo calculations.

Result acquisition now resolves exactly one dated, gender/event/hill-compatible
competition from FIS's competition selector. It excludes qualification, training
and trial events, verifies the fetched page selected that final competition, and
requires the official-results heading plus Rank/Points table schema. Start-list
numbers cannot produce replay-eligible result rows. Prediction start-list URLs
remain appropriate for qualification entries; the result resolver selects the
separate final page at acquisition time.

The repair covers all eight individual competitions on November 21, 22, 28 and
29, both sexes. All 358 classified finishers mapped to existing canonical IDs.
The complete season was replayed with the existing K-factor and stream model.
Every ID/place matches the retained FIS finals; Overall and relevant hill updates
are zero-sum. Earlier seasons and the November 20 mixed competition Elo remain
unchanged. Excluded/nonclassified start-list entrants are removed from those
individual results rather than treated as finishers.

`skijump_results_reconcile.py` creates isolated candidates from mapped final
classifications. It requires complete accepted individual-event coverage for the
season, rejects duplicate athletes and wrong-season/team evidence, and records
input, stream and output hashes. The checked-in evidence receipt records each
FIS final URL, HTML hash, classified field size and podium. Raw HTML and mapped
identity evidence are retained locally under `/private/tmp/jp-final-repair` and
`/private/tmp/jp-final-identity` for this recovery.

Reconciliation also exposed a batch identity bug: the first occurrence could use
a normalized-name match, while later occurrences reused the source ID learned in
that batch. Identity consistency now compares the canonical identity separately
from that changing lookup method, retaining the initial identity-map provenance.

The schedule contract now appends `Results` alongside `Startlist` for ski jumping
and Nordic combined. Weekend derivation preserves both fields. Existing column
orders remain valid on read and are normalized with a blank Results field.
Scrapers retain paired final URLs when available, rather than discarding them.
Result gap/acquisition consumers prefer `Results`; legacy/unknown URLs are
resolved against the dated competition selector and still undergo strict final
classification validation. A future URL not yet verified remains blank rather
than being invented from a neighbouring race ID.

Nordic combined has the same protection against provisional rounds, qualification
and start lists. Its three Ruka final classifications (48, 43 and 47 athletes)
matched accepted places exactly after applying existing reviewed identities, so
no NC result/Elo replay was needed. All completed schedule events now have
verified final URLs. Future unresolved links are checked when acquisition runs.
