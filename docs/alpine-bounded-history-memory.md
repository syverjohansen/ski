# Bounded Alpine repair history storage

The reader validates and hashes one consumed CSV stream through EOF. BOM,
CR/LF/CRLF, quoted newlines and original physical record lines are preserved.
Malformed syntax, duplicate headers, width/sex/date/race errors and changed bytes
reject before accepting a snapshot. Every row is checked, including identities
outside the required checkpoint cohort.

The complete unchanged pre2027 prefix is stored once in a private spool. The
released writer puts that spool under its isolated staging directory, within the
existing disk/artifact budget. Memory retains compact offsets for required
checkpoint identities, a physical source-line array, all-source identity keys,
season/discipline/Event counts and the classified suffix. Unscoped callers still
index every identity. Stream proofs scan indexed records with counters instead
of keeping full earlier-record and update lists.

The unchanged calculate_k_factors implementation receives a reiterable expansion
of compact counts. It counts every original observation with the same three
fields. No deduplication, K formula/global-max policy, rollover, blank origin,
identity, EloOrder or rating-update rule changes. The accepted replay module is
byte-identical. The new CSV helper enters the source fingerprint, requiring a new
reviewed plan and adapter binding.

Compatibility output moves the prefix spool into its staged CSV and appends the
classified suffix. It builds neither a second prefix byte string nor a second
prefix file. Bundle validation streams prefix hashes and retains only the suffix;
selected source rows remain independently bound to root policy/evidence. File
names, schemas, labels and point-target eligibility are unchanged. Small direct
test callers may explicitly obtain prefix bytes; production paths do not.

Synthetic measurements exercise ingestion, selected-record access, unchanged K
counts, prefix transfer and hash/suffix validation. They do not certify full real
273-state bundle memory. Current-cohort JSONL and state serialization still
materialize data and require review of the eventual candidate receipt.

The failed real release remains consumed. This source patch authorizes no retry,
cap increase, alternate domain, state job or selection/publication. New source,
plan/current-authority/resource reviews and a fresh execution release are needed.
