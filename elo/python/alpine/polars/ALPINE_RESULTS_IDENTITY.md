# Alpine results identity references

Results normally resolve against accepted World Cup chrono identities and reviewed FIS aliases. Optional `--men-reference` and `--ladies-reference` inputs let the identity stage reuse IDs from the wider historical scrapes when no accepted name match exists. Supply both together. An accepted unique name takes precedence over wider-history names; ambiguous accepted or historical matches remain blocked. No new IDs are allocated.

When an identified athlete has no accepted rating history, replay requires a matching historical ID, canonical name, nation, sex, and consistent birthday dated before the candidate race. That athlete starts at the existing 1300 baseline with World Cup experience zero; the first accepted race increments experience to one. Wider-history results are identity references, not Elo seeds. Existing accepted ratings and rollover calculations retain their current behavior. Unknown IDs, inconsistent metadata, future-only records, and ambiguous identities remain errors. Reports record reference hashes.

Reviewed November 29, 2026 mappings:

| FIS competitor | FIS name/code | Existing ID/name | Evidence |
|---|---|---|---|
| M/166175 | VERDU Joan / 20398 | M/2551 Joan Verdu Sanchez | [FIS profile](https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid=166175), Andorra, birthday 1995-05-23 matches accepted and raw history |
| M/194846 | ORTEGA FORNESA Albert / 492192 | M/4313 Albert Ortega | [FIS profile](https://www.fis-ski.com/DB/general/athlete-biography.html?sectorcode=AL&competitorid=194846), Spain, birthday 1998-11-18 matches accepted and raw history |
| L/284610 | GROSDIDIER Logan / 6538147 | L/6162 Logan Grosdidier | Unique historical name, USA, birthday 2008-12-16 |
| M/239629 | BIGATEL Justin / 6533316 | M/6335 Justin Bigatel | Unique historical name, USA, birthday 2003-04-29 |
| M/230109 | UNKOVSKOY Nicholas / 6533101 | M/7098 Nicholas Unkovskoy | Unique historical name, USA, birthday 2002-05-05 |

The first two mappings are persisted in `excel365/fis_identity_aliases.csv`. The other three resolve by unique historical name using their existing IDs. The sex is part of every identity; men and women may have the same numerical legacy ID.

Validation replayed the archived 128-row acquisition that originally blocked identity resolution; all rows resolved and the three historical newcomers used 1300 pre-race ratings without modifying accepted files. This validates identity/replay behavior, not the archived acquisition's completeness as a final classification. A separate fresh November 29 acquisition produced a 55-row promotion candidate with zero remaining scheduled gaps. Production publication remains the guarded workflow's responsibility.
