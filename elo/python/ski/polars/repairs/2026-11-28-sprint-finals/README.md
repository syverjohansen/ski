# Ruka sprint final correction

The November 28, 2026 accepted sprint records used qualification start order.
The corrected final classifications contain 75 men (Oskar Opstad Vike first)
and 69 women (Linn Svahn first). Unclassified/DNS athletes do not enter Elo.

Official result sources:
- https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=52089
- https://www.fis-ski.com/DB/general/results.html?sectorcode=CC&raceid=52088

`mapped_results.csv` records the final classifications, official athlete IDs,
resolved historical IDs and raw HTML SHA-256 hashes. `repair-report.json`
records replay inputs and source hashes; `verification.json` records the
accepted input/output hashes and preservation checks. Reduced official result
markup is retained in `../../tests/fixtures/cc-ruka-2026-sprint-*-final.html`.

From the parent `polars` directory, against the original accepted inputs:

```sh
python cross_country_identity_repair.py \
  --men excel365/men_chrono.csv --ladies excel365/ladies_chrono.csv \
  --aliases excel365/fis_identity_aliases.csv --season 2027 \
  --replacement-results repairs/2026-11-28-sprint-finals/mapped_results.csv \
  --output /tmp/xc-sprint-final-repair
```

This produces isolated candidate histories. It replays the entire open season
using the accepted starting state for genuine newcomers, preserving prior
season bytes. November 27 rows and ratings were also verified unchanged.
The corrected candidate histories are included in this change.

Future acquisitions retain qualification URLs in the schedule for startlists.
The accepted-results acquisition resolves the matching final option for the
same date, sex, distance and technique. It requires official ranked results,
a final heat and a classified winner before accepting a sprint. The stored
source URL and HTML evidence refer to the final, not the qualifier.
