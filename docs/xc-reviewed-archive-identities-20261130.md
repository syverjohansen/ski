# Reviewed cross-country archive identities, November 30, 2026

The accepted World Cup mapper had provisionally assigned three numeric FIS codes
as new IDs. All three already have identities in combined_men_scrape.csv.
Only records dated on or before 2026-11-29 were used for this review.

| FIS page ID | FIS code / provisional ID | Archive ID | Name | Birthday | Prior archive records |
| --- | --- | --- | --- | --- | --- |
| 215049 | 3483279 | 10554 | Sergey Volkov | 2001-05-02 | 123, 2016-12-24–2026-03-31 |
| 231909 | 3501952 | 18660 | Sander Krouwel | 2002-06-11 | 35, 2022-01-08–2026-01-04 |
| 260073 | 3670343 | 17589 | Nartay Turlybekuly | 2002-01-11 | 34, 2021-11-13–2026-01-19 |

FIS profiles: https://www.fis-ski.com/DB/general/athlete-biography.html?competitorid=215049&sectorcode=CC ,
https://www.fis-ski.com/DB/general/athlete-biography.html?competitorid=231909&sectorcode=CC ,
https://www.fis-ski.com/DB/general/athlete-biography.html?competitorid=260073&sectorcode=CC .
Krouwel's archive nation is Sweden; his current official nation NED is preserved.
Volkov's Russian archive identity is also present in russia_men_scrape.csv;
his current official AIN designation is preserved.

The reviewed alias registry and accepted history must ship together. The isolated
identity repair uses these raw archives only as identity/birthday metadata, never
as Elo starting ratings. It replays season 2027 using each first accepted pre-race
seed. Six current result rows change ID/name/birthday/age; every rating, placing,
experience count and current official nation remains unchanged. Prior seasons are
preserved byte-for-byte. Unit tests cover future reference exclusion and the
preserved newcomer seed.

Reproduction (output must be a new directory):

```sh
python elo/python/ski/polars/cross_country_identity_repair.py \
  --men elo/python/ski/polars/excel365/men_chrono.csv \
  --ladies elo/python/ski/polars/excel365/ladies_chrono.csv \
  --aliases elo/python/ski/polars/excel365/fis_identity_aliases.csv \
  --men-reference-history elo/python/ski/polars/excel365/combined_men_scrape.csv \
  --season 2027 --output /tmp/xc-reviewed-identities
```

This is a reviewed repair of these identities, not automatic permission to merge
unknown athletes solely by fuzzy name. Wider-archive candidate discovery remains
an area to improve in daily review reports.

Natalia Terenteva was a separate startlist problem: an existing reviewed alias
already maps FIS code 3486010 to historical ID 571 (Natalia Nepryaeva), but the
individual startlist builder did not consult that registry. It now uses reviewed
aliases before fuzzy matching, retains ID 571, displays Natalia Terenteva, and
deduplicates current-season fallback entries by ID.

The shared standings matcher also accepts exact accent-folded variants (MAKI /
Mäki) while rejecting ambiguous identities, and accepts ski jumping's
canonical_sex alias schema. These correct the November 30 weekly recap failures.
