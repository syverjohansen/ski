# Separate XC distance qualification results

Trondheim 2025 qualification was held on **26 February 2025**, 7.5 km classic interval start, official category **WSCQUA**. FIS races **46928 (women, 59 classified finishers)** and **46929 (men, 82)** are separate from the 4 March 10 km finals **46936/46937**.

`elo/python/ski/polars/excel365/qualification_results.json` is the accepted source-keyed results table. Each race retains its official ID, date, category, stage, full classified field, final-discovery ID, URLs, and SHA-256 of the original HTML. Rows use official competitor IDs and FIS codes. No local athlete IDs, local season race ordinals, ratings, or A-tier flags are allocated or inferred. The separate `qualification_identity_translations.json` preserves the ten user-confirmed translations to existing LocalIDs, the exact review statement, pinned evidence hashes and per-athlete official race witnesses. This user review is explicitly not a local same-race confirmation; registry mutations remain with the registry owner.

The final pages append non-qualifiers under “Did not qualify for final race.” Their numbers are not main-race places: Nicolas Cornejo is 81st in qualification, not 179th in the final. The parser now excludes that entire appended section from main-race classification. Main classified counts remain 64 women and 107 men, matching the retained FirstSkiSport results. Qualification is collected separately, including the athletes who advanced to the final; no qualification row enters main-race Elo replay, ranking or appearance calculations. Nonclassified entries are excluded, including Samuel Jaramillo.

When official result-gap acquisition encounters this section, it follows the same-sex WSCQUA/OWGQUA option in the meeting selector, validates the selected source ID, meeting, date, official classification, and coverage of the appended non-qualifiers, and writes `acquisition/qualification_results.json` separately. It never infers a qualification rank from final-page numbering. The website publication workflow merges this table by `(sex, fis_race_id)`; identical acquisition is a no-op and any changed record fails for review.

To reproduce the historical correction from retained HTTP captures, run from `elo/python/ski/polars`:

```bash
python3 cross_country_qualification_results.py \
  --final-race-id 46936 --final-race-id 46937 \
  --cache-dir /path/to/xc-results-first-2025-20261209/raw \
  --output /path/to/candidate/qualification_results.json
```

The cache receipts and original HTML are checked together. Supplying `--accepted` makes repeated acquisition idempotent. `--merge-candidate` merges an acquired table with the accepted table without a network request.

The category remains WSCQUA. Whether a finished qualification should ever confer A-tier status or enter a separate rating stream is not assumed by this correction. Existing registry policy and ratings are preserved. Registry reconciliation must search the full historical local-ID universe, including B-only athletes, before any allocation; source-keyed result storage does not require allocation.

Tests cover real reduced FIS markup for both complete qualification fields and the final-page section boundary, automatic fallback, source/stage/date mismatch, duplicate/conflicting acquisition, and official rank preservation. The original capture hashes are in the accepted table; fixtures retain relevant original rows but omit surrounding page chrome.
