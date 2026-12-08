# Fresh XC prediction-source capture

`cross_country_prediction_capture.py` captures bounded provider-qualified evidence. It does not produce a numeric prediction ledger, adopt identities, modify accepted history, or publish predictions. Existing FIS fixed-anchor calculation and the FLGR K=1 bridge are not invoked.

```
python -B cross_country_prediction_capture.py --manifest FILE --manifest-sha256 SHA256 --output-dir NEW_PRIVATE_DIR --allow-network
```

Network access defaults off. The once-consumed manifest has schema `nordicnumbers.xc-prediction-source-capture/v1`, season (FIS ending year), ISO from_date/as_of, providers, races, and integer bounds. Each selected race declares provider/source_url/date/sex, optionally category. The helper fetches one index per provider and only explicitly enumerated race URLs. An empty race list is discovery-only, not a season acquisition claim. No recursive result discovery or retries occur. Redirects are rejected, TLS verification stays enabled, and raw responses plus source/hash/attempt receipts are retained. timeout_seconds is a socket-operation timeout; a later scheduled caller must supply an outer wall-time/resource guard.

The consumed FIS category catalog supplies every non-A category, excluding WC/SWC/WSC/OWG irrespective of schedule coverage. Roller, youth, team and qualification labels remain explicit. Team results and FLGR formats unsupported by the existing individual snow parser remain raw candidate evidence; no false individual observations are made. FIS classified observations do not certify full-entry/status completeness.

`report.json` status is `captured_evidence_not_numeric_ledger`; capture_mode is discovery_only or explicit_race_manifest. source-observations.csv uses provider-qualified event/athlete IDs, original provider names/codes/nation where supplied, raw source SHA and nullable canonical ID. FLGR nation is not inferred. A reviewed crosswalk and a separately reviewed provider-aware fixed-anchor adapter are required before numerical proxy consumption. Do not feed this CSV into the existing FIS ledger overlay. First recorded A-tier initialization remains a separate policy and implementation.

Failures preserve raw captures and failure.json without retry or cleanup. Output must be an isolated fresh/nonempty-forbidden directory outside the source repository, with no symlink ancestors. Caller-owned immutable source/dependency pins, resource supervision, retention, and explicit capture release remain required for operational scheduling. No live capture is enabled by adding this module.
