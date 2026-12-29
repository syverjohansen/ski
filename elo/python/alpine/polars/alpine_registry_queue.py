"""Normal Alpine raw identity intake. No rating formula or state initializer."""

from __future__ import annotations
import argparse, copy, csv, hashlib, json, os, subprocess, sys, tempfile
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

SHARED = Path(__file__).resolve().parents[2] / "ski" / "polars"
if str(SHARED) not in sys.path:
    sys.path.append(str(SHARED))
import athlete_identity_queue as queue

SCHEMA = "nordicnumbers.result-identity-intake/v1"
LEDGER = "nordicnumbers.alpine-raw-result-contexts/v1"
FINAL = "nordicnumbers.result-intake-publication/v1"
QUEUE_TARGET = "elo/python/ski/polars/identity_review_queue.json"
RAW_TARGET = "elo/python/alpine/polars/excel365/raw_result_contexts.json"
HISTORIES = ("men_chrono.csv", "ladies_chrono.csv")
PRODUCTS = (
    *HISTORIES,
    "alpine_participation_observations.jsonl",
    "alpine_participation_transitions.jsonl",
    "alpine_participation_state.json",
)
enc = queue.encoded
sha = queue.digest
need = queue.require
snapshot_report = lambda p: sha(Path(p).read_bytes())


def read(path, default=None):
    return (
        json.loads(Path(path).read_bytes())
        if Path(path).exists()
        else copy.deepcopy(default)
    )


def digest(path):
    return sha(Path(path).read_bytes()) if Path(path).exists() else None


def event_key(e):
    return json.dumps(
        ["AL", e["sex"], e["season"], e["date"], e["race"], e["event_id"]],
        separators=(",", ":"),
    )


def git(root, *args):
    env = dict(
        os.environ,
        GIT_NO_LAZY_FETCH="1",
        GIT_NO_REPLACE_OBJECTS="1",
        GIT_ALLOW_PROTOCOL="",
        GIT_TERMINAL_PROMPT="0",
    )
    return (
        subprocess.check_output(
            ["git", "-C", str(root), *args], env=env, stderr=subprocess.PIPE
        )
        .decode()
        .strip()
    )


def git_pin(root, path):
    need(not Path(path).is_symlink(), "accepted symlink input")
    p = Path(path).resolve()
    relative = p.relative_to(Path(root).resolve()).as_posix()
    b = p.read_bytes() if p.exists() else None
    result = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD:" + relative],
        env=dict(
            os.environ,
            GIT_NO_LAZY_FETCH="1",
            GIT_ALLOW_PROTOCOL="",
            GIT_NO_REPLACE_OBJECTS="1",
            GIT_TERMINAL_PROMPT="0",
        ),
        capture_output=True,
        text=True,
    )
    oid = result.stdout.strip() if result.returncode == 0 else None
    need(
        (b is None and oid is None)
        or (
            b is not None
            and hashlib.sha1(b"blob " + str(len(b)).encode() + b"\0" + b).hexdigest()
            == oid
        ),
        "accepted Git input differs: " + relative,
    )
    return dict(path=relative, sha256=sha(b) if b is not None else None, git_blob=oid)


def resolve_sources(aliases, registry):
    """Exact existing native/code/sex authority; names never confer a binding."""
    from alpine_results_identity import _unified_bindings

    bindings = {}
    conflicts = set()
    registry_sha = digest(registry) if registry is not None else None
    aliases_sha = digest(aliases)
    for native, b in _unified_bindings(registry).items():
        bindings[(b["sex"], native)] = dict(
            local_id=b["canonical_athlete_id"],
            provider_code=b["fis_code"],
            source_role="canonical_local",
            authority_sha256=registry_sha,
            binding_source="accepted_registry",
        )
    alias_seen = set()
    with Path(aliases).open(newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            key = (row["sex"], row["fis_competitor_id"])
            need(
                key[0] in {"M", "L"}
                and all(
                    row[k]
                    for k in ("fis_code", "fis_name", "canonical_id", "canonical_name")
                ),
                "malformed accepted Alpine alias",
            )
            if key in alias_seen:
                conflicts.add(key)
            alias_seen.add(key)
            value = dict(
                source_canonical_name=row["canonical_name"],
                local_id=row["canonical_id"],
                provider_code=row["fis_code"],
                source_role="canonical_local",
                source_name=row["fis_name"],
                authority_sha256=aliases_sha,
                binding_source="reviewed_alias",
            )
            if key in bindings and (
                bindings[key]["local_id"],
                bindings[key]["provider_code"],
            ) != (value["local_id"], value["provider_code"]):
                conflicts.add(key)
            bindings[key] = value
    return bindings, conflicts


def durable_candidates(store, key, entry):
    if entry["canonical_local_id"]:
        candidates = [
            dict(
                sex=entry["canonical_sex"],
                local_id=entry["canonical_local_id"],
                source_role="canonical_local",
                authority_sha256=entry.get("identity_authority_sha256"),
                authority_revision=entry.get("identity_authority_revision"),
                basis=entry.get("identity_match_method"),
            )
        ]
    else:
        candidates = [
            dict(
                sex=entry["source_sex"],
                local_id=cid,
                source_role="canonical_local",
                basis="name_review_only",
            )
            for cid in entry["candidates"]
        ]
    if entry.get("binding_candidate") and not entry["canonical_local_id"]:
        candidates.append(entry["binding_candidate"])
    previous = next(
        (i["candidates"] for i in store["items"] if i["item_id"] == queue.item_id(key)),
        [],
    )
    # A queue/raw publication changes HEAD, not its unchanged identity authority.
    # Retain the first accepted revision instead of creating a self-update loop.
    omit = lambda c: {k: v for k, v in c.items() if k != "authority_revision"}
    return [
        next((old for old in previous if omit(old) == omit(new)), new)
        for new in candidates
    ]


def project(
    *,
    events,
    observations,
    store,
    ledger,
    accepted_bindings,
    conflicts=(),
    ready_actors=(),
    cutoff,
    canonical_metadata=None,
    review_candidates=None,
    accepted_revision=None,
    history_membership=None,
    canonical_names=None,
    result_resolutions=None,
):
    """Pure projection. Overall stream/count/prior coupling is sex+season, never subset."""
    store = queue.validate_store(copy.deepcopy(store))
    ledger = copy.deepcopy(ledger)
    need(
        ledger.get("schema_version") == LEDGER
        and isinstance(ledger.get("contexts"), list),
        "raw ledger schema",
    )
    need(len({e["event_id"] for e in events}) == len(events), "duplicate source event")
    lookup = {e["event_id"]: e for e in events}
    need(
        set(r["event_id"] for r in observations) == set(lookup),
        "full raw event membership",
    )
    raw = enc(observations)
    input_sha = sha(raw)
    entrants = []
    reports = []
    current = []
    bindings = {}
    ready_actors = set(ready_actors)
    canonical_metadata = canonical_metadata or {}
    review_candidates = review_candidates or {}
    result_resolutions = result_resolutions or {}
    for e in events:
        need(e["sex"] in {"M", "L"} and e["date"] <= cutoff, "typed Alpine cutoff")
        rows = [
            (n, r)
            for n, r in enumerate(observations, 1)
            if r["event_id"] == e["event_id"]
        ]
        if e.get('source_normalization'):
            from alpine_result_observations import PROFILE
            n=e['source_normalization']
            need(n.get('profile')==PROFILE and all(r.get('observation_profile')==PROFILE for _,r in rows),'normalized event accounting profile')
            need(len(rows)==n['selected_final_logical_observation_count'] and sum(len(r['source_occurrences']) for _,r in rows)==n['selected_final_occurrence_count'],'normalized full logical/physical event counts')
            need(n.get('status') in {'ready','held'} and (e.get('source_result_hold') is True)==(n['status']=='held'),'normalized whole-event admission status')
            need(not any(r.get('outcome_resolution')=='unresolved' for _,r in rows) or e.get('source_result_hold') is True,'normalized unresolved requires whole-event hold')
        else:
            need(not any(r.get('observation_profile') for _,r in rows),'normalized rows lack normalized source event')
        native_counts = Counter(r["fis_competitor_id"] for _, r in rows)
        locals_seen = {}
        event_entrants = []
        direct = bool(e.get("source_result_hold"))
        event_input_sha = sha(enc([row for _, row in rows]))
        for event_record, (ordinal, row) in enumerate(rows, 1):
            need(
                all(
                    row[k] == e[k]
                    for k in ("sex", "season", "date", "race", "discipline")
                ),
                "raw event context differs",
            )
            if row.get('observation_profile'):
                from alpine_result_observations import validate_profile_row
                validate_profile_row(row)
            native = row["fis_competitor_id"]
            key = queue.identity_key(
                sector="AL",
                provider="FIS",
                sex=e["sex"],
                native_id=native,
                source_locator=None
                if native
                else dict(sha256=e["source_sha256"], record=ordinal),
            )
            source_key = (e["sex"], native)
            b = copy.deepcopy(accepted_bindings.get(source_key))
            approved = queue.reviewed_binding(store, key, row["fis_code"])
            state = "known" if b else "unresolved"
            reason = "exact_accepted_provider_binding" if b else "identity_pending"
            if approved:
                candidate = {
                    k: approved[k] for k in ("local_id", "provider_code", "source_role")
                }
                if b and any(b[k] != candidate[k] for k in candidate):
                    state = "conflict"
                    reason = "accepted_review_binding_conflict"
                elif b is None:
                    candidate.update(
                        authority_sha256=approved["authority_sha256"],
                        binding_source="shared_queue_review",
                    )
                    b = candidate
                    state = "known"
                    reason = "reviewed_existing_local_binding"
            if (
                source_key in conflicts
                or (
                    b
                    and (
                        b["provider_code"] != row["fis_code"]
                        or (b.get("source_name") and b["source_name"] != row["name"])
                    )
                )
                or native_counts[native] > 1
            ):
                state = "conflict"
                reason = "native_code_name_or_membership_conflict"
            if b is None and any(
                other_native == native and other_sex != e["sex"]
                for other_sex, other_native in accepted_bindings
            ):
                state = "conflict"
                reason = "accepted_provider_wrong_sex"
            if (
                b
                and b.get("source_canonical_name")
                and canonical_names is not None
                and b["source_canonical_name"]
                not in canonical_names.get((e["sex"], b["local_id"]), set())
            ):
                state = "conflict"
                reason = "canonical_metadata_binding_conflict"
            local = b["local_id"] if b and state == "known" else None
            if local:
                if local in locals_seen:
                    state = "conflict"
                    reason = "event_local_collision"
                    locals_seen[local]["identity_state"] = "conflict"
                    locals_seen[local]["canonical_application_ready"] = False
                    locals_seen[local]["reason"] = reason
                    for field in [
                        "canonical_local_id",
                        "canonical_sex",
                        "canonical_name",
                        "canonical_nation",
                        "source_role",
                    ]:
                        locals_seen[local][field] = None
                    direct = True
                else:
                    locals_seen[local] = {}
            if state != "known":
                local = None
            application_ready = bool(
                local
                and (
                    (e["sex"], local, e["season"]) in ready_actors
                    or (e["sex"], local) in ready_actors
                )
                and state == "known"
            )
            if state == "known" and not application_ready:
                reason = "canonical_state_authority_pending"
            # DNS1 remains a raw observation and queued identity, never a fabricated start/state.
            if row["elo_eligible"] and not application_ready:
                direct = True
            entry = dict(
                source_record=ordinal,
                event_record=event_record,
                event_input_sha256=event_input_sha,
                event_key=event_key(e),
                source_native_event_id=e["source_event_id"],
                sector="AL",
                provider="FIS",
                source_sex=e["sex"],
                native_id=native or None,
                provider_code=row["fis_code"],
                source_label=row["name"],
                source_nation=row["nation"],
                source_year="",
                source_year_status="unknown",
                source_url=e["source_url"],
                source_sha256=e["source_sha256"],
                canonical_local_id=local,
                canonical_sex=e["sex"] if local else None,
                source_role="canonical_local" if local else None,
                canonical_name=canonical_metadata.get((e["sex"], local), {}).get(
                    "Skier"
                ),
                canonical_nation=canonical_metadata.get((e["sex"], local), {}).get(
                    "Nation"
                ),
                identity_authority_sha256=(b or {}).get("authority_sha256"),
                identity_match_method=(b or {}).get("binding_source"),
                identity_authority_revision=accepted_revision,
                candidates=review_candidates.get(source_key, []),
                binding_candidate=dict(
                    sex=e["sex"],
                    local_id=b["local_id"],
                    source_role="canonical_local",
                    basis="accepted_authority_candidate",
                )
                if b
                else None,
                identity_state=state,
                reason=reason,
                history_state="unchecked"
                if local is None or history_membership is None
                else "present"
                if (e["sex"], local) in history_membership
                else "absent_in_bound_prefix",
                history_role="alpine_normal_chronology_strict_prefix",
                model_admission="pending",
                canonical_application_ready=application_ready,
                elo_eligible=row["elo_eligible"],
                result_status=row["result_status"],
            )
            if row.get('observation_profile'):
                entry.update({k:row[k] for k in ('observation_profile','outcome_resolution','source_alternative_count','result_phase')})
            if local and state == "known":
                locals_seen[local] = entry
                bindings[source_key] = dict(
                    fis_code=row["fis_code"], canonical_athlete_id=local
                )
            entrants.append(entry)
            event_entrants.append((entry, key))
        # Record every occurrence only after event-local collision checks settle.
        for entry, key in event_entrants:
            store, iid, occ = queue.upsert_occurrence(
                store,
                key=key,
                event_key=entry["event_key"],
                record=entry["event_record"],
                input_sha256=entry["event_input_sha256"],
                source_sha256=e["source_sha256"],
                source_label=entry["source_label"],
                source_nation=entry["source_nation"],
                provider_code=entry["provider_code"],
                reason=entry["reason"],
                identity_state=entry["identity_state"],
                candidates=durable_candidates(store, key, entry),
                evidence={"url": e["source_url"]},
            )
            entry.update(queue_item_id=iid, occurrence_id=occ)
        zero_rating_cohort = not any(row["elo_eligible"] for _, row in rows)
        multi_season_boundary = (
            len({v["season"] for v in events if v["sex"] == e["sex"]}) > 1
        )
        if zero_rating_cohort or multi_season_boundary:
            direct = True
        normalized = [
            {k: v for k, v in row.items() if k != "source_sha256"} for _, row in rows
        ]
        if e.get('source_normalization'):
            from alpine_result_observations import context_rows
            normalized = context_rows([row for _, row in rows])
        projection = sha(enc(normalized))
        old = [c for c in ledger["contexts"] if c["event_key"] == event_key(e)]
        context_conflict = any(c["projection_sha256"] != projection for c in old)
        if context_conflict and e["event_id"] not in result_resolutions:
            direct = True
        context = dict(
            event_key=event_key(e),
            event=copy.deepcopy(e),
            projection_sha256=projection,
            source_sha256=e["source_sha256"],
            rows=[copy.deepcopy(row) for _, row in rows],
            **({"result_source_resolution":copy.deepcopy(result_resolutions[e["event_id"]])} if e["event_id"] in result_resolutions else {}),
        )
        if context not in ledger["contexts"]:
            ledger["contexts"].append(context)
        current.append(context)
        reports.append(
            dict(
                event_key=event_key(e),
                event_id=e["event_id"],
                sex=e["sex"],
                season=e["season"],
                date=e["date"],
                source_native_event_id=e["source_event_id"],
                source_rows=len(rows),
                withheld_from_rating=direct,
                withheld_reason="result_observation_conflict"
                if e.get("source_result_hold")
                else "source_context_conflict"
                if context_conflict and e["event_id"] not in result_resolutions
                else "unsupported_zero_rating_cohort"
                if zero_rating_cohort
                else "rating_season_boundary_pending"
                if multi_season_boundary
                else "identity_pending"
                if any(
                    x[0]["identity_state"] != "known" and x[0]["elo_eligible"]
                    for x in event_entrants
                )
                else "canonical_state_authority_pending"
                if direct
                else None,
            )
        )
    # A previously retained pending event also blocks later same-sex/season priors.
    previous_pending = [
        c
        for c in ledger.get("pending", [])
        if c["event_key"] not in {r["event_key"] for r in reports}
    ]
    blocked = {
        (r["sex"], r["season"]) for r in reports if r["withheld_from_rating"]
    } | {(r["sex"], r["season"]) for r in previous_pending}
    for e in reports:
        if (
            any(sex == e["sex"] and season <= e["season"] for sex, season in blocked)
            and not e["withheld_from_rating"]
        ):
            e.update(
                withheld_from_rating=True,
                withheld_reason="coupled_rating_season_pending",
            )
    ledger["pending"] = previous_pending + [
        copy.deepcopy(r) for r in reports if r["withheld_from_rating"]
    ]
    severity = {"known": 0, "unresolved": 1, "conflict": 2}
    for item in store["items"]:
        present = [e for e in entrants if e["queue_item_id"] == item["item_id"]]
        if present:
            item["identity_state"] = max(
                (e["identity_state"] for e in present), key=severity.get
            )
    eligible = {r["event_id"] for r in reports if not r["withheld_from_rating"]}
    withheld = [r for r in observations if r["event_id"] not in eligible]
    report = dict(
        schema_version=SCHEMA,
        sector="AL",
        status="success",
        publication_state="candidate_not_published",
        cutoff=cutoff,
        coverage_state="identity_pending"
        if any(x["identity_state"] != "known" for x in entrants)
        else "canonical_pending"
        if withheld
        else "canonical_ready",
        source_appearance_count=len(observations),
        unique_native_count=len({x["native_id"] for x in entrants if x["native_id"]}),
        identity_counts=dict(Counter(x["identity_state"] for x in entrants)),
        events=reports,
        entrants=entrants,
        canonical_rating=dict(
            state="pending"
            if not eligible
            else "partial"
            if any(e["withheld_from_rating"] for e in reports)
            else "ready",
            eligible_events=sum(not e["withheld_from_rating"] for e in reports),
            withheld_events=sum(e["withheld_from_rating"] for e in reports),
            eligible_input_rows=sum(
                r["elo_eligible"] for r in observations if r["event_id"] in eligible
            ),
            withheld_input_rows=sum(r["elo_eligible"] for r in withheld),
            blocked_season_sex_components=[
                [season, sex] for sex, season in sorted(blocked)
            ],
            rated_accepted_rows=None,
            accepted_history_products=[],
        ),
        complete_context=None,
    )
    if any(e.get('source_normalization') for e in events):
        from alpine_result_observations import PROFILE
        report['observation_profile']=PROFILE
        report['source_appearance_count_semantics']='logical_selected_final_input_observations_after_typed_normalization'
        report['physical_source_occurrence_count']=sum(e.get('source_normalization',{}).get('selected_final_occurrence_count',sum(r['event_id']==e['event_id'] for r in observations)) for e in events)
        report['normalized_outcome_counts']={'resolved_eligible':sum(r['elo_eligible'] for r in observations),'resolved_nonstarter':sum(r['result_status']=='DNS1' for r in observations),'unresolved':sum(r.get('outcome_resolution')=='unresolved' for r in observations)}
        need(sum(report['normalized_outcome_counts'].values())==len(observations),'normalized complete outcome partition')
        report['auxiliary_phase_occurrence_count']=sum(e.get('source_normalization',{}).get('other_phase_occurrence_count',0) for e in events)
    report["correspondence_validation"] = dict(
        schema_version="nordicnumbers.identity-intake-correspondence/v1",
        status="passed",
        normalized_input_sha256=input_sha,
        queue_sha256=sha(enc(store)),
        raw_ledger_sha256=sha(enc(ledger)),
        source_appearance_count=len(observations),
        blocked_season_sex_components=report["canonical_rating"][
            "blocked_season_sex_components"
        ],
    )
    return report, store, ledger, bindings, eligible


def role_paths(root, queue_path, ledger_path):
    """The bytes consumed for a durable role must be its exact write target."""
    root = Path(root).resolve()
    for path, target in [(queue_path, QUEUE_TARGET), (ledger_path, RAW_TARGET)]:
        path = Path(path)
        need(
            not path.is_symlink() and path.resolve() == root / target,
            "noncanonical Alpine queue/raw ledger role: " + target,
        )


def role_preimages(report):
    """Require one pinned preimage for each canonical destination, even if absent."""
    for target in [QUEUE_TARGET, RAW_TARGET]:
        pins = [pin for pin in report["input_pins"] if pin["path"] == target]
        need(len(pins) == 1, "missing/duplicate canonical raw role preimage: " + target)


def stage(
    *,
    out,
    events,
    observations,
    queue_path,
    ledger_path,
    aliases,
    registry,
    ready_actors,
    cutoff,
    accepted_root,
    canonical_metadata=None,
    review_candidates=None,
    source_pins=(),
    history_membership=None,
    canonical_names=None,
    expected_revision=None,
    source_result_resolutions=None,
):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    root = Path(git(accepted_root, "rev-parse", "--show-toplevel")).resolve()
    role_paths(root, queue_path, ledger_path)
    queue_path, ledger_path = root / QUEUE_TARGET, root / RAW_TARGET
    inputs = [
        queue_path,
        ledger_path,
        aliases,
        *([registry] if registry else []),
        Path(__file__),
        Path(queue.__file__),
    ]
    from alpine_results_participation import SOURCE_FILES, producer

    inputs.extend(Path(__file__).parent / n for n in SOURCE_FILES)
    if source_result_resolutions is not None:inputs.append(Path(source_result_resolutions))
    need(all(not Path(p).is_symlink() for p in inputs), "accepted input symlink")
    inputs = list(dict.fromkeys(Path(p).resolve() for p in inputs))
    # Snapshot actual consumed bytes and their Git/preimage authority together.
    # Projection may be expensive; allow review writers after this short snapshot,
    # then reject any intervening revision or byte change before staging outputs.
    with ExitStack() as stack:
        for path in sorted([Path(queue_path), Path(ledger_path)], key=str):
            stack.enter_context(queue.writer_lock(path))
        revision = git(root, "rev-parse", "HEAD")
        need(
            expected_revision is None or revision == expected_revision,
            "accepted builder revision changed before raw snapshot",
        )
        input_pins = [git_pin(root, p) for p in inputs]
        product_pins = [git_pin(root, Path(accepted_root) / n) for n in PRODUCTS]
        consumed = {
            p: p.read_bytes() if p.exists() else None
            for p in [Path(queue_path), Path(ledger_path), *([Path(source_result_resolutions).resolve()] if source_result_resolutions is not None else [])]
        }
        for path, raw in consumed.items():
            pin = next(
                p
                for p in input_pins
                if p["path"] == path.resolve().relative_to(root).as_posix()
            )
            need(
                pin["sha256"] == (sha(raw) if raw is not None else None),
                "consumed raw preimage changed during snapshot",
            )
        store = (
            queue.validate_store(json.loads(consumed[Path(queue_path)]))
            if consumed[Path(queue_path)] is not None
            else queue.empty_store()
        )
        ledger = (
            json.loads(consumed[Path(ledger_path)])
            if consumed[Path(ledger_path)] is not None
            else dict(schema_version=LEDGER, contexts=[], pending=[])
        )
        bindings, conflicts = resolve_sources(aliases, registry)
        need(
            git(root, "rev-parse", "HEAD") == revision,
            "accepted revision changed during raw snapshot",
        )
        need(
            [git_pin(root, p) for p in inputs] == input_pins,
            "accepted inputs changed during raw snapshot",
        )
    from alpine_result_observations import validated_resolutions
    resolution_value=None
    if source_result_resolutions is not None:
        path=Path(source_result_resolutions).resolve()
        pin=git_pin(root,path)
        need(pin.get('git_blob') is not None,'corrected-source decisions must be accepted Git input')
        resolution_value=json.loads(consumed[path])
    result_resolutions=validated_resolutions(resolution_value,events=events,ledger=ledger)
    report, store, ledger, links, eligible = project(
        events=events,
        observations=observations,
        store=store,
        ledger=ledger,
        accepted_bindings=bindings,
        conflicts=conflicts,
        ready_actors=ready_actors,
        cutoff=cutoff,
        canonical_metadata=canonical_metadata,
        review_candidates=review_candidates,
        accepted_revision=revision,
        history_membership=history_membership,
        canonical_names=canonical_names,
        result_resolutions=result_resolutions,
    )
    with ExitStack() as stack:
        for path in sorted([Path(queue_path), Path(ledger_path)], key=str):
            stack.enter_context(queue.writer_lock(path))
        need(
            git(root, "rev-parse", "HEAD") == revision,
            "accepted revision changed during raw projection",
        )
        need(
            [git_pin(root, p) for p in inputs] == input_pins
            and [git_pin(root, Path(accepted_root) / n) for n in PRODUCTS]
            == product_pins,
            "accepted preimages changed during raw projection",
        )
    report.update(
        source_pins=list(source_pins),
        rating_producer_sha256=producer(),
        accepted_product_pins=product_pins,
        accepted_ski_input_commit=revision,
        git_root=str(root),
        input_pins=input_pins,
        queue=dict(path="queue.json", sha256=sha(enc(store))),
        raw_ledger=dict(path="raw.json", sha256=sha(enc(ledger))),
        raw_result_context=dict(
            path="observations.json",
            sha256=sha(enc(observations)),
            row_count=len(observations),
            complete_context=None,
            state="normalized_candidate",
            format="ordered_alpine_observations_json",
        ),
    )
    for name, value in [
        ("queue.json", store),
        ("raw.json", ledger),
        ("observations.json", observations),
        ("report.json", report),
    ]:
        (out / name).write_bytes(enc(value))
    validate_correspondence(report, store, ledger, observations)
    check_source_pins(report)
    return report, links, eligible


def check_source_pins(report):
    for pin in report["source_pins"]:
        path = Path(pin["path"])
        need(
            not path.is_symlink() and digest(path) == pin["sha256"],
            "consumed acquisition/schedule source changed",
        )


def apply_raw(report_path, expected_sha):
    report_path = Path(report_path)
    body = report_path.read_bytes()
    need(sha(body) == expected_sha, "raw report hash")
    r = json.loads(body)
    root = Path(r["git_root"])
    targets = [root / QUEUE_TARGET, root / RAW_TARGET]
    role_paths(root, *targets)
    with ExitStack() as stack:
        for p in sorted(targets, key=lambda p: str(p)):
            stack.enter_context(queue.writer_lock(p))
        need(
            git(root, "rev-parse", "HEAD") == r["accepted_ski_input_commit"],
            "raw source revision changed",
        )
        role_paths(root, *targets)
        role_preimages(r)
        for pin in [*r["input_pins"], *r["accepted_product_pins"]]:
            need(git_pin(root, root / pin["path"]) == pin, "raw accepted input changed")
        validate_correspondence(
            r,
            read(report_path.parent / "queue.json"),
            read(report_path.parent / "raw.json"),
            read(report_path.parent / "observations.json"),
        )
        check_source_pins(r)
        data = {
            targets[0]: (report_path.parent / "queue.json").read_bytes(),
            targets[1]: (report_path.parent / "raw.json").read_bytes(),
        }
        need(
            sha(data[targets[0]]) == r["queue"]["sha256"]
            and sha(data[targets[1]]) == r["raw_ledger"]["sha256"],
            "raw candidate changed",
        )
        before = {p: p.read_bytes() if p.exists() else None for p in targets}
        done = []
        try:
            for p, b in data.items():
                p.parent.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile("wb", dir=p.parent, delete=False) as f:
                    f.write(b)
                    f.flush()
                    os.fsync(f.fileno())
                    tmp = Path(f.name)
                os.replace(tmp, p)
                done.append(p)
            need(all(p.read_bytes() == b for p, b in data.items()), "raw readback")
        except BaseException:
            for p in reversed(done):
                if before[p] is None:
                    p.unlink(missing_ok=True)
                else:
                    p.write_bytes(before[p])
            raise
    return dict(
        schema_version="nordicnumbers.result-intake-application/v1",
        status="applied",
        ratings_modified=False,
        accepted_input_commit=r["accepted_ski_input_commit"],
        source_report_sha256=expected_sha,
        products={str(p): sha(b) for p, b in data.items()},
    )


def validate_correspondence(report, store, ledger, observations):
    queue.validate_store(store)
    need(
        report["schema_version"] == SCHEMA
        and report["sector"] == "AL"
        and report["status"] == "success",
        "Alpine report schema",
    )
    proof = report["correspondence_validation"]
    need(
        proof["status"] == "passed"
        and proof["normalized_input_sha256"] == sha(enc(observations))
        and proof["queue_sha256"] == sha(enc(store))
        and proof["raw_ledger_sha256"] == sha(enc(ledger)),
        "raw correspondence digest",
    )
    need(
        len(observations)
        == report["source_appearance_count"]
        == len(report["entrants"])
        == proof["source_appearance_count"],
        "complete ordered appearance counts",
    )
    if any(row.get('observation_profile') for row in observations) or 'observation_profile' in report:
        from alpine_result_observations import PROFILE
        need(report.get('observation_profile')==PROFILE and all(row.get('observation_profile')==PROFILE for row in observations),'normalized report accounting profile')
        expected={'resolved_eligible':sum(row['elo_eligible'] for row in observations),'resolved_nonstarter':sum(row['result_status']=='DNS1' for row in observations),'unresolved':sum(row.get('outcome_resolution')=='unresolved' for row in observations)}
        counts=report.get('normalized_outcome_counts')
        need(type(counts) is dict and set(counts)==set(expected) and all(type(v) is int and v>=0 for v in counts.values()),'normalized integer outcome counts')
        need(all(type(report.get(k)) is int and report[k]>=0 for k in ('source_appearance_count','physical_source_occurrence_count','auxiliary_phase_occurrence_count')),'normalized integer appearance counts')
        need(counts==expected and sum(expected.values())==len(observations),'normalized outcome partition')
        need(report.get('source_appearance_count_semantics')=='logical_selected_final_input_observations_after_typed_normalization','normalized logical count semantics')
        need(report.get('physical_source_occurrence_count')==sum(len(row['source_occurrences']) for row in observations),'normalized physical count correspondence')
        summaries={}
        for row in observations:
            n=row['source_normalization']
            need(n.get('profile')==PROFILE and (row['event_id'] not in summaries or summaries[row['event_id']]==n),'normalized event summary correspondence')
            summaries[row['event_id']]=n
        need(report.get('auxiliary_phase_occurrence_count')==sum(n['other_phase_occurrence_count'] for n in summaries.values()),'normalized auxiliary phase count')
    items = {i["item_id"]: i for i in store["items"]}
    for number, (row, entry) in enumerate(zip(observations, report["entrants"]), 1):
        need(
            entry["source_record"] == number and entry["event_key"] == event_key(row),
            "source occurrence order/context",
        )
        need(
            all(
                entry[a] == row[b]
                for a, b in [
                    ("source_label", "name"),
                    ("source_nation", "nation"),
                    ("provider_code", "fis_code"),
                    ("source_sex", "sex"),
                    ("source_sha256", "source_sha256"),
                ]
            ),
            "source metadata changed",
        )
        need(
            entry["native_id"] == (row["fis_competitor_id"] or None),
            "literal native key changed",
        )
        if row.get('observation_profile'):
            from alpine_result_observations import validate_profile_row
            validate_profile_row(row)
            need(all(entry.get(k)==row[k] for k in ('observation_profile','outcome_resolution','source_alternative_count','result_phase','elo_eligible','result_status')),'normalized accounting correspondence')
            if row['outcome_resolution']=='unresolved':
                need(any(e['event_id']==row['event_id'] and e['withheld_from_rating'] for e in report['events']),'normalized unresolved event disposition')
        item = items[entry["queue_item_id"]]
        need(
            any(
                o["occurrence_id"] == entry["occurrence_id"]
                for o in item["occurrences"]
            ),
            "queue occurrence missing",
        )
        occurrence = next(
            o
            for o in item["occurrences"]
            if o["occurrence_id"] == entry["occurrence_id"]
        )
        group = [r for r in observations if r["event_id"] == row["event_id"]]
        event_record = sum(
            r["event_id"] == row["event_id"] for r in observations[:number]
        )
        need(
            occurrence["record"] == entry["event_record"] == event_record
            and occurrence["event_key"] == event_key(row)
            and occurrence["input_sha256"]
            == entry["event_input_sha256"]
            == sha(enc(group)),
            "stable event occurrence binding differs",
        )
    need(
        report["identity_counts"]
        == dict(Counter(e["identity_state"] for e in report["entrants"])),
        "identity count projection",
    )
    need(
        len({e["event_key"] for e in report["events"]}) == len(report["events"]),
        "duplicate event report",
    )
    withheld = {e["event_key"] for e in report["events"] if e["withheld_from_rating"]}
    need(
        report["canonical_rating"]["withheld_input_rows"]
        == sum(r["elo_eligible"] for r in observations if event_key(r) in withheld),
        "withheld count projection",
    )
    need(
        report["canonical_rating"]["eligible_input_rows"]
        == sum(r["elo_eligible"] for r in observations if event_key(r) not in withheld),
        "eligible count projection",
    )
    for row in observations:
        need(
            any(
                c["event_key"] == event_key(row) and row in c["rows"]
                for c in ledger["contexts"]
            ),
            "raw observation missing from ledger",
        )
    return proof


def validate_rating_payload(report, payload, before):
    """Guard unchanged rating builder output, BEFORE ordinary atomic apply."""
    eligible_sexes = {
        e["sex"] for e in report["events"] if not e["withheld_from_rating"]
    }
    blocked = {"M", "L"} - eligible_sexes
    for sex, name in [("M", HISTORIES[0]), ("L", HISTORIES[1])]:
        if sex in blocked:
            need(
                payload[name] == before[name],
                "quarantined chronology candidate changed",
            )
    old = json.loads(before[PRODUCTS[-1]])
    new = json.loads(payload[PRODUCTS[-1]])
    for sex in blocked:
        need(
            [r for r in old["states"] if r["sex"] == sex]
            == [r for r in new["states"] if r["sex"] == sex],
            "quarantined state/prior changed",
        )
        need(
            old["count_history"][sex] == new["count_history"][sex],
            "quarantined count/K authority changed",
        )
        need(
            [r for r in old["events"] if r["sex"] == sex]
            == [r for r in new["events"] if r["sex"] == sex],
            "quarantined accepted event membership changed",
        )
    eligible = {
        r["event_id"] for r in report["events"] if not r["withheld_from_rating"]
    }
    oldkeys = {r["event_id"] for r in old["events"] if "event_id" in r}
    need(
        {r["event_id"] for r in new["events"] if "event_id" in r} - oldkeys == eligible,
        "rating candidate whole event membership differs",
    )
    for name in PRODUCTS[2:4]:
        need(
            payload[name].startswith(before[name]),
            "accepted observation/transition prefix changed",
        )
        added = [
            json.loads(line) for line in payload[name][len(before[name]) :].splitlines()
        ]
        need(
            all(r["event_id"] in eligible and r["sex"] not in blocked for r in added),
            "quarantined observation/transition appended",
        )
    return dict(status="passed", protected_sexes=sorted(blocked))


def verify_current_raw(report_path):
    r = read(report_path)
    check_source_pins(r)
    root = Path(r["git_root"])
    need(
        digest(root / QUEUE_TARGET) == r["queue"]["sha256"]
        and digest(root / RAW_TARGET) == r["raw_ledger"]["sha256"],
        "staged raw products differ from source",
    )
    validate_correspondence(
        r,
        read(root / QUEUE_TARGET),
        read(root / RAW_TARGET),
        read(Path(report_path).parent / "observations.json"),
    )
    return r, root


def verify_promotion(report, source_sha, promotion, application, observations):
    """Bind actual normal promotion/apply to the complete eligible source events."""
    pr = read(Path(promotion) / "report.json")
    ar = read(application)
    need(
        pr["producer_sha256"] == report["rating_producer_sha256"]
        and pr["registry_intake_sha256"] == source_sha,
        "rating/source producer binding differs",
    )
    need(
        ar["status"] == "applied"
        and ar["report_sha256"] == snapshot_report(Path(promotion) / "report.json")
        and len(ar["targets"]) == len(PRODUCTS)
        and set(ar["targets"]) == set(PRODUCTS),
        "actual normal application receipt differs",
    )
    need(
        len(pr["inventory"]) == len(PRODUCTS)
        and {e["target"] for e in pr["inventory"]} == set(PRODUCTS),
        "rating product inventory differs",
    )
    keys = lambda events: sorted(json.loads(e["event_key"])[1:5] for e in events)
    eligible = [e for e in report["events"] if not e["withheld_from_rating"]]
    need(
        pr["event_keys"] == keys(eligible)
        and pr["registry_source_event_keys"] == keys(report["events"]),
        "actual canonical/source event membership differs",
    )
    selected = {e["event_id"] for e in eligible}
    rows = [r for r in observations if r["event_id"] in selected]
    need(
        pr["classified_rows"] == sum(r["result_status"] == "FINISHED" for r in rows)
        and pr["transitions"] == sum(r["elo_eligible"] for r in rows)
        and pr["observations"] == len(rows),
        "actual normal output counts differ from full source cohort",
    )
    return pr


def publish_staged(
    report_path, message, expected_sha, promotion=None, application=None
):
    need(
        snapshot_report(report_path) == expected_sha,
        "publication source report changed",
    )
    r = read(report_path)
    root = Path(r["git_root"])
    with ExitStack() as stack:
        for path in sorted([root / QUEUE_TARGET, root / RAW_TARGET], key=str):
            stack.enter_context(queue.writer_lock(path))
        verify_current_raw(report_path)
        for pin in r["input_pins"]:
            if pin["path"] not in {QUEUE_TARGET, RAW_TARGET}:
                need(
                    git_pin(root, root / pin["path"]) == pin,
                    "accepted source changed before publication",
                )
        if promotion is not None:
            verify_promotion(
                r,
                expected_sha,
                promotion,
                application,
                read(Path(report_path).parent / "observations.json"),
            )
            pr = read(Path(promotion) / "report.json")
            ar = read(application)
            need(
                pr["producer_sha256"] == r["rating_producer_sha256"]
                and ar["status"] == "applied"
                and ar["report_sha256"]
                == snapshot_report(Path(promotion) / "report.json")
                and set(ar["targets"]) == set(PRODUCTS),
                "publication actual rating application differs",
            )
            need(
                all(
                    digest(root / "elo/python/alpine/polars/excel365" / e["target"])
                    == e["candidate_sha256"]
                    for e in pr["inventory"]
                ),
                "publication rating postimage differs",
            )
        else:
            need(
                application is None
                and r["canonical_rating"]["eligible_input_rows"] == 0,
                "publication missing rating application",
            )
            need(
                [
                    git_pin(root, root / pin["path"])
                    for pin in r["accepted_product_pins"]
                ]
                == r["accepted_product_pins"],
                "pending-only accepted product changed",
            )
        need(
            git(root, "rev-parse", "HEAD") == r["accepted_ski_input_commit"],
            "accepted source advanced during build",
        )
        allowed = {
            QUEUE_TARGET,
            RAW_TARGET,
            *(
                "elo/python/alpine/polars/excel365/" + n
                for n in (*PRODUCTS, "races.csv", "weekends.csv")
            ),
        }
        changed = git(root, "diff", "--cached", "--name-only").splitlines()
        need(
            all(
                n in allowed
                or n.startswith("elo/python/alpine/polars/excel365/ranking_standings/")
                for n in changed
            ),
            "unexpected Alpine publication target",
        )
        if not changed:
            return dict(status="no_changes", commit=git(root, "rev-parse", "HEAD"))
        for name in [QUEUE_TARGET, RAW_TARGET]:
            value = (root / name).read_bytes()
            need(
                git(root, "rev-parse", ":" + name)
                == hashlib.sha1(
                    b"blob " + str(len(value)).encode() + b"\0" + value
                ).hexdigest(),
                "staged raw Git bytes differ",
            )
        remote = git(root, "remote", "get-url", "origin")
        need(
            remote.rstrip("/").removesuffix(".git")
            == "https://github.com/syverjohansen/ski",
            "unexpected publication remote",
        )
        git(root, "commit", "-m", message)
        env = dict(
            os.environ,
            GIT_NO_LAZY_FETCH="1",
            GIT_NO_REPLACE_OBJECTS="1",
            GIT_ALLOW_PROTOCOL="https",
            GIT_TERMINAL_PROMPT="0",
        )
        subprocess.run(
            ["git", "-C", str(root), "push", "origin", "HEAD:main"], env=env, check=True
        )
    return dict(status="published", commit=git(root, "rev-parse", "HEAD"))


def finalize(
    *,
    report_path,
    expected_sha,
    published,
    remote,
    accepted,
    output,
    promotion=None,
    application=None,
    raw_application=None,
):
    body = Path(report_path).read_bytes()
    need(sha(body) == expected_sha, "source report changed")
    r, root = verify_current_raw(report_path)
    need(
        published == remote == git(root, "rev-parse", "HEAD"),
        "actual remote publication differs",
    )
    need(
        subprocess.run(
            [
                "git",
                "-C",
                str(root),
                "merge-base",
                "--is-ancestor",
                r["accepted_ski_input_commit"],
                published,
            ],
            env=dict(
                os.environ,
                GIT_NO_LAZY_FETCH="1",
                GIT_ALLOW_PROTOCOL="",
                GIT_NO_REPLACE_OBJECTS="1",
                GIT_TERMINAL_PROMPT="0",
            ),
        ).returncode
        == 0,
        "accepted input ancestry",
    )

    def committed(path):
        return git_pin(root, path)

    need(raw_application is not None, "actual raw application receipt required")
    raw_application_bytes = Path(raw_application).read_bytes()
    raw_receipt = json.loads(raw_application_bytes)
    need(
        raw_receipt["schema_version"] == "nordicnumbers.result-intake-application/v1"
        and raw_receipt["status"] == "applied"
        and raw_receipt["ratings_modified"] is False
        and raw_receipt["accepted_input_commit"] == r["accepted_ski_input_commit"]
        and raw_receipt["source_report_sha256"] == expected_sha,
        "raw application authority differs",
    )
    need(
        raw_receipt["products"]
        == {
            str(root / QUEUE_TARGET): r["queue"]["sha256"],
            str(root / RAW_TARGET): r["raw_ledger"]["sha256"],
        },
        "raw application product inventory differs",
    )
    rawproducts = {
        kind: committed(root / name)
        for kind, name in [("queue", QUEUE_TARGET), ("raw_ledger", RAW_TARGET)]
    }
    histories = [committed(Path(accepted) / n) for n in PRODUCTS]
    if promotion:
        verify_promotion(
            r,
            expected_sha,
            promotion,
            application,
            read(Path(report_path).parent / "observations.json"),
        )
        pr = read(Path(promotion) / "report.json")
        need(
            pr["producer_sha256"] == r["rating_producer_sha256"],
            "rating producer differs",
        )
        ar = read(application)
        need(
            ar["status"] == "applied"
            and ar["report_sha256"]
            == sha((Path(promotion) / "report.json").read_bytes())
            and set(ar["targets"]) == set(PRODUCTS),
            "actual normal application receipt missing/different",
        )
        need(
            all(
                digest(Path(accepted) / e["target"]) == e["candidate_sha256"]
                for e in pr["inventory"]
            ),
            "accepted rating output differs",
        )
        rated = pr["classified_rows"]
    else:
        need(
            application is None and r["canonical_rating"]["eligible_input_rows"] == 0,
            "eligible result lacks actual application",
        )
        need(
            histories == r["accepted_product_pins"],
            "zero-rated accepted products changed",
        )
        rated = 0
    for pin in r["input_pins"]:
        if pin["path"] not in {QUEUE_TARGET, RAW_TARGET}:
            need(
                git_pin(root, root / pin["path"]) == pin,
                "accepted source/identity changed before finalization",
            )
    result = {
        k: r[k]
        for k in [
            "cutoff",
            "coverage_state",
            "identity_counts",
            "source_appearance_count",
            "unique_native_count",
            "events",
            "correspondence_validation",
            "raw_result_context",
        ]
    }
    if r.get('observation_profile'):
        # verify_current_raw already checked the exact known profile/partition.
        result.update({k:r[k] for k in ('observation_profile','source_appearance_count_semantics','physical_source_occurrence_count','auxiliary_phase_occurrence_count','normalized_outcome_counts')})
    result["events"] = [
        dict(
            e,
            raw_state="accepted",
            accepted_history_application="withheld"
            if e["withheld_from_rating"]
            else "normal_application_receipted",
        )
        for e in r["events"]
    ]
    result["raw_result_context"] = {**r["raw_result_context"], "state": "accepted"}
    result.update(
        schema_version=FINAL,
        sector="AL",
        status="success",
        publication_state="published",
        accepted_ski_input_commit=r["accepted_ski_input_commit"],
        source_report_sha256=expected_sha,
        intake_application_sha256=sha(raw_application_bytes),
        published_ski_commit=published,
        observed_remote_commit=remote,
        accepted_intake_products=rawproducts,
        canonical_rating={
            **r["canonical_rating"],
            "rated_accepted_rows": rated,
            "state": "partial"
            if r["canonical_rating"]["withheld_events"] and promotion
            else "pending"
            if r["canonical_rating"]["withheld_events"]
            else "applied",
            "accepted_history_products": [
                dict(p, total_rows=None) for p in histories[:2]
            ],
            "accepted_participation_products": histories[2:],
        },
        complete_context=None,
    )
    Path(output).write_bytes(enc(result))
    return result


def main():
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["apply", "publish", "finalize"])
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--expected-report-sha256")
    p.add_argument("--message")
    p.add_argument("--published")
    p.add_argument("--remote")
    p.add_argument("--accepted", type=Path)
    p.add_argument("--output", type=Path)
    p.add_argument("--promotion", type=Path)
    p.add_argument("--application", type=Path)
    p.add_argument("--raw-application", type=Path)
    a = p.parse_args()
    if a.mode == "apply":
        result = apply_raw(a.report, a.expected_report_sha256)
    elif a.mode == "publish":
        result = publish_staged(
            a.report, a.message, a.expected_report_sha256, a.promotion, a.application
        )
    else:
        result = finalize(
            report_path=a.report,
            expected_sha=a.expected_report_sha256,
            published=a.published,
            remote=a.remote,
            accepted=a.accepted,
            output=a.output,
            promotion=a.promotion,
            application=a.application,
            raw_application=a.raw_application,
        )
    print(json.dumps(result))


if __name__ == "__main__":
    main()
