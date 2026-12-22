"""Nonfatal normal identity intake, raw preservation and complete-event projection.

This module never rates a shrunken field and never constructs athlete state.
Raw acceptance, physical identity, canonical metadata and ratings are separate.
"""

from __future__ import annotations
import argparse, csv, hashlib, io, json, sys, subprocess, os, tempfile
from datetime import date
from contextlib import ExitStack
from collections import Counter, defaultdict
from pathlib import Path
from skijump_results_gap import validate_results_url
import skijump_results_identity as identity

SHARED = Path(__file__).resolve().parents[2] / "ski" / "polars"
if str(SHARED) not in sys.path:
    sys.path.insert(0, str(SHARED))
import athlete_identity_queue as queue

SCHEMA = "nordicnumbers.result-identity-intake/v1"
LEDGER = "nordicnumbers.raw-result-contexts/v1"


def read_csv(raw):
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""))
    rows = list(reader)
    queue.require(
        reader.fieldnames
        and len(reader.fieldnames) == len(set(reader.fieldnames))
        and all(
            None not in row and all(type(value) is str for value in row.values())
            for row in rows
        ),
        "raw normalized CSV shape",
    )
    return reader.fieldnames, rows


def write_csv(path, fields, rows):
    out = io.StringIO(newline="")
    w = csv.DictWriter(out, fieldnames=fields, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    identity._atomic_text(path, out.getvalue())


def event_key(row):
    values = [row.get(k, "") for k in ["date", "sex", "season", "race", "event_kind"]]
    queue.require(all(values), "typed physical event context required")
    source_date, sex, season, race, kind = values
    date.fromisoformat(source_date)
    queue.require(
        sex in {"M", "L", "Mixed"} and kind in {"individual", "team"},
        "unsupported source event context",
    )
    queue.require(
        sex != "Mixed" or kind == "team", "Mixed source context must be a team event"
    )
    queue.require(
        len(season) == 4 and season.isascii() and season.isdigit() and int(season) > 0,
        "explicit source season required",
    )
    queue.require(
        race.isascii() and race.isdigit() and int(race) > 0 and str(int(race)) == race,
        "explicit canonical source local race required",
    )
    # Reuse the normal accepted source contract; an identity exception never
    # waives wrong-sector/cursor/source-event authority.
    native = validate_results_url(row.get("source_url", ""))
    return json.dumps(
        ["JP", *values, native], ensure_ascii=False, separators=(",", ":")
    ), native


def source_pin(path):
    if path is None:
        return dict(path=None, sha256=None)
    path = Path(path)
    return dict(
        path=str(path),
        sha256=queue.digest(path.read_bytes()) if path.exists() else None,
    )


def accepted_git_authority(paths, expected_commit):
    """Ordinary clean accepted checkout proof; never a virtual-path substitute."""
    queue.require(
        type(expected_commit) is str
        and len(expected_commit) == 40
        and all(c in "0123456789abcdef" for c in expected_commit),
        "exact accepted input commit required",
    )
    env = dict(
        os.environ,
        GIT_NO_LAZY_FETCH="1",
        GIT_NO_REPLACE_OBJECTS="1",
        GIT_ALLOW_PROTOCOL="",
        GIT_TERMINAL_PROMPT="0",
    )
    root = Path(
        subprocess.check_output(
            [
                "git",
                "-C",
                str(Path(paths[0]).resolve().parent),
                "rev-parse",
                "--show-toplevel",
            ],
            env=env,
            text=True,
        ).strip()
    )

    def git(*args):
        return subprocess.check_output(
            ["git", "-C", str(root), *args], env=env, text=True
        ).strip()

    queue.require(
        git("rev-parse", "HEAD") == expected_commit, "accepted commit differs"
    )
    records = []
    for source in paths:
        source = Path(source).resolve()
        relative = source.relative_to(root).as_posix()
        queue.require(
            not git("status", "--porcelain", "--", relative),
            "input/source is uncommitted",
        )
        oid = (
            git("rev-parse", expected_commit + ":" + relative)
            if source.exists()
            else None
        )
        records.append(dict(path=relative, git_blob=oid))
    return dict(root=str(root), commit=expected_commit, paths=records)


def result_projection_sha256(rows):
    """Only the provider-body fingerprint is transport provenance, not a result.

    Preserve full raw rows and every source hash separately. All other values,
    row ordering and membership remain exact; changed rank/name/code/year/etc
    is a source-result conflict, never an automatic revision/identity merge.
    The unchanged SJ replay never consumes source_sha256 as a rating input.
    """
    return queue.digest(
        b"".join(
            queue.encoded({k: v for k, v in row.items() if k != "source_sha256"})
            for row in rows
        )
    )


def validate_ledger(ledger):
    queue.require(
        type(ledger) is dict
        and set(ledger) == {"schema_version", "contexts"}
        and ledger["schema_version"] == LEDGER
        and type(ledger["contexts"]) is list,
        "raw context ledger schema",
    )
    seen = set()
    for context in ledger["contexts"]:
        queue.require(
            type(context) is dict
            and set(context)
            == {
                "context_id",
                "event_key",
                "raw_projection_sha256",
                "result_projection_sha256",
                "columns",
                "rows",
                "provenance",
                "identity_complete",
                "source_context_conflict",
                "identity_projection_queue_sha256",
                "consumer_namespace_pending",
            },
            "raw context fields",
        )
        queue.require(
            type(context["columns"]) is list
            and len(context["columns"]) == len(set(context["columns"]))
            and all(type(k) is str for k in context["columns"]),
            "raw columns",
        )
        queue.require(
            type(context["rows"]) is list and context["rows"], "raw context rows"
        )
        for row in context["rows"]:
            queue.require(
                type(row) is dict
                and set(row) == set(context["columns"])
                and all(type(v) is str for v in row.values()),
                "raw context row shape",
            )
            queue.require(
                event_key(row)[0] == context["event_key"], "raw context event differs"
            )
        queue.require(
            context["context_id"]
            == queue.digest(
                queue.encoded([context["event_key"], context["raw_projection_sha256"]])
            )
            and context["context_id"] not in seen,
            "context identity/duplicate",
        )
        queue.require(
            queue.digest(b"".join(queue.encoded(r) for r in context["rows"]))
            == context["raw_projection_sha256"],
            "accepted raw context hash changed",
        )
        queue.require(
            result_projection_sha256(context["rows"])
            == context["result_projection_sha256"],
            "normalized result projection changed",
        )
        seen.add(context["context_id"])
        queue.require(
            type(context["identity_complete"]) is bool
            and type(context["source_context_conflict"]) is bool,
            "context status types",
        )
        queue.require(
            type(context["identity_projection_queue_sha256"]) is str
            and len(context["identity_projection_queue_sha256"]) == 64,
            "context identity projection binding",
        )
        queue.require(
            type(context["provenance"]) is list and context["provenance"],
            "context provenance",
        )
        for proof in context["provenance"]:
            queue.require(
                set(proof) == {"input_sha256", "records"}
                and type(proof["input_sha256"]) is str
                and len(proof["input_sha256"]) == 64,
                "raw provenance hash",
            )
            queue.require(
                type(proof["records"]) is list
                and len(proof["records"]) == len(context["rows"])
                and all(type(n) is int and n >= 1 for n in proof["records"])
                and len(set(proof["records"])) == len(proof["records"]),
                "raw provenance ordered records",
            )
    return ledger


def validate_correspondence(report, store, ledger, raw):
    """Validate current source appearances against durable queue/raw products.

    This is provenance/membership validation, not identity matching, accepted
    history membership, model admission or a second rating-dependency engine.
    """
    queue.validate_store(store)
    validate_ledger(ledger)
    fields, rows = read_csv(raw)
    input_sha = queue.digest(raw)
    entries = report["entrants"]
    queue.require(
        report["schema_version"] == SCHEMA
        and report["source_appearance_count"] == len(rows) == len(entries),
        "source appearance partition differs",
    )
    queue.require(
        [e["source_record"] for e in entries] == list(range(1, len(rows) + 1)),
        "source appearance order differs",
    )
    queue.require(
        input_sha == report["raw_result_context"]["sha256"],
        "normalized source fingerprint differs",
    )
    queue_sha = queue.digest(queue.encoded(store))
    ledger_sha = queue.digest(queue.encoded(ledger))
    queue.require(
        queue_sha == report["queue"]["sha256"]
        and ledger_sha == report["raw_ledger"]["sha256"],
        "intake products differ from source projection",
    )
    items = {item["item_id"]: item for item in store["items"]}
    groups = defaultdict(list)
    for number, (row, entry) in enumerate(zip(rows, entries), 1):
        ek, native_event = event_key(row)
        groups[ek].append(number)
        facts = {
            "event_key": ek,
            "source_native_event_id": native_event,
            "sector": "JP",
            "provider": "FIS",
            "source_sex": row["sex"],
            "native_id": row.get("fis_competitor_id") or None,
            "provider_code": row.get("fis_code", ""),
            "source_label": row.get("name", ""),
            "source_nation": row.get("nation", ""),
            "source_year": row.get("birth_year", ""),
            "source_year_status": queue.reported_year_status(row.get("birth_year", "")),
            "source_url": row.get("source_url") or None,
            "source_sha256": row.get("source_sha256") or None,
        }
        queue.require(
            all(entry[k] == value for k, value in facts.items()),
            "source appearance facts changed",
        )
        item = items.get(entry["queue_item_id"])
        queue.require(item is not None, "source occurrence queue item missing")
        key = item["identity_key"]
        queue.require(
            (key["sector"], key["provider"], key["native_id"])
            == ("JP", "FIS", row.get("fis_competitor_id", "")),
            "source occurrence provider key differs",
        )
        queue.require(
            key["sex"] == row["sex"]
            if row["sex"] in {"M", "L"}
            else key["sex"] in {"M", "L", ""},
            "source occurrence sex namespace differs",
        )
        if not key["native_id"]:
            queue.require(
                key["source_locator"] == dict(sha256=input_sha, record=number),
                "source locator differs",
            )
        occurrence = next(
            (
                o
                for o in item["occurrences"]
                if o["occurrence_id"] == entry["occurrence_id"]
            ),
            None,
        )
        queue.require(
            occurrence is not None
            and all(
                occurrence[k] == v
                for k, v in dict(
                    event_key=ek,
                    record=number,
                    input_sha256=input_sha,
                    source_sha256=entry["source_sha256"],
                ).items()
            ),
            "source occurrence provenance missing or changed",
        )
        observation = next(
            (
                o
                for o in item["observations"]
                if queue.digest(queue.encoded(o)) == occurrence["observation_sha256"]
            ),
            None,
        )
        queue.require(
            observation is not None
            and all(
                observation[k] == entry[v]
                for k, v in {
                    "source_label": "source_label",
                    "source_nation": "source_nation",
                    "source_year": "source_year",
                    "provider_code": "provider_code",
                }.items()
            ),
            "source occurrence observation differs",
        )
        queue.require(
            entry["reason"] in item["reasons"]
            and all(c in item["candidates"] for c in entry["candidates"]),
            "source review evidence missing",
        )
        queue.require(
            entry["identity_state"] in {"known", "unresolved", "conflict"}
            and type(entry["canonical_application_ready"]) is bool,
            "identity disposition shape differs",
        )
        queue.require(
            entry["history_state"] == "unchecked"
            and entry["model_admission"] == "pending",
            "intake cannot confer history or model admission",
        )
        if entry["identity_state"] != "known":
            queue.require(
                entry["canonical_local_id"] is None
                and entry["source_role"] is None
                and not entry["canonical_application_ready"],
                "pending identity fabricated canonical actor",
            )
    events = {e["event_key"]: e for e in report["events"]}
    queue.require(
        set(events) == set(groups) and len(events) == len(report["events"]),
        "event projection partition differs",
    )
    withheld = 0
    expected_events = []
    for ek, records in groups.items():
        projection = [rows[n - 1] for n in records]
        raw_sha = queue.digest(b"".join(queue.encoded(row) for row in projection))
        event = events[ek]
        context = next(
            (
                c
                for c in ledger["contexts"]
                if c["event_key"] == ek and c["raw_projection_sha256"] == raw_sha
            ),
            None,
        )
        queue.require(
            context is not None
            and context["columns"] == fields
            and dict(input_sha256=input_sha, records=records) in context["provenance"],
            "durable raw source membership missing",
        )
        queue.require(
            context["identity_projection_queue_sha256"] == queue_sha
            and event["raw_observation_projection_sha256"] == raw_sha
            and event["raw_count"] == len(records),
            "event provenance projection differs",
        )
        queue.require(
            event["canonical_known_count"]
            == sum(entries[n - 1]["identity_state"] == "known" for n in records)
            and event["canonical_application_pending_count"]
            == sum(not entries[n - 1]["canonical_application_ready"] for n in records),
            "event disposition counts differ",
        )
        identity_complete = all(
            entries[n - 1]["canonical_application_ready"] for n in records
        )
        source_conflict = (
            len(
                {
                    c["result_projection_sha256"]
                    for c in ledger["contexts"]
                    if c["event_key"] == ek
                }
            )
            > 1
        )
        local_keys = [
            entries[n - 1]["canonical_local_id"]
            for n in records
            if entries[n - 1]["canonical_application_ready"]
        ]
        namespace_pending = len(local_keys) != len(set(local_keys))
        queue.require(
            context["identity_complete"] == identity_complete
            and context["source_context_conflict"] == source_conflict
            and context["consumer_namespace_pending"] == namespace_pending,
            "current raw identity/result view differs",
        )
        direct = not identity_complete or source_conflict or namespace_pending
        reason = (
            (
                "source_context_conflict"
                if source_conflict
                else "identity_pending"
                if any(entries[n - 1]["identity_state"] != "known" for n in records)
                else "canonical_consumer_namespace_pending"
                if namespace_pending
                else "canonical_metadata_pending"
            )
            if direct
            else None
        )
        expected_events.append(
            dict(
                event,
                withheld_from_rating=direct,
                withheld_reason=reason,
                canonical_rating_state="pending" if direct else "ready",
            )
        )
        if event["canonical_application_pending_count"]:
            queue.require(
                event["withheld_from_rating"] is True,
                "incomplete canonical field projected for rating",
            )
        if event["withheld_from_rating"]:
            withheld += len(records)
    expected_blocked = quarantine_rating_dependencies(
        expected_events, ledger["contexts"], report["cutoff"]
    )
    queue.require(
        expected_blocked == report["canonical_rating"]["blocked_season_sex_components"]
        and all(
            (event["withheld_from_rating"], event["withheld_reason"])
            == (expected["withheld_from_rating"], expected["withheld_reason"])
            for event, expected in zip(report["events"], expected_events)
        ),
        "rating dependency projection differs",
    )
    queue.require(
        report["canonical_rating"]["withheld_input_rows"] == withheld
        and report["canonical_rating"]["eligible_input_rows"] == len(rows) - withheld,
        "canonical projection row accounting differs",
    )
    return dict(
        schema_version="nordicnumbers.identity-intake-correspondence/v1",
        status="passed",
        source_appearances=len(rows),
        current_occurrences=len(entries),
        queue_sha256=queue_sha,
        raw_ledger_sha256=ledger_sha,
        normalized_input_sha256=input_sha,
        blocked_season_sex_components=expected_blocked,
    )


def approved_for_mapper(store):
    approved = {}
    for item in store["items"]:
        key = item["identity_key"]
        if (
            (key["sector"], key["provider"]) != ("JP", "FIS")
            or not key["native_id"]
            or key["sex"] not in {"M", "L"}
        ):
            continue
        decisions = [d for d in store["decisions"] if d["item_id"] == item["item_id"]]
        if not decisions or decisions[-1]["action"] != "approve":
            continue
        b = decisions[-1]["binding"]
        native = key["native_id"]
        mapped = dict(
            sex=b["sex"],
            canonical_athlete_id=b["local_id"],
            fis_code=b["provider_code"],
        )
        if native in approved and approved[native] != mapped:
            raise ValueError("queue has conflicting approved provider keys")
        approved[native] = mapped
    return approved


def rating_components(event):
    """Actual SJ source sex and original per-sex season-count/prior dependency."""
    queue.require(
        type(event["season"]) is str
        and len(event["season"]) == 4
        and event["season"].isascii()
        and event["season"].isdigit(),
        "explicit season required",
    )
    sexes = {"M", "L"} if event["sex"] == "Mixed" else {event["sex"]}
    queue.require(sexes <= {"M", "L"}, "unsupported source event sex")
    return {(str(event["season"]), sex) for sex in sexes}


def quarantine_rating_dependencies(events, contexts, cutoff):
    # An omitted event changes season_k's mapped counts and subsequent priors.
    # Keep the original whole affected component; never rate a reduced field.
    blocked = set()
    for context in contexts:
        values = json.loads(context["event_key"])
        source = dict(date=values[1], sex=values[2], season=values[3])
        if cutoff and source["date"] > cutoff:
            continue
        if (
            not context.get("identity_complete", False)
            or context.get("source_context_conflict", False)
            or context.get("consumer_namespace_pending", False)
        ):
            blocked |= rating_components(source)
    edges = [rating_components(e) for e in events if e["sex"] == "Mixed"]
    candidates = (
        set().union(*(rating_components(e) for e in events)) if events else set()
    )
    while True:
        before = set(blocked)
        # An unresolved older season also withholds subsequent priors/rollovers.
        # Never initialize the newer season from an incomplete earlier stream.
        for season, sex in candidates:
            if any(
                s == sex and int(old_season) <= int(season) for old_season, s in blocked
            ):
                blocked.add((season, sex))
        for edge in edges:
            if blocked & edge:
                blocked |= edge
        if before == blocked:
            break
    for event in events:
        if not event["withheld_from_rating"] and rating_components(event) & blocked:
            event["withheld_from_rating"] = True
            event["withheld_reason"] = "coupled_rating_season_pending"
            event["canonical_rating_state"] = "pending"
    return sorted([list(k) for k in blocked])


def map_intake(
    *,
    results,
    men_history,
    ladies_history,
    aliases_path,
    output_dir,
    queue_input=None,
    raw_ledger_input=None,
    registry_path=None,
    athlete_registry_path=None,
    cutoff=None,
    accepted_ski_commit=None,
    accepted_dir=None,
):
    results = Path(results)
    output = Path(output_dir)
    if athlete_registry_path is None:
        sibling = Path(men_history).parent / "athlete_registry.csv"
        athlete_registry_path = sibling if sibling.is_file() else None
    queue.require(not output.exists(), "new intake output directory required")
    inputs = [
        results,
        Path(men_history),
        Path(ladies_history),
        Path(aliases_path),
        *[
            Path(p)
            for p in [
                queue_input,
                raw_ledger_input,
                registry_path,
                athlete_registry_path,
            ]
            if p is not None
        ],
    ]
    identity._validate_output_dir(output, inputs)
    raw = results.read_bytes()
    fields, rows = read_csv(raw)
    queue.require(rows, "empty acquisition is handled by normal gap path, not intake")
    queue.require(type(cutoff) is str and bool(cutoff), "explicit cutoff required")
    date.fromisoformat(cutoff)
    queue.require(
        all(date.fromisoformat(r["date"]) <= date.fromisoformat(cutoff) for r in rows),
        "input contains event beyond declared cutoff",
    )
    producer_paths = [
        Path(__file__),
        Path(identity.__file__),
        Path(queue.__file__),
        Path(__file__).with_name("skijump_results_acquire.py"),
        Path(__file__).with_name("skijump_results_gap.py"),
        Path(identity.__file__).with_name("skijump_identity_history.py"),
        SHARED / "cross_country_athlete_registry.py",
        SHARED / "cross_country_prediction_sources.py",
    ]
    accepted_paths = [
        Path(men_history),
        Path(ladies_history),
        Path(aliases_path),
        *producer_paths,
        *[
            Path(p)
            for p in [
                queue_input,
                raw_ledger_input,
                registry_path,
                athlete_registry_path,
            ]
            if p is not None
        ],
    ]
    history_inputs = (
        [Path(accepted_dir) / name for name in sorted(HISTORY_FILES)]
        if accepted_dir is not None
        else []
    )
    git_authority = (
        accepted_git_authority([*accepted_paths, *history_inputs], accepted_ski_commit)
        if accepted_ski_commit is not None
        else None
    )
    history_authority = []
    if git_authority and history_inputs:
        for path in history_inputs:
            relative = (
                path.resolve().relative_to(Path(git_authority["root"])).as_posix()
            )
            proof = next(p for p in git_authority["paths"] if p["path"] == relative)
            queue.require(
                proof["git_blob"] is not None, "accepted history product missing"
            )
            history_authority.append(dict(name=path.name, **proof))
    producers = [
        dict(path=str(p.resolve()), sha256=queue.digest(p.read_bytes()))
        for p in producer_paths
    ]
    store = (
        queue.load_store(queue_input)
        if queue_input is not None
        else queue.empty_store()
    )
    ledger = (
        json.loads(Path(raw_ledger_input).read_bytes())
        if raw_ledger_input is not None and Path(raw_ledger_input).exists()
        else dict(schema_version=LEDGER, contexts=[])
    )
    validate_ledger(ledger)
    seen = {c["context_id"] for c in ledger["contexts"]}
    output.mkdir(parents=True)
    original = identity.map_identities(
        results=results,
        men_history=Path(men_history),
        ladies_history=Path(ladies_history),
        aliases_path=Path(aliases_path),
        output_dir=output / "identity",
        registry_path=registry_path,
        athlete_registry_path=athlete_registry_path,
        allow_network=False,
        review_names_only=True,
        defer_identity_conflicts=True,
        reviewed_queue_bindings=approved_for_mapper(store),
    )
    mapped_fields, mapped = read_csv(
        (output / "identity/mapped_results.csv").read_bytes()
    )
    queue.require(
        len(rows) == len(mapped)
        and all(
            {k: r[k] for k in fields} == {k: m[k] for k in fields}
            for r, m in zip(rows, mapped)
        ),
        "normal mapper lost/reordered raw occurrences",
    )
    input_sha = queue.digest(raw)
    pending_by_record = {
        int(key): value for key, value in original["pending_occurrences"].items()
    }
    groups = defaultdict(list)
    entrants = []
    for record, (r, m) in enumerate(zip(rows, mapped), 1):
        ek, native_event = event_key(r)
        groups[ek].append(record - 1)
        native = r.get("fis_competitor_id", "")
        sex = m.get("canonical_sex") or (
            r.get("sex") if r.get("sex") in {"M", "L"} else ""
        )
        key = queue.identity_key(
            sector="JP",
            provider="FIS",
            sex=sex,
            native_id=native,
            source_locator=None if native else dict(sha256=input_sha, record=record),
        )
        problem = pending_by_record.get(record, {})
        reason = problem.get("reason") or (
            "accepted_provider_binding"
            if m.get("canonical_athlete_id")
            else "missing_native_identifier"
        )
        known_pending = original.get("pending_known_bindings", {}).get(
            native or f"source-record:{record + 1}"
        )
        state = (
            "known"
            if m.get("canonical_athlete_id")
            else "conflict"
            if reason.startswith("identity_conflict:")
            else "known"
            if known_pending
            else "unresolved"
        )
        local = (
            (m.get("canonical_athlete_id") or (known_pending or {}).get("local_id"))
            if state == "known"
            else None
        )
        candidates = (
            problem.get("candidate_identities", "").split(";")
            if problem.get("candidate_identities")
            else []
        )
        if local:
            candidates.append(
                dict(
                    sex=(known_pending or {}).get("sex") or m.get("canonical_sex"),
                    local_id=local,
                    source_role="canonical_local",
                    basis="existing_accepted_binding",
                )
            )
        evidence = dict(
            url=r.get("source_url") or None,
            source_hash_role="provider_body" if r.get("source_sha256") else "unknown",
            parser_binding_sha256=None,
            captured_at=r.get("captured_at") or None,
        )
        store, iid, occurrence = queue.upsert_occurrence(
            store,
            key=key,
            event_key=ek,
            record=record,
            input_sha256=input_sha,
            source_sha256=r.get("source_sha256") or None,
            source_label=r.get("name", ""),
            source_nation=r.get("nation", ""),
            source_year=r.get("birth_year", ""),
            provider_code=r.get("fis_code", ""),
            evidence=evidence,
            identity_state=state,
            reason=reason,
            candidates=candidates,
        )
        entrants.append(
            dict(
                source_record=record,
                event_key=ek,
                source_native_event_id=native_event,
                sector="JP",
                provider="FIS",
                source_sex=r.get("sex", ""),
                native_id=native or None,
                provider_code=r.get("fis_code", ""),
                queue_item_id=iid,
                occurrence_id=occurrence,
                canonical_local_id=local or None,
                canonical_sex=m.get("canonical_sex")
                or (known_pending or {}).get("sex"),
                source_role="canonical_local" if local else None,
                source_label=r.get("name", ""),
                source_nation=r.get("nation", ""),
                source_year=r.get("birth_year", ""),
                source_year_status=queue.reported_year_status(r.get("birth_year", "")),
                source_url=r.get("source_url") or None,
                source_sha256=r.get("source_sha256") or None,
                canonical_name=m.get("canonical_name") or None,
                canonical_nation=m.get("canonical_nation") or None,
                identity_state=state,
                reason=reason,
                candidates=candidates,
                history_state="unchecked",
                model_admission="pending",
                canonical_application_ready=bool(m.get("canonical_athlete_id")),
            )
        )
    # Current-batch conflict severity is independent of source row order. A
    # later valid observation must not erase an earlier conflicting occurrence.
    states_by_item = defaultdict(set)
    for entrant in entrants:
        states_by_item[entrant["queue_item_id"]].add(entrant["identity_state"])
    for item in store["items"]:
        states = states_by_item.get(item["item_id"])
        if states:
            item["identity_state"] = (
                "conflict"
                if "conflict" in states
                else "unresolved"
                if "unresolved" in states
                else "known"
            )
    event_reports = []
    ready = []
    withheld = []
    for ek, indices in groups.items():
        event_rows = [rows[i] for i in indices]
        projection = b"".join(queue.encoded(r) for r in event_rows)
        projection_sha = queue.digest(projection)
        cid = queue.digest(queue.encoded([ek, projection_sha]))
        prior = [c for c in ledger["contexts"] if c["event_key"] == ek]
        result_sha = result_projection_sha256(event_rows)
        source_conflict = any(
            c["result_projection_sha256"] != result_sha for c in prior
        )
        if cid not in seen:
            ledger["contexts"].append(
                dict(
                    context_id=cid,
                    event_key=ek,
                    raw_projection_sha256=projection_sha,
                    result_projection_sha256=result_sha,
                    columns=fields,
                    rows=event_rows,
                    provenance=[
                        dict(input_sha256=input_sha, records=[i + 1 for i in indices])
                    ],
                )
            )
            seen.add(cid)
        else:
            context = next(c for c in ledger["contexts"] if c["context_id"] == cid)
            proof = dict(input_sha256=input_sha, records=[i + 1 for i in indices])
            if proof not in context["provenance"]:
                context["provenance"].append(proof)
        # The unchanged SJ replay currently guards event membership with untyped
        # local numbers. Preserve correct typed identities, but withhold this
        # consumer-incompatible event rather than conflating M/L actor numbers.
        canonical_keys = [
            mapped[i]["canonical_athlete_id"]
            for i in indices
            if mapped[i].get("canonical_athlete_id")
        ]
        consumer_namespace_pending = len(canonical_keys) != len(set(canonical_keys))
        complete = (
            all(entrants[i]["canonical_application_ready"] for i in indices)
            and not source_conflict
            and not consumer_namespace_pending
        )
        for context in ledger["contexts"]:
            if context["event_key"] == ek:
                context["source_context_conflict"] = source_conflict
                if context["result_projection_sha256"] == result_sha:
                    # Resolve the same exact normalized observations at every
                    # retained capture vintage; raw rows/hashes never change.
                    context["identity_complete"] = all(
                        entrants[i]["canonical_application_ready"] for i in indices
                    )
                    context["consumer_namespace_pending"] = consumer_namespace_pending
                    context["identity_projection_queue_sha256"] = queue.digest(
                        queue.encoded(store)
                    )
        (ready if complete else withheld).extend(indices)
        first = event_rows[0]
        native_event = entrants[indices[0]]["source_native_event_id"]
        known = sum(entrants[i]["identity_state"] == "known" for i in indices)
        event_reports.append(
            dict(
                event_key=ek,
                source_native_id=native_event,
                date=first["date"],
                sex=first["sex"],
                season=first["season"],
                local_race=first["race"],
                event_kind=first["event_kind"],
                stage=first.get("stage") or None,
                raw_state="normalized_candidate",
                raw_observation_projection_sha256=projection_sha,
                normalized_result_projection_sha256=result_sha,
                ignored_transport_fields=["source_sha256"],
                raw_count=len(indices),
                canonical_known_count=known,
                canonical_application_pending_count=sum(
                    not entrants[i]["canonical_application_ready"] for i in indices
                ),
                source_context_conflict=source_conflict,
                withheld_from_rating=not complete,
                withheld_reason=None
                if complete
                else "source_context_conflict"
                if source_conflict
                else "identity_pending"
                if any(entrants[i]["identity_state"] != "known" for i in indices)
                else "canonical_consumer_namespace_pending"
                if consumer_namespace_pending
                else "canonical_metadata_pending",
                canonical_rating_state="ready" if complete else "pending",
                parser_binding_sha256=None,
                phase_binding_sha256=None,
                accepted_at=None,
                complete_context=None,
                accepted_history_application="not_run",
            )
        )
    blocked_components = quarantine_rating_dependencies(
        event_reports, ledger["contexts"], cutoff
    )
    ready = []
    withheld = []
    for event in event_reports:
        (withheld if event["withheld_from_rating"] else ready).extend(
            groups[event["event_key"]]
        )
    ready.sort()
    withheld.sort()
    write_csv(
        output / "canonical_rating_results.csv",
        mapped_fields,
        [mapped[i] for i in ready],
    )
    (output / "raw_results.csv").write_bytes(raw)
    queue.validate_store(store)
    validate_ledger(ledger)
    queue_raw = queue.encoded(store)
    ledger_raw = queue.encoded(ledger)
    (output / "identity_queue.json").write_bytes(queue_raw)
    (output / "raw_contexts.json").write_bytes(ledger_raw)
    counts = Counter(r["identity_state"] for r in entrants)
    coverage = (
        "identity_pending"
        if any(e["identity_state"] != "known" for e in entrants)
        else "canonical_pending"
        if withheld
        else "canonical_ready"
    )
    report = dict(
        schema_version=SCHEMA,
        status="success",
        publication_state="candidate_not_published",
        coverage_state=coverage,
        cutoff=cutoff,
        accepted_ski_input_commit=accepted_ski_commit,
        identity_counts=dict(counts),
        source_appearance_count=len(rows),
        unique_native_count=len(
            {r.get("fis_competitor_id") for r in rows if r.get("fis_competitor_id")}
        ),
        source_claim_count=sum(not r.get("fis_competitor_id") for r in rows),
        raw_result_context=dict(
            state="normalized_candidate",
            path="raw_results.csv",
            sha256=input_sha,
            row_count=len(rows),
            complete_context=None,
        ),
        queue=dict(
            path="identity_queue.json",
            sha256=queue.digest(queue_raw),
            item_count=len(store["items"]),
            pending_item_count=sum(
                i["identity_state"] != "known" for i in store["items"]
            ),
        ),
        raw_ledger=dict(
            path="raw_contexts.json",
            sha256=queue.digest(ledger_raw),
            context_count=len(ledger["contexts"]),
        ),
        canonical_rating=dict(
            state="pending" if not ready else "partial" if withheld else "ready",
            path="canonical_rating_results.csv",
            sha256=queue.digest((output / "canonical_rating_results.csv").read_bytes()),
            eligible_input_rows=len(ready),
            withheld_input_rows=len(withheld),
            eligible_events=sum(not e["withheld_from_rating"] for e in event_reports),
            withheld_events=sum(e["withheld_from_rating"] for e in event_reports),
            blocked_season_sex_components=blocked_components,
            rated_accepted_rows=None,
            accepted_history_products=[],
        ),
        events=event_reports,
        entrants=entrants,
        input_authorities=dict(
            results=source_pin(results),
            queue=source_pin(queue_input),
            raw_ledger=source_pin(raw_ledger_input),
        ),
        accepted_histories_modified=False,
        accepted_history_git_inputs=history_authority,
        accepted_git_authority=git_authority,
        producer_bindings=producers,
    )
    report["correspondence_validation"] = validate_correspondence(
        report, store, ledger, raw
    )
    (output / "report.json").write_bytes(queue.encoded(report))
    return report


def apply_intake(
    *, report_path, expected_report_sha256, queue_target, ledger_target, receipt_path
):
    """Hold all target writer locks through validation, write and rollback.

    Review atomic_update uses the identical queue lock. Deterministic ordering
    also serializes concurrent two-product intake applications without deadlock.
    """
    targets = [Path(queue_target), Path(ledger_target)]
    queue.require(all(not p.is_symlink() for p in targets), "accepted target symlink")
    queue.require(
        len({p.resolve() for p in targets}) == 2,
        "distinct exact queue/raw targets required",
    )
    with ExitStack() as locks:
        for target in sorted(targets, key=lambda p: str(p.resolve())):
            locks.enter_context(queue.writer_lock(target))
        return _apply_intake_locked(
            report_path=report_path,
            expected_report_sha256=expected_report_sha256,
            queue_target=queue_target,
            ledger_target=ledger_target,
            receipt_path=receipt_path,
        )


def _apply_intake_locked(
    *, report_path, expected_report_sha256, queue_target, ledger_target, receipt_path
):
    """Apply only queue/raw products with CAS and rollback; never ratings/history."""
    report_path = Path(report_path)
    raw = report_path.read_bytes()
    queue.require(queue.digest(raw) == expected_report_sha256, "intake report changed")
    report = json.loads(raw)
    queue.require(
        report["schema_version"] == SCHEMA
        and report["status"] == "success"
        and report["publication_state"] == "candidate_not_published",
        "candidate report schema/state",
    )
    authority = report["accepted_git_authority"]
    queue.require(authority is not None, "native accepted Git proof required for apply")
    source = report["input_authorities"]["results"]
    queue.require(
        source["path"] is not None and source_pin(source["path"]) == source,
        "normalized raw input changed before intake apply",
    )
    for producer in report["producer_bindings"]:
        queue.require(
            queue.digest(Path(producer["path"]).read_bytes()) == producer["sha256"],
            "intake producer changed",
        )
    source_paths = [Path(authority["root"]) / r["path"] for r in authority["paths"]]
    queue.require(
        accepted_git_authority(source_paths, authority["commit"]) == authority,
        "accepted source/input Git binding changed",
    )
    targets = [
        (Path(queue_target), report["input_authorities"]["queue"], report["queue"]),
        (
            Path(ledger_target),
            report["input_authorities"]["raw_ledger"],
            report["raw_ledger"],
        ),
    ]
    before = {}
    payload = {}
    for target, source, candidate in targets:
        queue.require(
            source["path"] is not None
            and target.resolve() == Path(source["path"]).resolve(),
            "exact input/target path binding required",
        )
        queue.require(
            not target.is_symlink()
            and target.resolve().is_relative_to(Path(authority["root"]).resolve()),
            "accepted target namespace",
        )
        original = target.read_bytes() if target.exists() else None
        queue.require(
            (queue.digest(original) if original is not None else None)
            == source["sha256"],
            "accepted intake preimage changed",
        )
        value = (report_path.parent / candidate["path"]).read_bytes()
        queue.require(
            queue.digest(value) == candidate["sha256"], "candidate product changed"
        )
        before[target] = original
        payload[target] = value
    queue.require(
        len(payload) == 2
        and Path(queue_target).resolve() != Path(ledger_target).resolve(),
        "distinct exact queue/raw targets required",
    )
    proof = validate_correspondence(
        report,
        json.loads(payload[Path(queue_target)]),
        json.loads(payload[Path(ledger_target)]),
        Path(report["input_authorities"]["results"]["path"]).read_bytes(),
    )
    queue.require(
        proof == report["correspondence_validation"],
        "intake correspondence receipt differs",
    )
    applied = []
    try:
        for target, value in payload.items():
            target.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(
                "wb", dir=target.parent, delete=False
            ) as f:
                temporary = Path(f.name)
                f.write(value)
                f.flush()
                os.fsync(f.fileno())
            try:
                os.replace(temporary, target)
            finally:
                temporary.unlink(missing_ok=True)
            applied.append(target)
        queue.require(
            all(target.read_bytes() == value for target, value in payload.items()),
            "intake postimage mismatch",
        )
        receipt = dict(
            schema_version="nordicnumbers.result-intake-application/v1",
            status="applied",
            report_sha256=expected_report_sha256,
            accepted_input_commit=authority["commit"],
            products=[
                dict(path=str(t), sha256=queue.digest(v), bytes=len(v))
                for t, v in payload.items()
            ],
            ratings_modified=False,
        )
        receipt_path = Path(receipt_path)
        queue.require(not receipt_path.exists(), "new application receipt required")
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        receipt_path.write_bytes(queue.encoded(receipt))
        return receipt
    except BaseException:
        for target in reversed(applied):
            old = before[target]
            if old is None:
                target.unlink(missing_ok=True)
            else:
                with tempfile.NamedTemporaryFile(
                    "wb", dir=target.parent, delete=False
                ) as f:
                    temporary = Path(f.name)
                    f.write(old)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(temporary, target)
        raise


HISTORY_FILES = {
    "men_chrono.csv",
    "ladies_chrono.csv",
    "men_team_chrono.csv",
    "ladies_team_chrono.csv",
    "mixed_team_chrono.csv",
}
PUBLICATION_SCHEMA = "nordicnumbers.result-intake-publication/v1"


def guard_rating_candidate(
    *,
    report_path,
    expected_report_sha256,
    promotion_report_path,
    expected_promotion_sha256,
    accepted_dir,
    intake_application_path,
):
    """Stop a coupled-component mutation BEFORE the unchanged rating apply.

    Hashes candidate bytes only; no rating formula, state constructor or numeric
    interpretation. The normal apply keeps all its original independent guards.
    """
    report_path = Path(report_path)
    raw = report_path.read_bytes()
    queue.require(
        queue.digest(raw) == expected_report_sha256,
        "intake report changed before rating guard",
    )
    report = json.loads(raw)
    queue.require(
        report["schema_version"] == SCHEMA
        and report["publication_state"] == "candidate_not_published"
        and report["canonical_rating"]["eligible_input_rows"] > 0,
        "nonempty canonical projection required",
    )
    authority = report["accepted_git_authority"]
    queue.require(authority is not None, "native accepted source proof required")
    root = Path(authority["root"])
    env = dict(
        os.environ,
        GIT_NO_LAZY_FETCH="1",
        GIT_NO_REPLACE_OBJECTS="1",
        GIT_ALLOW_PROTOCOL="",
        GIT_TERMINAL_PROMPT="0",
    )

    def git(*args):
        return subprocess.check_output(
            ["git", "-C", str(root), *args], env=env, text=True
        ).strip()

    for producer in report["producer_bindings"]:
        path = Path(producer["path"])
        relative = path.resolve().relative_to(root.resolve()).as_posix()
        queue.require(
            not git("status", "--porcelain", "--", relative)
            and queue.digest(path.read_bytes()) == producer["sha256"],
            "rating guard source changed",
        )
    application = json.loads(Path(intake_application_path).read_bytes())
    queue.require(
        application["schema_version"] == "nordicnumbers.result-intake-application/v1"
        and application["status"] == "applied"
        and application["report_sha256"] == expected_report_sha256,
        "raw application/source report binding differs before rating",
    )
    expected_products = {
        str(Path(report["input_authorities"][kind]["path"])): report[field]["sha256"]
        for kind, field in [("queue", "queue"), ("raw_ledger", "raw_ledger")]
    }
    queue.require(
        len(application["products"]) == 2
        and {x["path"]: x["sha256"] for x in application["products"]}
        == expected_products,
        "raw application products differ before rating",
    )
    bodies = {}
    for name, expected in expected_products.items():
        path = Path(name)
        relative = path.resolve().relative_to(root.resolve()).as_posix()
        value = path.read_bytes()
        queue.require(
            not git("status", "--porcelain", "--", relative)
            and queue.digest(value) == expected,
            "raw accepted product changed before rating",
        )
        queue.require(
            git("rev-parse", "HEAD:" + relative)
            == hashlib.sha1(
                ("blob " + str(len(value)) + "\0").encode() + value
            ).hexdigest(),
            "raw accepted product Git binding differs",
        )
        bodies[name] = value
    proof = validate_correspondence(
        report,
        json.loads(bodies[report["input_authorities"]["queue"]["path"]]),
        json.loads(bodies[report["input_authorities"]["raw_ledger"]["path"]]),
        (report_path.parent / report["raw_result_context"]["path"]).read_bytes(),
    )
    queue.require(
        proof == report["correspondence_validation"],
        "raw source correspondence differs before rating",
    )
    promotion_report_path = Path(promotion_report_path)
    promotion_raw = promotion_report_path.read_bytes()
    queue.require(
        queue.digest(promotion_raw) == expected_promotion_sha256,
        "normal promotion report changed",
    )
    promotion = json.loads(promotion_raw)
    queue.require(
        promotion["schema_version"] == "nordicnumbers.skijump-results-promotion/v1"
        and promotion["status"] == "promotion_candidate"
        and set(promotion["outputs"]) == HISTORY_FILES,
        "normal promotion inventory differs",
    )
    replay_ref = promotion["source_replay_report"]
    replay_raw = Path(replay_ref["file"]).read_bytes()
    queue.require(
        queue.digest(replay_raw) == replay_ref["sha256"], "normal replay report changed"
    )
    replay = json.loads(replay_raw)
    mapped = (report_path.parent / report["canonical_rating"]["path"]).resolve()
    queue.require(
        queue.digest(mapped.read_bytes()) == report["canonical_rating"]["sha256"]
        and replay["input_sha256"].get(str(mapped))
        == report["canonical_rating"]["sha256"],
        "normal rating input is not the complete projected components",
    )
    initial = {h["name"]: h for h in report["accepted_history_git_inputs"]}
    queue.require(set(initial) == HISTORY_FILES, "five initial history roles required")
    blocked = {
        sex
        for season, sex in report["canonical_rating"]["blocked_season_sex_components"]
    }
    protected = (
        ({"men_chrono.csv", "men_team_chrono.csv"} if "M" in blocked else set())
        | ({"ladies_chrono.csv", "ladies_team_chrono.csv"} if "L" in blocked else set())
        | ({"mixed_team_chrono.csv"} if blocked else set())
    )
    for name in sorted(HISTORY_FILES):
        path = Path(accepted_dir) / name
        relative = path.resolve().relative_to(root.resolve()).as_posix()
        queue.require(
            relative == initial[name]["path"]
            and not git("status", "--porcelain", "--", relative)
            and git("rev-parse", "HEAD:" + relative) == initial[name]["git_blob"],
            "accepted history drifted before rating apply",
        )
        output = promotion["outputs"][name]
        queue.require(output["file"] == name, "unexpected candidate output path")
        candidate = promotion_report_path.parent / name
        queue.require(not candidate.is_symlink(), "candidate history symlink")
        digest = hashlib.sha256()
        blob = hashlib.sha1(("blob " + str(candidate.stat().st_size) + "\0").encode())
        with candidate.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
                blob.update(block)
        queue.require(
            digest.hexdigest() == output["sha256"], "normal candidate output changed"
        )
        if name in protected:
            queue.require(
                blob.hexdigest() == initial[name]["git_blob"],
                "quarantined rating component candidate changed; nothing applied",
            )
    return dict(
        schema_version="nordicnumbers.rating-component-guard/v1",
        status="passed",
        intake_report_sha256=expected_report_sha256,
        promotion_report_sha256=expected_promotion_sha256,
        protected_products=sorted(protected),
        accepted_input_commit=authority["commit"],
        current_checkout_commit=git("rev-parse", "HEAD"),
        accepted_histories_modified=False,
    )


def finalize_publication(
    *,
    report_path,
    expected_report_sha256,
    intake_application_path,
    published_ski_commit,
    observed_remote_commit,
    accepted_dir,
    output_path,
    rating_application_path=None,
):
    """Read-only final receipt after ordinary raw/rating Git publication.

    The normal caller must supply its successful remote-main observation. Local
    apply alone is never publication; null context/phase authority stays null.
    No Elo, source acquisition, state construction or accepted-file writes occur.
    """
    report_path = Path(report_path)
    raw = report_path.read_bytes()
    queue.require(
        queue.digest(raw) == expected_report_sha256, "source intake report changed"
    )
    report = json.loads(raw)
    queue.require(
        report["schema_version"] == SCHEMA
        and report["status"] == "success"
        and report["publication_state"] == "candidate_not_published",
        "source intake report state",
    )
    authority = report["accepted_git_authority"]
    queue.require(authority is not None, "native accepted Git proof required")
    queue.require(
        published_ski_commit == observed_remote_commit
        and len(published_ski_commit) == 40
        and all(c in "0123456789abcdef" for c in published_ski_commit),
        "remote publication observation differs",
    )
    root = Path(authority["root"])
    env = dict(
        os.environ,
        GIT_NO_LAZY_FETCH="1",
        GIT_NO_REPLACE_OBJECTS="1",
        GIT_ALLOW_PROTOCOL="",
        GIT_TERMINAL_PROMPT="0",
    )

    def git(*args):
        return subprocess.check_output(
            ["git", "-C", str(root), *args], env=env, text=True
        ).strip()

    queue.require(
        git("rev-parse", "HEAD") == published_ski_commit, "published checkout differs"
    )
    subprocess.run(
        [
            "git",
            "-C",
            str(root),
            "merge-base",
            "--is-ancestor",
            authority["commit"],
            published_ski_commit,
        ],
        env=env,
        check=True,
    )

    intake_bodies = {}

    def committed(path, expected_sha256=None, retain=False):
        path = Path(path)
        queue.require(not path.is_symlink(), "publication source symlink")
        relative = path.resolve().relative_to(root.resolve()).as_posix()
        queue.require(
            not git("status", "--porcelain", "--", relative),
            "publication source is uncommitted",
        )
        value = path.read_bytes()
        if retain:
            intake_bodies[str(path.resolve())] = value
        sha = queue.digest(value)
        if expected_sha256 is not None:
            queue.require(sha == expected_sha256, "published product bytes differ")
        oid = hashlib.sha1(
            ("blob " + str(len(value)) + "\0").encode() + value
        ).hexdigest()
        queue.require(
            git("rev-parse", published_ski_commit + ":" + relative) == oid,
            "published Git blob differs",
        )
        return dict(path=relative, sha256=sha, git_blob=oid, bytes=len(value))

    for producer in report["producer_bindings"]:
        committed(producer["path"], producer["sha256"])
    application_raw = Path(intake_application_path).read_bytes()
    application = json.loads(application_raw)
    queue.require(
        application["schema_version"] == "nordicnumbers.result-intake-application/v1"
        and application["status"] == "applied"
        and application["report_sha256"] == expected_report_sha256
        and application["accepted_input_commit"] == authority["commit"]
        and application["ratings_modified"] is False,
        "intake application authority differs",
    )
    expected_products = {
        str(Path(report["input_authorities"][kind]["path"])): report[key]["sha256"]
        for kind, key in [("queue", "queue"), ("raw_ledger", "raw_ledger")]
    }
    queue.require(
        len(application["products"]) == 2
        and {p["path"]: p["sha256"] for p in application["products"]}
        == expected_products,
        "intake application target inventory differs",
    )
    published_intake = {
        kind: committed(path, sha, retain=True)
        for kind, (path, sha) in zip(["queue", "raw_ledger"], expected_products.items())
    }
    correspondence = validate_correspondence(
        report,
        json.loads(
            intake_bodies[
                str(Path(report["input_authorities"]["queue"]["path"]).resolve())
            ]
        ),
        json.loads(
            intake_bodies[
                str(Path(report["input_authorities"]["raw_ledger"]["path"]).resolve())
            ]
        ),
        (report_path.parent / report["raw_result_context"]["path"]).read_bytes(),
    )
    queue.require(
        correspondence == report["correspondence_validation"],
        "published correspondence differs",
    )
    eligible = report["canonical_rating"]["eligible_input_rows"]
    added = 0
    rating_pin = None
    history_rows = {}
    expected_histories = {}
    if eligible:
        queue.require(
            rating_application_path is not None,
            "eligible canonical input requires normal rating application receipt",
        )
        rating_raw = Path(rating_application_path).read_bytes()
        rating = json.loads(rating_raw)
        promotion = rating["promotion_evidence"]
        queue.require(
            rating["schema_version"] == "nordicnumbers.skijump-results-application/v1"
            and promotion["schema_version"]
            == "nordicnumbers.skijump-results-promotion/v1"
            and promotion["status"] == "promotion_candidate"
            and rating["status"] == "passed"
            and rating["performed"] is True
            and set(rating["after"]) == HISTORY_FILES
            and set(promotion["outputs"]) == HISTORY_FILES,
            "normal rating application/inventory missing",
        )
        promotion_ref = rating["promotion_report"]
        promotion_raw = Path(promotion_ref["file"]).read_bytes()
        queue.require(
            queue.digest(promotion_raw) == promotion_ref["sha256"]
            and json.loads(promotion_raw) == promotion,
            "normal promotion binding differs",
        )
        replay_ref = promotion["source_replay_report"]
        replay_raw = Path(replay_ref["file"]).read_bytes()
        queue.require(
            queue.digest(replay_raw) == replay_ref["sha256"],
            "normal replay receipt changed",
        )
        replay = json.loads(replay_raw)
        queue.require(
            replay["schema_version"] == "nordicnumbers.skijump-elo-replay/v1",
            "normal replay schema differs",
        )
        mapped_path = (
            report_path.parent / report["canonical_rating"]["path"]
        ).resolve()
        queue.require(
            queue.digest(mapped_path.read_bytes())
            == report["canonical_rating"]["sha256"]
            and replay["input_sha256"].get(str(mapped_path))
            == report["canonical_rating"]["sha256"],
            "rated input differs from whole eligible component projection",
        )
        added = replay["inserted_member_rows"]
        queue.require(
            type(added) is int and 0 <= added <= eligible,
            "rated inserted row count differs",
        )
        for name in HISTORY_FILES:
            output = promotion["outputs"][name]
            queue.require(
                output["sha256"] == rating["after"][name]
                and type(output["rows"]) is int
                and output["rows"] >= 0,
                "rated product count/hash differs",
            )
            history_rows[name] = output["rows"]
        expected_histories = rating["after"]
        rating_pin = dict(sha256=queue.digest(rating_raw), inserted_member_rows=added)
    else:
        queue.require(
            rating_application_path is None,
            "zero eligible input cannot carry rating application",
        )
    initial_histories = {h["name"]: h for h in report["accepted_history_git_inputs"]}
    queue.require(
        set(initial_histories) == HISTORY_FILES,
        "five accepted history preimages required for publication",
    )
    blocked_sexes = {
        sex
        for season, sex in report["canonical_rating"]["blocked_season_sex_components"]
    }
    protected_files = (
        ({"men_chrono.csv", "men_team_chrono.csv"} if "M" in blocked_sexes else set())
        | (
            {"ladies_chrono.csv", "ladies_team_chrono.csv"}
            if "L" in blocked_sexes
            else set()
        )
        | ({"mixed_team_chrono.csv"} if blocked_sexes else set())
    )
    histories = []
    for name in sorted(HISTORY_FILES):
        product = committed(Path(accepted_dir) / name, expected_histories.get(name))
        product["total_rows"] = history_rows.get(name)
        queue.require(
            product["path"] == initial_histories[name]["path"],
            "accepted history role/path changed",
        )
        if not eligible:
            queue.require(
                product["git_blob"] == initial_histories[name]["git_blob"],
                "zero-rated publication changed accepted histories",
            )
        elif name in protected_files:
            queue.require(
                product["git_blob"] == initial_histories[name]["git_blob"],
                "quarantined rating component changed accepted histories",
            )
        histories.append(product)
    events = [
        dict(
            event,
            raw_state="accepted",
            accepted_history_application="withheld"
            if event["withheld_from_rating"]
            else "normal_application_receipted",
        )
        for event in report["events"]
    ]
    final = dict(
        schema_version=PUBLICATION_SCHEMA,
        status="success",
        coverage_state=report["coverage_state"],
        publication_state="published",
        cutoff=report["cutoff"],
        accepted_ski_input_commit=authority["commit"],
        published_ski_commit=published_ski_commit,
        observed_remote_commit=observed_remote_commit,
        source_report_sha256=expected_report_sha256,
        correspondence_validation=correspondence,
        intake_application_sha256=queue.digest(application_raw),
        raw_result_context=dict(report["raw_result_context"], state="accepted"),
        accepted_intake_products=published_intake,
        source_appearance_count=report["source_appearance_count"],
        unique_native_count=report["unique_native_count"],
        identity_counts=report["identity_counts"],
        canonical_rating=dict(
            report["canonical_rating"],
            state="pending"
            if report["canonical_rating"]["withheld_input_rows"] and not added
            else "partial"
            if report["canonical_rating"]["withheld_input_rows"]
            else "applied",
            rated_accepted_rows=added,
            accepted_history_products=histories,
            application=rating_pin,
        ),
        events=events,
        complete_context=None,
    )
    output_path = Path(output_path)
    queue.require(not output_path.exists(), "new publication receipt required")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(queue.encoded(final))
    return final


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    commands = p.add_subparsers(dest="command", required=True)
    collect = commands.add_parser("map")
    for name in ["results", "men-history", "ladies-history", "aliases", "output-dir"]:
        collect.add_argument("--" + name, required=True, type=Path)
    for name in [
        "queue-input",
        "raw-ledger-input",
        "registry",
        "athlete-registry",
        "accepted-dir",
    ]:
        collect.add_argument("--" + name, type=Path)
    collect.add_argument("--as-of", required=True)
    collect.add_argument("--accepted-ski-commit", required=True)
    apply = commands.add_parser("apply")
    for name in ["report", "queue-target", "ledger-target", "receipt"]:
        apply.add_argument("--" + name, required=True, type=Path)
    apply.add_argument("--expected-report-sha256", required=True)
    final = commands.add_parser("finalize")
    for name in ["report", "intake-application", "accepted-dir", "output"]:
        final.add_argument("--" + name, required=True, type=Path)
    for name in [
        "expected-report-sha256",
        "published-ski-commit",
        "observed-remote-commit",
    ]:
        final.add_argument("--" + name, required=True)
    final.add_argument("--rating-application", type=Path)
    guard = commands.add_parser("guard-rating")
    for name in ["report", "promotion-report", "accepted-dir", "intake-application"]:
        guard.add_argument("--" + name, required=True, type=Path)
    for name in ["expected-report-sha256", "expected-promotion-sha256"]:
        guard.add_argument("--" + name, required=True)
    return p.parse_args()


def main():
    a = parse_args()
    if a.command == "guard-rating":
        r = guard_rating_candidate(
            report_path=a.report,
            expected_report_sha256=a.expected_report_sha256,
            promotion_report_path=a.promotion_report,
            expected_promotion_sha256=a.expected_promotion_sha256,
            accepted_dir=a.accepted_dir,
            intake_application_path=a.intake_application,
        )
    elif a.command == "finalize":
        r = finalize_publication(
            report_path=a.report,
            expected_report_sha256=a.expected_report_sha256,
            intake_application_path=a.intake_application,
            published_ski_commit=a.published_ski_commit,
            observed_remote_commit=a.observed_remote_commit,
            accepted_dir=a.accepted_dir,
            output_path=a.output,
            rating_application_path=a.rating_application,
        )
    elif a.command == "apply":
        r = apply_intake(
            report_path=a.report,
            expected_report_sha256=a.expected_report_sha256,
            queue_target=a.queue_target,
            ledger_target=a.ledger_target,
            receipt_path=a.receipt,
        )
    else:
        r = map_intake(
            results=a.results,
            men_history=a.men_history,
            ladies_history=a.ladies_history,
            aliases_path=a.aliases,
            output_dir=a.output_dir,
            queue_input=a.queue_input,
            raw_ledger_input=a.raw_ledger_input,
            registry_path=a.registry,
            athlete_registry_path=a.athlete_registry,
            cutoff=a.as_of,
            accepted_ski_commit=a.accepted_ski_commit,
            accepted_dir=a.accepted_dir,
        )
    print(json.dumps({k: v for k, v in r.items() if k not in {"events", "entrants"}}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
