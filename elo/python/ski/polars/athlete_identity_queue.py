"""Source-qualified identity review queue; no allocation, ratings or model defaults.

Queue approvals reference existing registry actors. They do not establish
history, eligibility, participation, model inputs or display-name changes.
"""

from __future__ import annotations
import argparse, copy, fcntl, hashlib, json, os, tempfile, unicodedata
from pathlib import Path
from contextlib import contextmanager

SCHEMA = "nordicnumbers.registry-identity-queue/v1"
SECTORS = {"CC", "AL", "JP", "NK", "IBU"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def encoded(value):
    return (
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode()


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def token(value, *, blank=False, limit=256):
    require(
        type(value) is str and len(value) <= limit and (bool(value) or blank),
        "bounded literal string required",
    )
    require(
        not any(unicodedata.category(c) in {"Cc", "Cf", "Cs"} for c in value),
        "control/format/surrogate forbidden",
    )
    return value


def reported_year_status(value):
    """Retain the provider's literal year cell; unknown is never a decoded DOB."""
    token(value, blank=True, limit=32)
    return (
        "reported_year"
        if len(value) == 4 and value.isascii() and value.isdigit()
        else "unknown"
    )


def identity_key(*, sector, provider, sex, native_id="", source_locator=None):
    require(
        sector in SECTORS and provider in {"FIS", "FLGR", "IBU"},
        "provider/sector required",
    )
    require((sector == "IBU") == (provider == "IBU"), "provider namespace differs")
    require(provider != "FLGR" or sector == "CC", "FLGR sector differs")
    require(sex in {"M", "L", ""}, "sex unknown must remain blank")
    token(native_id, blank=True)
    require(
        not native_id or bool(native_id.strip()),
        "native ID must not be whitespace-only",
    )
    require(
        bool(native_id) != bool(source_locator),
        "native OR precise source locator required",
    )
    if source_locator:
        require(
            type(source_locator) is dict
            and set(source_locator) == {"sha256", "record"},
            "source locator fields",
        )
        require(
            len(token(source_locator["sha256"])) == 64
            and all(c in "0123456789abcdef" for c in source_locator["sha256"]),
            "source hash required",
        )
        require(
            type(source_locator["record"]) is int and source_locator["record"] >= 1,
            "source record required",
        )
    return dict(
        sector=sector,
        provider=provider,
        sex=sex,
        native_id=native_id,
        source_locator=copy.deepcopy(source_locator),
    )


def item_id(key):
    require(identity_key(**key) == key, "identity key schema")
    return "identity:" + digest(encoded(key))


def empty_store():
    return dict(schema_version=SCHEMA, items=[], decisions=[])


def validate_store(store):
    require(
        type(store) is dict
        and set(store) == {"schema_version", "items", "decisions"}
        and store["schema_version"] == SCHEMA,
        "queue schema",
    )
    require(
        type(store["items"]) is list and type(store["decisions"]) is list,
        "queue arrays",
    )
    seen = set()
    for item in store["items"]:
        require(
            set(item)
            == {
                "item_id",
                "identity_key",
                "identity_state",
                "reasons",
                "candidates",
                "observations",
                "occurrences",
            },
            "queue item fields",
        )
        require(
            item["item_id"] == item_id(item["identity_key"])
            and item["item_id"] not in seen,
            "duplicate or altered queue key",
        )
        seen.add(item["item_id"])
        require(
            item["identity_state"] in {"known", "unresolved", "conflict"},
            "identity state",
        )
        require(
            all(
                type(item[k]) is list
                for k in ["reasons", "candidates", "observations", "occurrences"]
            ),
            "item arrays",
        )
        for observation in item["observations"]:
            require(
                set(observation)
                == {
                    "source_label",
                    "source_nation",
                    "source_year",
                    "source_year_status",
                    "provider_code",
                    "evidence",
                },
                "observation fields",
            )
            token(observation["source_label"], blank=True, limit=512)
            token(observation["source_nation"], blank=True)
            token(observation["provider_code"], blank=True)
            require(
                observation["source_year_status"]
                == reported_year_status(observation["source_year"]),
                "source year status differs",
            )
            require(type(observation["evidence"]) is dict, "evidence object")
        for occurrence in item["occurrences"]:
            require(
                set(occurrence)
                == {
                    "occurrence_id",
                    "event_key",
                    "record",
                    "input_sha256",
                    "source_sha256",
                    "observation_sha256",
                },
                "occurrence schema",
            )
            require(
                occurrence["observation_sha256"]
                in {digest(encoded(o)) for o in item["observations"]},
                "occurrence observation absent",
            )
            require(
                type(occurrence["record"]) is int
                and occurrence["record"] >= 1
                and type(occurrence["event_key"]) is str
                and bool(occurrence["event_key"]),
                "occurrence record/context",
            )
            require(
                occurrence["occurrence_id"]
                == digest(
                    encoded(
                        {k: v for k, v in occurrence.items() if k != "occurrence_id"}
                    )
                ),
                "occurrence changed",
            )
        require(
            len({o["occurrence_id"] for o in item["occurrences"]})
            == len(item["occurrences"]),
            "duplicate occurrence",
        )
    for decision in store["decisions"]:
        require(
            set(decision)
            == {
                "item_id",
                "action",
                "binding",
                "reason",
                "evidence",
                "reviewer",
                "decision_id",
            },
            "decision fields",
        )
        require(
            decision["item_id"] in seen
            and decision["action"] in {"approve", "reject", "retry"},
            "decision target/action",
        )
        require(
            decision["decision_id"]
            == digest(
                encoded({k: v for k, v in decision.items() if k != "decision_id"})
            ),
            "decision changed",
        )
        if decision["action"] == "approve":
            binding = validate_binding(decision["binding"])
            key = next(
                i["identity_key"]
                for i in store["items"]
                if i["item_id"] == decision["item_id"]
            )
            require(
                key["native_id"]
                and (binding["sector"], binding["sex"]) == (key["sector"], key["sex"]),
                "decision provider/sex namespace differs",
            )
        else:
            require(decision["binding"] is None, "non-approval cannot bind actor")
    return store


def validate_binding(binding):
    require(
        type(binding) is dict
        and set(binding)
        == {
            "sector",
            "sex",
            "local_id",
            "source_role",
            "provider_code",
            "authority_sha256",
        },
        "binding fields",
    )
    require(
        binding["sector"] in SECTORS and binding["sex"] in {"M", "L"},
        "typed existing actor required",
    )
    token(binding["local_id"], limit=64)
    token(binding["provider_code"], blank=True)
    role = (
        "accepted_individual_updater"
        if binding["sector"] == "IBU"
        else "canonical_local"
    )
    require(binding["source_role"] == role, "local source role differs")
    require(
        len(token(binding["authority_sha256"])) == 64
        and all(c in "0123456789abcdef" for c in binding["authority_sha256"]),
        "accepted registry authority hash required",
    )
    return binding


def load_store(path):
    path = Path(path)
    require(not path.is_symlink(), "queue symlink forbidden")
    return (
        validate_store(json.loads(path.read_bytes()))
        if path.exists()
        else empty_store()
    )


def _add_unique(values, value):
    if value not in values:
        values.append(copy.deepcopy(value))


def upsert_occurrence(
    store,
    *,
    key,
    event_key,
    record,
    input_sha256,
    source_sha256,
    source_label,
    source_nation="",
    source_year="",
    provider_code="",
    evidence=None,
    identity_state="unresolved",
    reason,
    candidates=(),
):
    validate_store(store)
    key = identity_key(**key)
    iid = item_id(key)
    require(
        identity_state in {"known", "unresolved", "conflict"}
        and type(record) is int
        and record >= 1,
        "occurrence state/record",
    )
    token(event_key, limit=1024)
    token(source_label, blank=True, limit=512)
    token(source_nation, blank=True)
    token(provider_code, blank=True)
    reported_year_status(source_year)
    require(
        all(
            type(v) is str and len(v) == 64 and all(c in "0123456789abcdef" for c in v)
            for v in [input_sha256]
        ),
        "occurrence input hash required",
    )
    require(
        source_sha256 is None
        or (
            type(source_sha256) is str
            and len(source_sha256) == 64
            and all(c in "0123456789abcdef" for c in source_sha256)
        ),
        "source hash must be actual or unknown",
    )
    require(
        type(reason) is str and reason and type(evidence or {}) is dict,
        "reason/evidence required",
    )
    updated = copy.deepcopy(store)
    item = next((r for r in updated["items"] if r["item_id"] == iid), None)
    if item is None:
        item = dict(
            item_id=iid,
            identity_key=key,
            identity_state=identity_state,
            reasons=[],
            candidates=[],
            observations=[],
            occurrences=[],
        )
        updated["items"].append(item)
    if identity_state == "known":
        item["identity_state"] = "known"
    elif identity_state == "conflict" or item["identity_state"] == "conflict":
        item["identity_state"] = "conflict"
    else:
        item["identity_state"] = identity_state
    _add_unique(item["reasons"], reason)
    for candidate in candidates:
        _add_unique(item["candidates"], candidate)
    observation = dict(
        source_label=source_label,
        source_nation=source_nation,
        source_year=source_year,
        source_year_status=reported_year_status(source_year),
        provider_code=provider_code,
        evidence=copy.deepcopy(evidence or {}),
    )
    _add_unique(item["observations"], observation)
    occurrence = dict(
        event_key=event_key,
        record=record,
        input_sha256=input_sha256,
        source_sha256=source_sha256,
        observation_sha256=digest(encoded(observation)),
    )
    occurrence["occurrence_id"] = digest(encoded(occurrence))
    _add_unique(item["occurrences"], occurrence)
    updated["items"].sort(key=lambda r: r["item_id"])
    validate_store(updated)
    return updated, iid, occurrence["occurrence_id"]


def decide(
    store, *, iid, action, binding=None, known_targets=(), reason, evidence, reviewer
):
    validate_store(store)
    require(action in {"approve", "reject", "retry"}, "explicit review action required")
    item = next((i for i in store["items"] if i["item_id"] == iid), None)
    require(item is not None, "queue item absent")
    token(reason, limit=2048)
    token(reviewer)
    require(
        type(evidence) is list
        and evidence
        and all(type(e) is str and e for e in evidence),
        "review evidence required",
    )
    if action == "approve":
        validate_binding(binding)
        key = item["identity_key"]
        require(
            key["native_id"]
            and key["sex"]
            and (binding["sector"], binding["sex"]) == (key["sector"], key["sex"]),
            "unknown/wrong source sex or locator-only cannot approve a provider binding",
        )
        require(
            (
                binding["sector"],
                binding["sex"],
                binding["local_id"],
                binding["source_role"],
            )
            in set(known_targets),
            "existing registry target required; no allocation",
        )
        require(
            all(
                o["provider_code"] == binding["provider_code"]
                for o in item["observations"]
            ),
            "source code conflict requires separate exact-source review",
        )
        # One provider identity cannot acquire competing sex/actor approvals.
        for d in store["decisions"]:
            if d["action"] != "approve":
                continue
            old = next(i for i in store["items"] if i["item_id"] == d["item_id"])
            ok = old["identity_key"]
            if (ok["sector"], ok["provider"], ok["native_id"]) == (
                key["sector"],
                key["provider"],
                key["native_id"],
            ):
                require(
                    {k: v for k, v in d["binding"].items() if k != "authority_sha256"}
                    == {k: v for k, v in binding.items() if k != "authority_sha256"},
                    "historical provider binding differs; separate reviewed correction required",
                )
    else:
        require(binding is None, "non-approval cannot carry binding")
    decision = dict(
        item_id=iid,
        action=action,
        binding=copy.deepcopy(binding),
        reason=reason,
        evidence=list(evidence),
        reviewer=reviewer,
    )
    decision["decision_id"] = digest(encoded(decision))
    updated = copy.deepcopy(store)
    if not updated["decisions"] or updated["decisions"][-1] != decision:
        updated["decisions"].append(decision)
    validate_store(updated)
    return updated


def reviewed_binding(store, key, provider_code):
    """Accepted primary binding still takes precedence at each normal adapter."""
    validate_store(store)
    iid = item_id(key)
    decisions = [d for d in store["decisions"] if d["item_id"] == iid]
    if not decisions or decisions[-1]["action"] != "approve":
        return None
    b = decisions[-1]["binding"]
    return copy.deepcopy(b) if b["provider_code"] == provider_code else None


@contextmanager
def writer_lock(path):
    """Serialize supported review and intake writers using the same lock file."""
    path = (
        Path(path).resolve(strict=False) if not Path(path).is_symlink() else Path(path)
    )
    require(not path.is_symlink(), "queue symlink forbidden")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_name(path.name + ".lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def atomic_update(path, transform, *, expected_sha256=None):
    path = Path(path)
    with writer_lock(path):
        old = path.read_bytes() if path.exists() else None
        if expected_sha256 is not None:
            require(digest(old or b"") == expected_sha256, "queue changed concurrently")
        updated = validate_store(
            transform(
                validate_store(json.loads(old)) if old is not None else empty_store()
            )
        )
        raw = encoded(updated)
        if raw == old:
            return dict(written=False, sha256=digest(raw), store=updated)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile("wb", dir=path.parent, delete=False) as f:
                temporary = Path(f.name)
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())
            require(
                (path.read_bytes() if path.exists() else None) == old,
                "queue preimage changed",
            )
            os.replace(temporary, path)
            directory = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            if temporary:
                temporary.unlink(missing_ok=True)
        return dict(written=True, sha256=digest(raw), store=updated)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    show = sub.add_parser("review")
    show.add_argument("--queue", type=Path, required=True)
    action = sub.add_parser("decide")
    action.add_argument("--queue", type=Path, required=True)
    action.add_argument("--item-id", required=True)
    action.add_argument(
        "--action", choices=["approve", "reject", "retry"], required=True
    )
    action.add_argument("--reason", required=True)
    action.add_argument("--reviewer", required=True)
    action.add_argument("--evidence", action="append", required=True)
    action.add_argument("--expected-sha256", required=True)
    action.add_argument("--registry", type=Path)
    action.add_argument("--local-id")
    action.add_argument("--source-role")
    args = parser.parse_args()
    store = load_store(args.queue)
    if args.command == "review":
        print(json.dumps(store, ensure_ascii=False, indent=2))
        return 0
    item = next((i for i in store["items"] if i["item_id"] == args.item_id), None)
    require(item is not None, "item absent")
    targets = []
    binding = None
    if args.action == "approve":
        require(
            args.registry and args.local_id,
            "approval requires existing registry and local ID",
        )
        from athlete_registry_tools import load_sector

        sector = item["identity_key"]["sector"]
        rows = load_sector(args.registry, sector)
        for r in rows:
            if r.get("canonical_athlete_id"):
                targets.append(
                    (
                        sector,
                        r["sex"],
                        r["canonical_athlete_id"],
                        r.get("local_source_role")
                        if sector == "IBU"
                        else "canonical_local",
                    )
                )
        codes = {o["provider_code"] for o in item["observations"]}
        require(len(codes) == 1, "multiple source codes held")
        binding = dict(
            sector=sector,
            sex=item["identity_key"]["sex"],
            local_id=args.local_id,
            source_role=args.source_role
            or (
                "accepted_individual_updater" if sector == "IBU" else "canonical_local"
            ),
            provider_code=next(iter(codes)),
            authority_sha256=digest(args.registry.read_bytes()),
        )
    result = atomic_update(
        args.queue,
        lambda current: decide(
            current,
            iid=args.item_id,
            action=args.action,
            binding=binding,
            known_targets=targets,
            reason=args.reason,
            evidence=args.evidence,
            reviewer=args.reviewer,
        ),
        expected_sha256=args.expected_sha256,
    )
    print(json.dumps({k: v for k, v in result.items() if k != "store"}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
