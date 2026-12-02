"""Independent, closed existing-primary identity proof; never creates Elo state.

Physical locators carry no authority. Every parser consumes verified owned bytes,
CSV hashes its actual decoded input through EOF, and semantic duties are source
fingerprinted control bytes. No network or evidence-script execution exists.
"""

from __future__ import annotations
import csv
import io
import json
import math
import os
import re
import stat
import select
import subprocess
import time
import zlib
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from bs4 import BeautifulSoup
from alpine_repair_common import require, digest, object_hash, canonical_bytes, calendar
from alpine_repair_identity import biography_facts
import alpine_reconciliation_constants as constants

ROLE_PREFIX = "identity_reconciliation_"
ENV_WITNESSES = "NORDIC_ALPINE_RECONCILIATION_WITNESSES"
ENV_CONTROLS = "NORDIC_ALPINE_RECONCILIATION_CONTROLS"


def strict_json(raw):
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="strict")

    def pairs(items):
        out = {}
        for key, value in items:
            require(key not in out, "duplicate reconciliation JSON key")
            out[key] = value
        return out

    def number(value):
        n = float(value)
        require(math.isfinite(n), "nonfinite reconciliation JSON")
        return n

    return json.loads(
        raw,
        object_pairs_hook=pairs,
        parse_float=number,
        parse_constant=lambda _: (_ for _ in ()).throw(
            ValueError("nonfinite reconciliation JSON")
        ),
    )


def closed(value, fields, label):
    require(type(value) is dict and set(value) == set(fields), label + " shape differs")


def byte_count(value, label):
    require(
        type(value) is int and value >= 0, label + " exact nonnegative integer required"
    )
    return value


def declarations():
    out = {}
    for name, data in constants.BLOBS.items():
        require(
            type(data) is bytes and digest(data) == constants.EXPECTED[name],
            "embedded reconciliation control changed",
        )
        out[name] = strict_json(data)
    a = out["adoption"]
    c = out["contract"]
    require(
        a["issuer"] == "root"
        and a["decision"]
        == "adopt_exact_E_reviewed_Nikolina_reconciliation_contract_for_focused_source_implementation_only"
        and a["body_changes_authorized"] is False
        and a["execution_release_issued"] is False,
        "external implementation-only adoption required",
    )
    require(
        a["contract"]["sha256"] == constants.EXPECTED["contract"]
        and c["authority_control_inventory"]["sha256"] == constants.EXPECTED["controls"]
        and c["bundle_logical_role_map"]["sha256"] == constants.EXPECTED["role_map"]
        and c["witness_semantic_obligations"]["sha256"]
        == constants.EXPECTED["semantic"],
        "embedded authority chain differs",
    )
    for key, field in [
        ("R", "identity_implementation_policy"),
        ("S", "expanded_stream_policy"),
        ("C", "complete_scope_policy"),
        ("T", "checkpoint_selection_policy"),
        ("M", "reconciliation_metadata"),
    ]:
        require(a["adopted_byte_subjects"][key] == c[field], "adopted tuple differs")
    return out


def ordinary(path):
    p = Path(path)
    require(
        p.is_absolute()
        and ".." not in p.parts
        and p == p.resolve()
        and not any(x.is_symlink() for x in (p, *p.parents)),
        "unsafe reconciliation FILE path",
    )
    return p


@contextmanager
def source_stream(descriptor, deadline):
    require(time.monotonic() < deadline, "reconciliation validation wall budget")
    require(type(descriptor) is dict, "source descriptor required")
    if descriptor.get("kind") == "FILE":
        closed(descriptor, {"kind", "path"}, "FILE source")
        p = ordinary(descriptor["path"])
        fd = os.open(
            p, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        )
        with os.fdopen(fd, "rb") as f:
            require(
                stat.S_ISREG(os.fstat(f.fileno()).st_mode),
                "nonregular reconciliation FILE",
            )
            yield f
    else:
        closed(descriptor, {"kind", "repository", "revision", "path"}, "Git source")
        require(
            descriptor["kind"] == "Git"
            and re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", descriptor["revision"]),
            "full Git object required",
        )
        repo = ordinary(descriptor["repository"])
        path = descriptor["path"]
        require(
            type(path) is str
            and path
            and not Path(path).is_absolute()
            and ".." not in Path(path).parts
            and not path.startswith("-"),
            "unsafe Git blob path",
        )
        git_command = [
            "git",
            "--no-replace-objects",
            "-c",
            "protocol.allow=never",
            "-C",
            str(repo),
        ]
        git_env = {
            **os.environ,
            "GIT_NO_LAZY_FETCH": "1",
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_NO_REPLACE_OBJECTS": "1",
        }
        for obj, kind in [
            (descriptor["revision"], "commit"),
            (descriptor["revision"] + ":" + path, "blob"),
        ]:
            check = subprocess.run(
                [*git_command, "cat-file", "-t", obj],
                env=git_env,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                timeout=max(0.01, deadline - time.monotonic()),
            )
            require(
                check.returncode == 0 and check.stdout.strip() == kind.encode(),
                "Git source object type differs",
            )
        proc = subprocess.Popen(
            [
                *git_command,
                "cat-file",
                "blob",
                descriptor["revision"] + ":" + path,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            bufsize=0,
            env=git_env,
        )
        try:
            yield proc.stdout
            require(
                proc.wait(timeout=max(0.01, deadline - time.monotonic())) == 0,
                "Git source exit failure",
            )
        finally:
            proc.stdout.close()
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=2)


class Consumed(io.RawIOBase):
    def __init__(self, source, expected, deadline):
        self.source = source
        self.expected = expected
        self.deadline = deadline
        self.sha = __import__("hashlib").sha256()
        self.count = 0
        self.eof = False

    def readable(self):
        return True

    def readinto(self, buffer):
        require(
            time.monotonic() < self.deadline, "reconciliation validation wall budget"
        )
        if stat.S_ISFIFO(os.fstat(self.source.fileno()).st_mode):
            ready = select.select(
                [self.source], [], [], max(0, self.deadline - time.monotonic())
            )[0]
            require(ready, "Git source read wall budget")
        chunk = self.source.read(min(len(buffer), 65536))
        if not chunk:
            self.eof = True
            return 0
        self.count += len(chunk)
        require(self.count <= self.expected["bytes"], "source exceeds exact byte cap")
        self.sha.update(chunk)
        buffer[: len(chunk)] = chunk
        return len(chunk)

    def verified(self):
        require(
            self.eof
            and self.count == self.expected["bytes"]
            and self.sha.hexdigest() == self.expected["sha256"],
            "consumed source EOF/length/hash differs",
        )


def snapshot(descriptor, expected, deadline):
    with source_stream(descriptor, deadline) as binary:
        consumed = Consumed(binary, expected, deadline)
        buffer = io.BufferedReader(consumed)
        try:
            result = buffer.read(expected["bytes"] + 1)
            consumed.verified()
        finally:
            buffer.close()
    return result


def decode_witness(raw, expected):
    require(
        len(raw) == expected["bytes"] and digest(raw) == expected["sha256"],
        "stored witness bytes differ",
    )
    require(
        expected["bytes"] <= expected["compressed_limit"]
        and expected["decoded_bytes"] <= expected["decoded_limit"],
        "invalid witness caps",
    )
    if expected["codec"] == "gzip":
        decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
        decoded = decoder.decompress(raw, expected["decoded_limit"] + 1)
        require(
            len(decoded) <= expected["decoded_limit"]
            and decoder.eof
            and not decoder.unused_data
            and not decoder.unconsumed_tail,
            "gzip incomplete/concatenated/trailing/overrun",
        )
    else:
        require(expected["codec"] == "identity", "unknown witness codec")
        decoded = raw
    require(
        len(decoded) == expected["decoded_bytes"]
        and digest(decoded) == expected["decoded_sha256"],
        "decoded witness hash/length differs",
    )
    require(expected["encoding"] in ("utf-8", "utf-8-sig"), "unknown witness encoding")
    decoded.decode(expected["encoding"], errors="strict")
    return decoded


class Reconciliation:
    """Exact adopted metadata controls; no value initialization or rating math."""

    def __init__(self, inputs=None, *, bundle=None, manifest=None):
        import os

        d = declarations()
        self.declarations = d
        self.contract = d["contract"]
        self.inventory = d["controls"]
        self.roles = d["role_map"]["roles"]
        if inputs is None:
            inputs = {
                "witnesses": strict_json(os.environ.get(ENV_WITNESSES, "{}")),
                "controls": strict_json(os.environ.get(ENV_CONTROLS, "{}")),
            }
        closed(inputs, {"witnesses", "controls"}, "reconciliation inputs")
        self.inputs = inputs
        self.deadline = time.monotonic() + 120
        table = self.inventory["controls"]
        self.control_bytes = {}
        self.control_objects = {}
        self.by_source = {}
        provided = inputs["controls"]
        require(type(provided) is dict, "closed control input map required")
        require(
            set(provided) <= set(table) - {"embedded_semantic_control"},
            "unknown control role or semantic override",
        )
        bundle_raw = {}
        if bundle is not None:
            required = {
                **self.roles,
                "expanded_stream_policy": self.contract["expanded_stream_policy"],
                "complete_scope_policy": self.contract["complete_scope_policy"],
                "checkpoint_selection_policy": self.contract[
                    "checkpoint_selection_policy"
                ],
            }
            existing = {
                "expanded_stream_policy": "stream_checkpoint_policy",
                "complete_scope_policy": "checkpoint_scope_policy",
                "checkpoint_selection_policy": "checkpoint_selection_policy",
            }
            for role, ref in required.items():
                logical = existing.get(role, role)
                member = manifest["files"].get(logical)
                require(
                    member and member["sha256"] == ref["sha256"],
                    "missing/retagged reconciliation member",
                )
                path = Path(member["path"])
                require(
                    not path.is_absolute() and ".." not in path.parts,
                    "unsafe bundle member",
                )
                blob = snapshot(
                    {"kind": "FILE", "path": str(Path(bundle) / path)},
                    table[role],
                    self.deadline,
                )
                bundle_raw[role] = blob
        cache = {}
        count = 0
        for role, expected in table.items():
            byte_count(expected["bytes"], "control bytes")
            count += expected["bytes"]
            require(
                count <= self.inventory["bounded_controls"]["aggregate_cap_bytes"],
                "control aggregate cap",
            )
            if role == "embedded_semantic_control":
                raw = constants.BLOBS["semantic"]
            elif role in bundle_raw:
                raw = bundle_raw[role]
                if role in provided:
                    count += expected["bytes"]
                    require(
                        count
                        <= self.inventory["bounded_controls"]["aggregate_cap_bytes"],
                        "duplicate control aggregate cap",
                    )
                    external = snapshot(provided[role], expected, self.deadline)
                    require(external == raw, "external and bundled control conflict")
            else:
                require(
                    role in provided, "missing finite reconciliation control: " + role
                )
                raw = snapshot(provided[role], expected, self.deadline)
            require(
                len(raw) == expected["bytes"] and digest(raw) == expected["sha256"],
                "control byte binding differs",
            )
            raw.decode(expected["encoding"], errors="strict")
            raw = cache.setdefault(expected["sha256"], raw)
            self.control_bytes[role] = raw
            source = expected["source_reference_unchanged"]
            self.by_source[(str(Path(source["path"])), source["sha256"])] = raw
        require(set(self.control_bytes) == set(table), "control completeness failure")
        # Never open a path named inside control JSON; only this inventory is used.
        for role, raw in self.control_bytes.items():
            if (
                table[role]["media_type"] == "application/json"
                and role in constants.SHAPES
            ):
                self.control_objects[role] = strict_json(raw)
        for role, shape in constants.SHAPES.items():
            if role in self.control_objects:
                closed(self.control_objects[role], shape, role)
        self.R = self.control_objects["identity_reconciliation_policy"]
        self.S = self.control_objects["expanded_stream_policy"]
        self.C = self.control_objects["complete_scope_policy"]
        self.T = self.control_objects["checkpoint_selection_policy"]
        self.M = self.control_objects["identity_reconciliation_metadata"]
        self.W = self.control_objects["identity_reconciliation_evidence_manifest"]
        self.semantic = d["semantic"]
        self._tuple()
        witnesses = inputs["witnesses"]
        require(
            type(witnesses) is dict and set(witnesses) == set(self.W["exact_roles"]),
            "exact witness role set required",
        )
        self.witness_map = {w["role"]: w for w in self.W["witnesses"]}
        require(
            len(self.witness_map)
            == len(self.W["witnesses"])
            == self.W["witness_count"]
            == 24,
            "witness uniqueness/count",
        )
        self.raw = {}
        total = decoded = 0
        for role, expected in self.witness_map.items():
            total += byte_count(expected["bytes"], "witness bytes")
            decoded += byte_count(expected["decoded_bytes"], "decoded bytes")
            require(
                total
                <= self.R["witness_validation_limits"]["stored_aggregate_cap_bytes"]
                and decoded
                <= self.R["witness_validation_limits"]["decoded_aggregate_cap_bytes"],
                "witness aggregate cap",
            )
            require(
                type(expected["media_type"]) is str and expected["media_type"],
                "witness media type required",
            )
            if role.startswith("existing_ladies_"):
                continue
            self.raw[role] = decode_witness(
                snapshot(witnesses[role], expected, self.deadline), expected
            )
        self.catalogs = {}
        self._semantics()
        require(
            time.monotonic() < self.deadline, "reconciliation validation wall budget"
        )
        self.files = {role: self.control_bytes[role] for role in self.roles}

    def _tuple(self):
        R, S, C, T, M = self.R, self.S, self.C, self.T, self.M
        require(
            R["schema_id"]
            == "nordicnumbers.alpine-existing-identity-reconciliation-authority/v1"
            and R["issuer"] == "root"
            and R["role"] == "reviewed_existing_primary_identity_reconciliation"
            and R["status"] == "approved_for_reviewed_implementation_only",
            "implementation identity policy required, not planning decision",
        )
        require(
            R["prior_state_authority_separate"] is True
            and R["preserve_accepted_metadata"] is True
            and R["N1_P1_reuse_authorized"] is False
            and R["global_alias_or_catalog_write_authorized"] is False
            and R["mandatory_selector_with_new_stream_authority"] is True
            and R["state_or_replay_execution_authorized"] is False
            and R["production_registration_or_publication_authorized"] is False,
            "reconciliation permission scope differs",
        )
        require(
            R["root_identity_decision"]["sha256"]
            == self.roles["identity_reconciliation_root_decision"]["sha256"]
            and R["metadata_sha256"]
            == self.roles["identity_reconciliation_metadata"]["sha256"],
            "identity root/metadata role differs",
        )
        require(
            R["witness_transport_sha256"]
            == self.roles["identity_reconciliation_evidence_manifest"]["sha256"]
            and R["witness_semantic_obligations_sha256"]
            == self.W["semantic_obligations_sha256"]
            == constants.EXPECTED["semantic"],
            "raw transport/embedded semantic control mismatch",
        )
        require(
            S["schema_id"] == "nordicnumbers.root-alpine-stream-checkpoint-policy/v2"
            and S["identity_reconciliation_policy"]
            == self.contract["identity_implementation_policy"]
            and S["extension_evidence_sha256"] == R["metadata_sha256"],
            "expanded stream/reconciliation mismatch",
        )
        require(
            S["real_checkpoint_vectors_generated"] is False
            and S["real_rating_initialization_or_replay_authorized"] is False
            and C["real_checkpoint_or_replay_execution_authorized"] is False
            and T["execution_released"] is False
            and T["state_vectors_or_rating_math_authorized"] is False,
            "implementation metadata is not execution authority",
        )
        require(
            C["schema_id"] == "nordicnumbers.root-alpine-repair-checkpoint-scope/v2"
            and C["authorities"]["existing_checkpoint_policy_sha256"]
            == self.contract["expanded_stream_policy"]["sha256"]
            and C["authorities"]["identity_reconciliation_policy_sha256"]
            == self.contract["identity_implementation_policy"]["sha256"]
            and C["authorities"]["sole_newcomer_policy_sha256"] is None
            and C["newcomer_initialization_keys"] == [],
            "scope/reconciliation mismatch or N1 fallback",
        )
        require(
            T["schema_id"]
            == "nordicnumbers.alpine-scoped-checkpoint-selection-authority/v2"
            and T["root_stream_policy"] == self.contract["expanded_stream_policy"]
            and T["complete_scope_policy"] == self.contract["complete_scope_policy"]
            and T["identity_reconciliation_policy"]
            == self.contract["identity_implementation_policy"]
            and T["identity_reconciliation_metadata"]
            == self.contract["reconciliation_metadata"],
            "mandatory selector/reconciliation tuple mismatch",
        )
        primary_roles = [
            w for w in self.W["witnesses"] if w["role"] == "existing_ladies_primary"
        ]
        require(
            len(primary_roles) == 1
            and primary_roles[0]["sha256"]
            == R["source_primary_sha256"]
            == M["accepted_primary_sha256"],
            "raw primary transport/source authority mismatch",
        )
        limits = R["witness_validation_limits"]
        closed(
            limits,
            {
                "exact_roles",
                "stored_aggregate_cap_bytes",
                "decoded_aggregate_cap_bytes",
                "parent_wall_seconds",
                "threads",
                "retry",
                "network",
            },
            "witness limits",
        )
        expected_limits = {
            "exact_roles": 24,
            "stored_aggregate_cap_bytes": 67108864,
            "decoded_aggregate_cap_bytes": 75497472,
            "parent_wall_seconds": 120,
            "threads": 1,
            "retry": False,
            "network": False,
        }
        require(
            limits == expected_limits
            and all(type(limits[k]) is type(v) for k, v in expected_limits.items()),
            "reviewed witness limits required",
        )
        identity = self.semantic["source_identity"]
        r = R["source_identity"]
        closed(
            r,
            {"source_namespace", "sex", "fis_competitor_id", "fis_code"},
            "source identity",
        )
        require(
            (
                r["source_namespace"],
                r["sex"],
                r["fis_competitor_id"],
                r["fis_code"],
                R["canonical_athlete_id"],
            )
            == (
                identity["namespace"],
                identity["sex"],
                identity["competitor_id"],
                identity["fis_code"],
                identity["canonical_id"],
            ),
            "source identity tuple differs",
        )

    def json(self, role):
        return strict_json(self.raw[role])

    def bytes_for(self, ref, root=None):
        key = (
            str(
                Path(ref["path"])
                if Path(ref["path"]).is_absolute()
                else Path(root) / ref["path"]
            ),
            ref["sha256"],
        )
        require(key in self.by_source, "unlisted control path/hash; no recursive opens")
        return self.by_source[key]

    def _csv(self, role, sourcepath, keys):
        expected = self.witness_map[role]
        require(
            expected["decoded_bytes"] == expected["bytes"]
            and expected["decoded_sha256"] == expected["sha256"]
            and expected["bytes"] <= expected["compressed_limit"]
            and expected["decoded_bytes"] <= expected["decoded_limit"],
            "CSV exact decoded/raw contract differs",
        )
        require(
            expected["codec"] == "identity"
            and expected["encoding"] == "utf-8-sig"
            and expected["media_type"] == "text/csv",
            "CSV transport contract differs",
        )
        target = self.R["canonical_athlete_id"]
        subject = []
        candidates = {k: set() for k in keys}
        with source_stream(self.inputs["witnesses"][role], self.deadline) as binary:
            consumed = Consumed(binary, expected, self.deadline)
            buffer = io.BufferedReader(consumed)
            text = io.TextIOWrapper(buffer, encoding="utf-8-sig", newline="")
            try:
                reader = csv.DictReader(text, strict=True)
                fields = reader.fieldnames
                required = {
                    "ID",
                    "Sex",
                    "Skier",
                    "Nation",
                    "Birthday",
                    "Date",
                    "Season",
                    "Race",
                    "Distance",
                    "Place",
                    "Event",
                    "City",
                    "Country",
                }
                require(
                    fields
                    and len(fields) == len(set(fields))
                    and required <= set(fields),
                    "catalog header mismatch",
                )
                previous = reader.line_num
                for row in reader:
                    start = previous + 1
                    previous = reader.line_num
                    require(
                        None not in row and all(v is not None for v in row.values()),
                        "catalog width mismatch",
                    )
                    calendar(row["Date"])
                    k = (row["Date"], row["City"], row["Distance"], row["Place"])
                    if k in candidates:
                        require(
                            row["ID"]
                            and row["Sex"] == self.R["source_identity"]["sex"],
                            "ambiguous catalog event identity",
                        )
                        candidates[k].add(row["ID"])
                    if row["ID"] == target:
                        require(
                            row["Sex"] == self.R["source_identity"]["sex"],
                            "catalog subject sex mismatch",
                        )
                        subject.append(
                            {
                                "csv_line": start,
                                "full_row_sha256": object_hash(row),
                                **{k: row[k] for k in required},
                            }
                        )
                consumed.verified()
            finally:
                text.detach()
                buffer.close()
        self.catalogs[sourcepath] = subject
        return candidates

    @staticmethod
    def _official(url, profile, *, results=False):
        u = urlparse(url)
        q = parse_qs(u.query, keep_blank_values=True)
        require(
            u.scheme == "https"
            and u.netloc == "www.fis-ski.com"
            and not u.fragment
            and u.path
            == (
                "/DB/general/results.html"
                if results
                else "/DB/general/athlete-biography.html"
            )
            and len(q.get("sectorcode", [])) == 1
            and q["sectorcode"][0].upper() == "AL",
            "official URL authority required",
        )
        if profile is not None:
            require(q.get("competitorid") == [profile], "official profile mismatch")
        return q

    def _profile(self, body, profile):
        require(time.monotonic() < self.deadline, "profile validation wall budget")
        soup = BeautifulSoup(body.decode("utf-8"), "html.parser")
        result = []
        for row in soup.select("a.table-row[href]"):
            u = urlparse(row["href"])
            q = parse_qs(u.query)
            if u.path != "/DB/general/results.html" or q.get("competitorid") != [
                profile
            ]:
                continue
            q = self._official(row["href"], profile, results=True)

            def field(selector):
                nodes = row.select(selector)
                require(len(nodes) == 1, "unique raw profile cell required")
                return nodes[0].get_text(" ", strip=True)

            day = field(".g-xs-4.g-sm-4.g-md-4.g-lg-4.justify-left")
            city = field(".g-md.g-lg.justify-left.hidden-sm-down")
            distance = field(".g-md-3.g-lg-3.justify-left.hidden-sm-down")
            place = field(".g-xs-24.g-sm.g-md.g-lg.justify-right")
            try:
                day = datetime.strptime(day, "%d-%m-%Y").date().isoformat()
            except ValueError:
                continue
            require(
                len(q.get("raceid", [])) == 1 and q["raceid"][0].isdigit(),
                "profile event ID required",
            )
            result.append((q["raceid"][0], day, city, distance, place))
        return result

    def _semantics(self):
        W = self.witness_map
        sem = self.semantic
        R = self.R
        identity = R["source_identity"]
        profile = identity["fis_competitor_id"]
        target = R["canonical_athlete_id"]
        manifest = self.json("priority_evidence_manifest")
        require(
            object_hash(manifest)
            == object_hash(
                {
                    Path(w["relative_origin"]).name: w["sha256"]
                    for role, w in W.items()
                    if role.startswith("priority_payload:")
                }
            ),
            "original priority manifest completeness differs",
        )
        require(
            digest(self.raw["priority_evidence_manifest"])
            == R["evidence_manifest_sha256"],
            "original Ba018 manifest differs from transport index",
        )
        proposal = self.json("priority_payload:proposal.json")
        presence = self.json("priority_payload:accepted-presence.json")
        recovery = self.json("priority_payload:receipt-recovery.json")
        bio_role = "raw_official_body:" + profile + ".html.gz"
        bio_receipt = self.json(
            "original_acquisition_receipt:" + profile + ".receipt.json"
        )
        self._official(bio_receipt["url"], profile)
        self._official(bio_receipt["final_url"], profile)
        require(
            bio_receipt["status"] == 200
            and bio_receipt["sha256"] == W[bio_role]["decoded_sha256"]
            and bio_receipt["compressed_sha256"] == W[bio_role]["sha256"],
            "bio acquisition/body binding differs",
        )
        facts = biography_facts(
            self.raw[bio_role], dict(bio_receipt, sha256=W[bio_role]["decoded_sha256"])
        )
        require(
            facts["sex"] == identity["sex"]
            and facts["fis_code"] == identity["fis_code"]
            and facts["official_birthdate_precision"] == "day",
            "official bio code/sex/DOB precision mismatch",
        )
        p = proposal["source_identity"]
        require(
            p["fis_competitor_id"] == profile
            and p["fis_code"] == facts["fis_code"]
            and p["official_full_DOB"] == facts["official_birthdate_iso"]
            and p["official_name"] == facts["official_name"]
            and p["official_nation"] == facts["official_nation_code"],
            "proposal is not raw biography evidence",
        )
        require(
            proposal["proposed_existing_canonical_id"] == target,
            "proposed canonical binding differs",
        )
        events = {}
        require(len(recovery) == 2, "exact two retained profile views required")
        for entry in recovery:
            season = entry["requested_season"]
            role = (
                "raw_official_body:" + profile + "-" + str(season) + "-results.html.gz"
            )
            receipt_role = (
                "original_acquisition_receipt:"
                + profile
                + "-"
                + str(season)
                + "-results.receipt.json"
            )
            require(
                role in self.raw and receipt_role in self.raw,
                "missing source receipt/body",
            )
            q = self._official(entry["url"], profile)
            self._official(entry["final_url"], profile)
            require(
                q.get("seasoncode") == [str(season)] and q.get("limit") == ["50"],
                "profile query scope differs",
            )
            receipt = self.json(receipt_role)
            require(
                receipt["status"] == 200
                and receipt.get("error_type") == "ValueError"
                and entry["no_network_retry"] is True
                and entry["original_local_envelope_status"]
                == "failed_ValueError_after_body_save",
                "original envelope failure must be preserved",
            )
            require(
                digest(self.raw[receipt_role])
                == entry["original_attempt_receipt_sha256"]
                and entry["sha256"] == W[role]["decoded_sha256"]
                and entry["compressed_sha256"] == W[role]["sha256"],
                "recovered receipt/body differs",
            )
            observed = biography_facts(
                self.raw[role],
                {
                    "url": entry["url"],
                    "final_url": entry["final_url"],
                    "fis_competitor_id": profile,
                    "sha256": W[role]["decoded_sha256"],
                },
            )
            require(observed == facts, "profile views disagree on biography/precision")
            events[W[role]["decoded_sha256"]] = self._profile(self.raw[role], profile)
        required = sem["required_profile_bridges"]
        dated = set()
        keys = set()
        for bridge in required:
            e = bridge["official_profile_event"]
            key = (
                e["source_event_id"],
                e["Date"],
                e["City"],
                e["Distance"],
                e["Place_display"],
            )
            require(
                e["positive_profile_place"] is True
                and e["Place_display"].isdigit()
                and int(e["Place_display"]) > 0,
                "positive profile place required",
            )
            require(
                events.get(e["body_sha256"], []).count(key) == 1,
                "raw profile bridge missing/duplicate/wrong place",
            )
            dated.add(key[0])
            keys.add(key[1:])
        require(
            len(dated) == sem["distinct_profile_event_count"] == 3,
            "three distinct profile events required",
        )
        direct = sem["required_native_final"]
        native_role = "raw_official_body:FIS-" + direct["source_event_id"] + ".html"
        body = self.raw[native_role]
        require(
            digest(body) == direct["source_html_sha256"], "native final source differs"
        )
        soup = BeautifulSoup(body.decode("utf-8"), "html.parser")
        selected = soup.select("select#raceid option[selected]")
        require(
            len(selected) == 1
            and selected[0].get("value") == direct["source_event_id"],
            "native final selected event differs",
        )
        match = re.fullmatch(
            r"(\d{2}\.\d{2}\.\d{4}) - (.+?) \| (WC|WSC|OWG)",
            selected[0].get_text(" ", strip=True),
        )
        require(match is not None, "native final label unverified")
        day = datetime.strptime(match[1], "%d.%m.%Y").date().isoformat()
        kind = (
            ("Women" if identity["sex"] == "L" else "Men")
            + "'s "
            + direct["registered_discipline"]
        )
        require(
            day == direct["registered_event_date"] and match[2] == kind,
            "native final date/discipline/sex differs",
        )
        dates = {
            n.get("data-date") for n in soup.select(".event-header__date [data-date]")
        }
        header = soup.select(".event-header__kind")
        require(
            dates == {day}
            and len(header) == 1
            and header[0].get_text(" ", strip=True) == kind,
            "native final header differs",
        )
        tables = soup.select("#events-info-results")
        require(len(tables) == 1, "native final classified table required")
        native = []
        for row in tables[0].select("a.table-row[href]"):
            q = parse_qs(urlparse(row["href"]).query)
            if q.get("competitorid") == [profile]:
                self._official(row["href"], profile)
                native.append(row)
        require(len(native) == 1, "unique native classified row required")
        grid = native[0].select(".g-row.justify-sb")
        require(len(grid) == 1, "native cells missing")
        cells = [
            n.get_text(" ", strip=True)
            for n in grid[0].find_all("div", recursive=False)
        ]
        require(
            cells == direct["literal_cells"]
            and cells[0].isdigit()
            and int(cells[0]) == direct["scope_native_observation"]["official_place"]
            and direct["scope_native_observation"]["result_status"] == "FINISHED"
            and cells[2] == identity["fis_code"],
            "native final literal rank/code/status differs",
        )
        table_header = tables[0].find_previous(class_="table__head")
        require(
            table_header is not None
            and table_header.get_text(" ", strip=True) == direct["literal_header"],
            "native classification header differs",
        )
        accepted = direct["accepted_stored_row"]
        keys.add(tuple(accepted[k] for k in ("Date", "City", "Distance", "Place")))
        global_ids = {k: set() for k in keys}
        for role, path in [
            (
                "existing_ladies_primary",
                "elo/python/alpine/polars/excel365/ladies_chrono.csv",
            ),
            (
                "existing_ladies_archive",
                "elo/python/alpine/polars/excel365/all_ladies_scrape.csv",
            ),
        ]:
            got = self._csv(role, path, keys)
            for k, ids in got.items():
                global_ids[k].update(ids)
        require(
            all(ids == {target} for ids in global_ids.values()),
            "catalog event candidate ambiguity or absence",
        )
        for receipt in presence["catalog_identity_records"]:
            rows = self.catalogs[receipt["source_path"]]
            require(
                rows == receipt["rows"] and len(rows) == receipt["row_count"],
                "all accepted subject metadata/row hashes differ",
            )

        def accepted_row(path, line):
            found = [r for r in self.catalogs[path] if r["csv_line"] == line]
            require(len(found) == 1, "unique accepted source locator required")
            return found[0]

        for b in required:
            row = accepted_row(b["accepted_source_path"], b["accepted_csv_line"])
            e = b["official_profile_event"]
            require(
                row["full_row_sha256"] == b["accepted_full_row_sha256"]
                and row["ID"] == target
                and [row[k] for k in ("Date", "City", "Distance", "Place")]
                == [e[k] for k in ("Date", "City", "Distance", "Place_display")],
                "source bridge row binding differs",
            )
        row = accepted_row(
            "elo/python/alpine/polars/excel365/ladies_chrono.csv",
            accepted["accepted_source_row"],
        )
        require(
            row["full_row_sha256"] == direct["accepted_row_full_sha256"]
            and all(row[k] == v for k, v in accepted.items() if k in row),
            "direct source positive-place bridge differs",
        )
        require(
            direct["physical_venue_alias_adopted"] is False
            and direct["incompatible_sources_bypassed"] is False,
            "venue/source hold cannot be bypassed",
        )
        self.bio = facts

    def binding(self, base):
        i = self.R["source_identity"]
        key = (i["sex"], i["fis_competitor_id"])
        require(
            all(
                (r["sex"], r["fis_competitor_id"]) != key
                and (r["sex"], r["canonical_athlete_id"])
                != (key[0], self.R["canonical_athlete_id"])
                for r in base
            ),
            "reconciliation overlaps existing binding/canonical identity or stale token",
        )
        row = {
            "sex": key[0],
            "source_namespace": i["source_namespace"],
            "fis_competitor_id": key[1],
            "fis_code": i["fis_code"],
            "canonical_athlete_id": self.R["canonical_athlete_id"],
            "authority": self.roles["identity_reconciliation_policy"]["sha256"],
            "decision_sha256": self.roles["identity_reconciliation_root_decision"][
                "sha256"
            ],
            "official_profile_sha256": self.witness_map[
                "raw_official_body:" + key[1] + ".html.gz"
            ]["decoded_sha256"],
            "prior_rating_state_inferred": False,
        }
        return sorted([*base, row], key=lambda b: (b["sex"], b["fis_competitor_id"]))

    def validate_binding(self, rows):
        i = self.R["source_identity"]
        key = (i["sex"], i["fis_competitor_id"])
        actual = [r for r in rows if (r["sex"], r["fis_competitor_id"]) == key]
        expected = self.binding(
            [r for r in rows if (r["sex"], r["fis_competitor_id"]) != key]
        )
        target = [r for r in expected if (r["sex"], r["fis_competitor_id"]) == key]
        require(
            actual == target,
            "saved reconciled identity binding/evidence metadata differs",
        )
