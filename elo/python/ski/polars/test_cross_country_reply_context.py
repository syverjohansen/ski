"""Retained public-source fixture, fictional identity histories, zero live HTTP."""

import base64
import copy
import csv
import hashlib
import json
import re
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch
from cross_country_fantasyxc_feed import (
    acquire_feed,
    parse_thread,
    PROFILE_API_ROOT,
    FantasyXCFeedError,
)
from cross_country_fantasyxc_reply_context import (
    parse_reply_context,
    ReplyContextError,
    _Page,
    fetch_reply_context,
    MAX_PUBLIC_CONTEXT_BYTES,
    _NoRedirect,
)
from cross_country_fantasyxc_review import FantasyXCReviewError
import test_cross_country_participation_handoff as handoff

FIX = Path(__file__).parent / "tests/fixtures/fantasyxc-public-replies"
FOCAL = "2127869045999562852"
OTHER = "2127877055584891200"


def native_nodes(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from native_nodes(child)
    elif isinstance(value, list):
        for child in value:
            yield from native_nodes(child)


def rewrite(raw, mutate):
    page = _Page()
    page.feed(raw.decode())
    script = next(s for s in page.scripts if "LoggedOutRepliesProduct-Timeline" in s)
    match = re.search(r"\bvalue\s*:\s*", script)
    value, end = json.JSONDecoder().raw_decode(script[match.end() :])
    doc = json.loads(value)
    mutate(doc)
    replacement = (
        script[: match.end()]
        + json.dumps(json.dumps(doc, ensure_ascii=False), ensure_ascii=False)
        + script[match.end() + end :]
    )
    return raw.decode().replace(script, replacement, 1).encode()


def tweet(doc, ident):
    return next(
        n for n in native_nodes(doc) if n.get("rest_id") == ident and "details" in n
    )


class ReplyContextTests(unittest.TestCase):
    def setUp(self):
        self.raw = (FIX / "public-status.html").read_bytes()
        self.thread = json.loads((FIX / "fresh-thread.json").read_text())
        self.day = date(2026, 12, 4)
        self.items = parse_thread(
            (FIX / "fresh-thread.json").read_bytes(),
            seed_status_id=FOCAL,
            logical_date=self.day,
            as_of=self.day,
            lookback_days=14,
        )

    def parse(self, raw=None):
        return parse_reply_context(
            self.raw if raw is None else raw,
            focal_status_id=FOCAL,
            items=self.items,
            logical_date=self.day,
            as_of=self.day,
        )

    def fixture(self):
        h = handoff.ParticipationHandoffTests()
        h.setUp()
        self.addCleanup(h.doCleanups)
        h.profile["results"].extend(copy.deepcopy(self.thread["thread"]))
        for sex, index in [("M", 0), ("L", 1)]:
            path = h.men if sex == "M" else h.ladies
            with path.open(newline="") as f:
                reader = csv.DictReader(f)
                fields = reader.fieldnames
                rows = list(reader)
            source = self.thread["thread"][index]["text"].splitlines()
            names = source[source.index("Men:" if sex == "M" else "Women:") + 1 :]
            names = names[: names.index("")] if "" in names else names
            if sex == "M":
                names.append("Iivo Niskanen")
            for i, name in enumerate(names):
                rows.append(
                    {
                        "ID": f"fictional-Fin-{sex}-{i}",
                        "Skier": name,
                        "Nation": "Finland",
                        "Date": "2026-11-29",
                        "Season": "2027",
                        "Race": "1",
                    }
                )
            handoff.write(path, fields, rows)
        return h

    def acquire(self, h, raw=None):
        requested = []

        def thread(seed):
            return json.dumps(
                self.thread
                if seed in {r["id"] for r in self.thread["thread"]}
                else h.thread
            ).encode()

        def public(seed):
            requested.append(seed)
            self.assertEqual(seed, FOCAL)
            return self.raw if raw is None else raw

        result = acquire_feed(
            logical_date=h.day,
            as_of=h.day,
            output_dir=h.feed.parent,
            report_path=h.feedreport,
            payload=json.dumps(h.profile).encode(),
            source_url=PROFILE_API_ROOT + "?count=100&with_replies=1&since=1795132800",
            prefer_profile=True,
            allow_network=True,
            resolve_public_replies=True,
            thread_fetcher=thread,
            public_reply_fetcher=public,
            now=h.clock,
        )
        return result, requested

    def test_exact_D_raw_native_coverage_only(self):
        self.assertEqual(
            hashlib.sha256(self.raw).hexdigest(),
            "87ebc884621ebef20ac4acee658a15bbcc8b41fe287bbd62cd7a73928b08e316",
        )
        result = self.parse()
        self.assertEqual(result["other_reply_ids"], [OTHER])
        self.assertEqual(result["record_count"], 5)
        self.assertEqual(
            result["nonself_bindings"][0]["author_id"], "1838262627639668736"
        )
        self.assertNotIn("text", str(result))
        self.assertFalse(result["third_party_roster_claims_adopted"])

    def test_three_reviewed_identity_mutations_reject(self):
        changes = [
            lambda d: tweet(d, OTHER)["core"]["user_results"]["result"].update(
                rest_id="999999999999999999"
            ),
            lambda d: tweet(d, OTHER)["core"]["user_results"]["result"]["core"].update(
                screen_name="impostor"
            ),
            lambda d: tweet(d, OTHER)["reply_to_user_results"].update(
                rest_id="1838262627639668736"
            ),
        ]
        for change in changes:
            with self.subTest(change=change), self.assertRaises(ReplyContextError):
                self.parse(rewrite(self.raw, change))

    def test_nested_cursor_missing_termination_and_duplicate_ID_reject(self):
        def cursor(d):
            d["data"]["threaded_conversation_with_injections_v2"]["instructions"][1][
                "extra"
            ] = {"nested": {"__typename": "TimelineTimelineCursor", "value": "unseen"}}

        def no_end(d):
            d["data"]["threaded_conversation_with_injections_v2"]["instructions"].pop()

        def duplicate(d):
            entries = d["data"]["threaded_conversation_with_injections_v2"][
                "instructions"
            ][1]["entries"]
            entries.append(copy.deepcopy(entries[0]))

        for change in [cursor, no_end, duplicate]:
            with self.subTest(change=change), self.assertRaises(ReplyContextError):
                self.parse(rewrite(self.raw, change))

    def test_missing_reply_counter_parent_timestamp_and_newself_reject(self):
        def absent(d):
            entries = d["data"]["threaded_conversation_with_injections_v2"][
                "instructions"
            ][1]["entries"]
            entries[:] = [
                e for e in entries if e["entry_id"] != "conversationthread-" + OTHER
            ]

        def count(d):
            tweet(d, FOCAL)["counts"]["reply_count"] = 1

        def parent(d):
            tweet(d, OTHER)["reply_to_results"]["rest_id"] = "999999"

        def timestamp(d):
            tweet(d, FOCAL)["details"]["created_at_ms"] += 1000

        def self_reply(d):
            user = tweet(d, OTHER)["core"]["user_results"]["result"]
            user.update(
                rest_id="1197169431966896129",
                id=base64.b64encode(b"User:1197169431966896129").decode(),
            )
            user["core"]["screen_name"] = "FantasyXC"

        for change in [absent, count, parent, timestamp, self_reply]:
            with self.subTest(change=change), self.assertRaises(ReplyContextError):
                self.parse(rewrite(self.raw, change))

    def test_actual_acquire_and_handoff_replay_fixture_without_thirdparty_claim(self):
        h = self.fixture()
        result, requested = self.acquire(h)
        self.assertEqual(requested, [FOCAL])
        self.assertEqual(
            result["source"]["capture_validation"][
                "unresolved_reply_terminal_status_ids"
            ],
            [],
        )
        self.assertLessEqual(result["source"]["capture_validation"]["lookup_count"], 20)
        h.resolve()
        receipt = h.validate()
        self.assertFalse(receipt["public_fantasy_blocked"])
        self.assertIn("reply_context:" + FOCAL, receipt["inputs"])
        feed = json.loads(h.feed.read_text())
        self.assertNotIn(OTHER, {x["status_id"] for x in feed["items"]})
        candidates = json.loads(h.candidates.read_text())
        self.assertFalse(
            any(OTHER in row["source_url"] for row in candidates["candidates"])
        )
        path = h.feed.parent / "reply-contexts" / f"fantasyxc-public-{FOCAL}.html"
        path.write_bytes(path.read_bytes() + b" ")
        with self.assertRaisesRegex(FantasyXCReviewError, "byte binding"):
            h.validate()

    def test_raw_rehashed_stableID_handle_parentuser_mutations_reject_actual_handoff(
        self,
    ):
        for kind in [
            "stable",
            "handle",
            "parentuser",
            "nestedcursor",
            "missingtermination",
            "newself",
            "timestamp",
        ]:
            with self.subTest(kind=kind):
                h = self.fixture()
                self.acquire(h)
                h.resolve()

                def mutation(d):
                    node = tweet(d, OTHER)
                    if kind == "stable":
                        node["core"]["user_results"]["result"]["rest_id"] = (
                            "999999999999999999"
                        )
                    elif kind == "handle":
                        node["core"]["user_results"]["result"]["core"][
                            "screen_name"
                        ] = "impostor"
                    elif kind == "parentuser":
                        node["reply_to_user_results"]["rest_id"] = "1838262627639668736"
                    elif kind == "nestedcursor":
                        d["data"]["threaded_conversation_with_injections_v2"][
                            "instructions"
                        ][1]["nested"] = {"x": {"__typename": "TimelineTimelineCursor"}}
                    elif kind == "missingtermination":
                        d["data"]["threaded_conversation_with_injections_v2"][
                            "instructions"
                        ].pop()
                    elif kind == "timestamp":
                        tweet(d, FOCAL)["details"]["created_at_ms"] += 1000
                    elif kind == "newself":
                        user = node["core"]["user_results"]["result"]
                        user.update(
                            rest_id="1197169431966896129",
                            id=base64.b64encode(b"User:1197169431966896129").decode(),
                        )
                        user["core"]["screen_name"] = "FantasyXC"

                changed = rewrite(self.raw, mutation)
                if kind == "newself":
                    changed = changed.replace(
                        ("/tgrandkatastrof/status/" + OTHER).encode(),
                        ("/FantasyXC/status/" + OTHER).encode(),
                    )
                path = (
                    h.feed.parent / "reply-contexts" / f"fantasyxc-public-{FOCAL}.html"
                )
                path.write_bytes(changed)
                feed = json.loads(h.feed.read_text())
                meta = feed["source"]["reply_contexts"][0]
                oldbytes = meta["bytes"]
                meta.update(
                    bytes=len(changed), sha256=hashlib.sha256(changed).hexdigest()
                )
                feed["source"]["capture_validation"]["source_bytes"] += (
                    len(changed) - oldbytes
                )
                h.feed.write_text(json.dumps(feed))
                report = json.loads(h.feedreport.read_text())
                report["source"] = feed["source"]
                report["outputs"][h.feed.name]["sha256"] = hashlib.sha256(
                    h.feed.read_bytes()
                ).hexdigest()
                h.feedreport.write_text(json.dumps(report))
                h.resolve()
                with self.assertRaisesRegex(
                    FantasyXCReviewError, "public reply context replay"
                ):
                    h.validate()

    def test_invalid_context_retained_but_never_accepted(self):
        h = self.fixture()
        changed = rewrite(
            self.raw, lambda d: tweet(d, FOCAL)["counts"].update(reply_count=0)
        )
        report, _ = self.acquire(h, changed)
        self.assertTrue(report["source"]["capture_validation"]["reply_context_errors"])
        h.resolve()
        with self.assertRaises(FantasyXCReviewError):
            h.validate()
        self.assertTrue(
            (
                h.feed.parent / "reply-contexts" / f"fantasyxc-public-{FOCAL}.html"
            ).exists()
        )

    def test_fixed_public_fetch_media_redirect_and_caps_no_network(self):
        class Response:
            status = 200
            headers = {"Content-Type": "text/html; charset=utf-8"}

            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

            def geturl(self):
                return "https://x.com/FantasyXC/status/" + FOCAL

            def read(self, size):
                return b"<html>fixture</html>"

        response = Response()
        calls = []

        def opener(request, **kwargs):
            calls.append(request.full_url)
            return response

        self.assertEqual(
            fetch_reply_context(FOCAL, opener=opener), b"<html>fixture</html>"
        )
        self.assertEqual(calls, ["https://x.com/FantasyXC/status/" + FOCAL])
        with self.assertRaises(ReplyContextError):
            fetch_reply_context("../escape", opener=opener)
        response.headers = {"Content-Type": "application/json"}
        with self.assertRaises(ReplyContextError):
            fetch_reply_context(FOCAL, opener=opener)
        response.headers = {"Content-Type": "text/html", "Content-Encoding": "gzip"}
        with self.assertRaises(ReplyContextError):
            fetch_reply_context(FOCAL, opener=opener)
        with self.assertRaises(ReplyContextError):
            _NoRedirect().redirect_request(
                None, None, 302, "", {}, "https://elsewhere.invalid"
            )
        with self.assertRaises(ReplyContextError):
            self.parse(b"x" * (MAX_PUBLIC_CONTEXT_BYTES + 1))

    def test_partial_native_records_and_unknown_pagination_block_full_handoff(self):
        def duplicate(d):
            entry = copy.deepcopy(
                d["data"]["threaded_conversation_with_injections_v2"]["instructions"][
                    1
                ]["entries"][0]
            )
            node = next(
                n for n in native_nodes(entry) if n.get("__typename") == "Tweet"
            )
            del node["details"]
            d["data"]["threaded_conversation_with_injections_v2"]["instructions"][1][
                "entries"
            ].append(entry)

        def incomplete(d):
            entry = copy.deepcopy(
                d["data"]["threaded_conversation_with_injections_v2"]["instructions"][
                    1
                ]["entries"][0]
            )
            node = next(
                n for n in native_nodes(entry) if n.get("__typename") == "Tweet"
            )
            del node["details"]
            node.update(
                rest_id="8888888888888888888",
                id=base64.b64encode(b"Tweet:8888888888888888888").decode(),
            )
            entry["entry_id"] = "tweet-8888888888888888888"
            d["data"]["threaded_conversation_with_injections_v2"]["instructions"][1][
                "entries"
            ].append(entry)

        def paging(d):
            d["data"]["threaded_conversation_with_injections_v2"]["page_info"] = {
                "has_next_page": True,
                "continuation_token": "unseen",
            }

        for change, reason in [
            (duplicate, "duplicate/conflicting"),
            (incomplete, "malformed required native Tweet"),
            (paging, "unknown timeline"),
        ]:
            with self.subTest(change=change):
                h = self.fixture()
                self.acquire(h, rewrite(self.raw, change))
                h.resolve()
                with self.assertRaisesRegex(FantasyXCReviewError, reason):
                    h.validate()

    def test_unrelated_incomplete_context_remains_unknown_not_a_global_roster_gate(
        self,
    ):
        h = self.fixture()
        unrelated = copy.deepcopy(h.profile["results"][-1])
        unrelated.update(
            id="123000",
            url="https://x.com/FantasyXC/status/123000",
            text="Unrelated television discussion",
            replying_to=None,
            replies=1,
        )
        h.profile["results"].append(unrelated)

        def thread(seed):
            return json.dumps(
                {"code": 200, "thread": [unrelated]}
                if seed == "123000"
                else self.thread
                if seed in {r["id"] for r in self.thread["thread"]}
                else h.thread
            ).encode()

        def public(seed):
            return (
                self.raw if seed == FOCAL else b"<html>unresolved unrelated page</html>"
            )

        result = acquire_feed(
            logical_date=h.day,
            as_of=h.day,
            output_dir=h.feed.parent,
            report_path=h.feedreport,
            payload=json.dumps(h.profile).encode(),
            source_url=PROFILE_API_ROOT + "?count=100&with_replies=1&since=1795132800",
            prefer_profile=True,
            allow_network=True,
            resolve_public_replies=True,
            thread_fetcher=thread,
            public_reply_fetcher=public,
            now=h.clock,
        )
        self.assertIn(
            "123000",
            result["source"]["capture_validation"][
                "unresolved_reply_terminal_status_ids"
            ],
        )
        h.resolve()
        receipt = h.validate()
        self.assertFalse(receipt["public_fantasy_blocked"])
        self.assertEqual(
            receipt["facts"]["unrelated_reply_context_holds"][0]["status_id"], "123000"
        )

    def test_shared_capture_budget_cannot_be_expanded_by_public_roles(self):
        h = self.fixture()
        with (
            patch("cross_country_fantasyxc_feed.MAX_THREAD_REQUESTS", 2),
            self.assertRaisesRegex(FantasyXCFeedError, "budget"),
        ):
            self.acquire(h)


if __name__ == "__main__":
    unittest.main()
