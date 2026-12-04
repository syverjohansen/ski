"""Bounded public native reply witnesses; never a roster/identity authority.

Only a fixed logged-out status page is supported. JavaScript is not executed.
The result contains reply IDs and namespace bindings, never third-party text.
"""

from __future__ import annotations
import base64
import hashlib
import json
import re
from datetime import UTC, date, datetime
from html.parser import HTMLParser
from urllib.request import Request, HTTPRedirectHandler, build_opener

MAX_PUBLIC_CONTEXT_BYTES = 2 * 1024 * 1024
SOURCE_AUTHOR_ID = "1197169431966896129"
SOURCE_HANDLE = "FantasyXC"
TIMELINE_ID = "LoggedOutRepliesProduct-Timeline"


class ReplyContextError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise ReplyContextError(message)


def status_url(status_id):
    require(
        type(status_id) is str and re.fullmatch(r"[0-9]+", status_id),
        "invalid public status ID",
    )
    return "https://x.com/FantasyXC/status/" + status_id


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ReplyContextError("public reply context redirects are forbidden")


def fetch_reply_context(status_id, *, opener=None, timeout=20):
    url = status_url(status_id)
    request = Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (compatible; NordicNumbers/1.0)",
            "Accept": "text/html",
            "Accept-Encoding": "identity",
        },
    )
    open_url = opener or build_opener(_NoRedirect()).open
    with open_url(request, timeout=timeout) as response:
        require(
            response.status == 200 and response.geturl() == url,
            "wrong public reply response/status URL",
        )
        media = response.headers.get("Content-Type", "").lower()
        require(
            media.split(";", 1)[0].strip() == "text/html",
            "public reply context must be HTML",
        )
        charset = re.search(r"charset\s*=\s*[\"']?([^;\"'\s]+)", media)
        require(
            charset is None or charset.group(1) in {"utf-8", "utf8"},
            "public reply context must use UTF-8",
        )
        require(
            response.headers.get("Content-Encoding", "identity").lower() == "identity",
            "encoded public context is unsupported",
        )
        raw = response.read(MAX_PUBLIC_CONTEXT_BYTES + 1)
    require(0 < len(raw) <= MAX_PUBLIC_CONTEXT_BYTES, "public reply context byte cap")
    return raw


class _Page(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.scripts = []
        self.in_script = False
        self.articles = []
        self.active_article = None

    def handle_starttag(self, tag, attrs):
        if tag == "script":
            self.in_script = True
            self.scripts.append("")
        if tag == "article":
            require(self.active_article is None, "nested public article")
            self.active_article = {"links": set(), "text": ""}
        if tag == "a" and self.active_article is not None:
            href = dict(attrs).get("href")
            if href:
                self.active_article["links"].add(href)

    def handle_endtag(self, tag):
        if tag == "script":
            self.in_script = False
        if tag == "article" and self.active_article is not None:
            self.articles.append(self.active_article)
            self.active_article = None

    def handle_data(self, data):
        if self.in_script:
            self.scripts[-1] += data
        elif self.active_article is not None:
            self.active_article["text"] += data + " "


def _pairs(items):
    result = {}
    for key, value in items:
        require(key not in result, "duplicate public JSON key")
        result[key] = value
    return result


def _walk(value):
    pending = [value]
    count = 0
    while pending:
        node = pending.pop()
        count += 1
        require(count <= 30000, "public context structure cap")
        if isinstance(node, dict):
            yield node
            pending.extend(reversed(list(node.values())))
        elif isinstance(node, list):
            pending.extend(reversed(node))


def _native_id(value, namespace, rest_id):
    require(
        type(rest_id) is str and re.fullmatch(r"[0-9]+", rest_id),
        "unresolved native ID",
    )
    require(type(value) is str, "missing native namespace ID")
    try:
        decoded = base64.b64decode(value, validate=True).decode("ascii")
    except (ValueError, UnicodeError) as exc:
        raise ReplyContextError("invalid native namespace ID") from exc
    require(decoded == namespace + ":" + rest_id, "native stable ID/namespace mismatch")


def _squash(text):
    return re.sub(r"\s+", " ", text).strip()


def parse_reply_context(
    payload: bytes,
    *,
    focal_status_id: str,
    items: list[dict],
    logical_date: date,
    as_of: date,
):
    """Re-derive exact native coverage against the unchanged captured source graph."""
    status_url(focal_status_id)
    require(
        type(payload) is bytes and 0 < len(payload) <= MAX_PUBLIC_CONTEXT_BYTES,
        "public context byte cap",
    )
    try:
        page = _Page()
        page.feed(payload.decode("utf-8", errors="strict"))
        page.close()
        scripts = [s for s in page.scripts if TIMELINE_ID in s]
        require(len(scripts) == 1, "missing/ambiguous logged-out conversation")
        matches = list(re.finditer(r"\bvalue\s*:\s*", scripts[0]))
        require(len(matches) == 1, "ambiguous public JSON string")
        value, _ = json.JSONDecoder().raw_decode(scripts[0][matches[0].end() :])
        require(type(value) is str, "public JSON payload must be a string")
        document = json.loads(
            value,
            object_pairs_hook=_pairs,
            parse_constant=lambda _: (_ for _ in ()).throw(
                ReplyContextError("nonfinite public JSON")
            ),
        )
        timeline = document["data"]["threaded_conversation_with_injections_v2"]
        require(timeline["id"] == TIMELINE_ID, "wrong conversation timeline")
        require(set(timeline) == {"id", "instructions"}, "unknown timeline fields")
        instructions = timeline["instructions"]
        require(
            type(instructions) is list and instructions,
            "missing pagination instructions",
        )
        allowed = {
            "TimelineClearCache",
            "TimelineAddEntries",
            "TimelineTerminateTimeline",
        }
        require(
            all(i.get("__typename") in allowed for i in instructions),
            "unknown pagination instruction",
        )
        instruction_fields = {
            "TimelineClearCache": {"__typename"},
            "TimelineAddEntries": {"__typename", "entries"},
            "TimelineTerminateTimeline": {"__typename", "direction"},
        }
        require(
            all(set(i) == instruction_fields[i["__typename"]] for i in instructions),
            "unknown timeline instruction fields",
        )
        terminations = [
            i.get("direction")
            for i in instructions
            if i["__typename"] == "TimelineTerminateTimeline"
        ]
        require(
            sorted(terminations) == ["Bottom", "Top"], "incomplete timeline termination"
        )
        timeline_types = allowed | {
            "TimelineTimelineItem",
            "TimelineTimelineModule",
            "TimelineTweet",
        }
        nodes = list(_walk(timeline))
        for node in nodes:
            kind = str(node.get("__typename", ""))
            pagination_keys = {
                "pageinfo",
                "pagination",
                "continuation",
                "continuationtoken",
                "hasnextpage",
                "haspreviouspage",
                "nextpage",
                "previouspage",
                "hasmore",
                "hasmoreitems",
                "nexttoken",
            }
            normalized_keys = {re.sub(r"[^a-z0-9]", "", str(k).lower()) for k in node}
            require(
                not normalized_keys & pagination_keys
                and not any("continuation" in k for k in normalized_keys),
                "unknown nested pagination fields",
            )
            require(
                "cursor" not in kind.lower()
                and not any("cursor" in str(k).lower() for k in node),
                "nested cursor/pagination unresolved",
            )
            require(
                not kind.startswith("Timeline") or kind in timeline_types,
                "unknown nested pagination shape",
            )
            require(
                "cursor" not in str(node.get("entry_id", "")).lower(),
                "cursor entry unresolved",
            )
        records = {}
        known = {item["status_id"]: item for item in items}
        require(
            len(known) == len(items) and focal_status_id in known,
            "unknown/duplicate source focal",
        )
        seen_native_ids = set()
        for node in nodes:
            encoded_tweet = False
            if type(node.get("id")) is str:
                try:
                    encoded_tweet = (
                        base64.b64decode(node["id"], validate=True)
                        .decode("ascii")
                        .startswith("Tweet:")
                    )
                except (ValueError, UnicodeError):
                    pass
            native_tweet = (
                node.get("__typename") == "Tweet"
                or "__isTweetResult" in node
                or encoded_tweet
            )
            if not native_tweet:
                require(
                    not {"rest_id", "core", "details"} <= set(node),
                    "unknown native post shape",
                )
                continue
            ident = node.get("rest_id")
            require(
                type(ident) is str and re.fullmatch(r"[0-9]+", ident),
                "malformed native Tweet identity",
            )
            require(
                ident not in seen_native_ids, "duplicate/conflicting native post ID"
            )
            seen_native_ids.add(ident)
            require(
                {"rest_id", "id", "core", "details", "counts"} <= set(node),
                "malformed required native Tweet record",
            )
            require(
                node.get("__typename") == "Tweet"
                and node.get("__isTweetResult", "Tweet") == "Tweet",
                "unknown native post shape",
            )
            _native_id(node.get("id"), "Tweet", ident)
            user = node["core"]["user_results"]["result"]
            require(user.get("__typename") == "User", "unknown native author shape")
            uid = user["rest_id"]
            handle = user["core"]["screen_name"]
            _native_id(user.get("id"), "User", uid)
            require(
                type(handle) is str and re.fullmatch(r"[A-Za-z0-9_]{1,15}", handle),
                "unresolved author handle",
            )
            require(
                (uid == SOURCE_AUTHOR_ID) == (handle == SOURCE_HANDLE),
                "source author ID/handle mismatch",
            )
            count = node["counts"]["reply_count"]
            milliseconds = node["details"]["created_at_ms"]
            require(
                type(count) is int and count >= 0 and type(milliseconds) is int,
                "invalid native counter/timestamp",
            )
            published = datetime.fromtimestamp(milliseconds / 1000, UTC)
            require(
                published.date() <= as_of
                and published.date()
                >= logical_date.fromordinal(logical_date.toordinal() - 30),
                "public reply timestamp outside capture scope",
            )
            parent = node.get("reply_to_results")
            parent_user = node.get("reply_to_user_results")
            parent_id = None
            parent_uid = None
            parent_handle = None
            if parent is not None:
                parent_id = parent["rest_id"]
                _native_id(parent.get("id"), "TweetResults", parent_id)
                require(type(parent_user) is dict, "missing native parent user")
                parent_uid = parent_user["rest_id"]
                _native_id(parent_user.get("id"), "UserResults", parent_uid)
                parent_result = parent_user["result"]
                _native_id(parent_result.get("id"), "User", parent_result["rest_id"])
                require(
                    parent_result["rest_id"] == parent_uid,
                    "parent-user stable ID mismatch",
                )
                parent_handle = parent_result["core"]["screen_name"]
            else:
                require(parent_user is None, "orphan parent user")
            href = "/" + handle + "/status/" + ident
            require(
                any(
                    href in a["links"] or "https://x.com" + href in a["links"]
                    for a in page.articles
                ),
                "native post/author/status differs from visible DOM",
            )
            # Native t.co expansion is byte-bound metadata, never a URL fetch.
            # The mirror expands these links while public full_text keeps t.co.
            text = node["details"]["full_text"]
            require(type(text) is str, "invalid native text")
            expansions = {}
            for entity in node.get("url_entities", []):
                short = entity["url"]
                expanded = entity["expanded_url"]
                require(
                    type(short) is str
                    and type(expanded) is str
                    and short not in expansions,
                    "ambiguous native URL expansion",
                )
                expansions[short] = expanded
            for short, expanded in expansions.items():
                text = text.replace(short, expanded)
            records[ident] = {
                "id": ident,
                "author_id": uid,
                "handle": handle,
                "parent": parent_id,
                "parent_user": parent_uid,
                "parent_handle": parent_handle,
                "count": count,
                "published": published,
                "text": text,
            }
        require(0 < len(records) <= 100, "public record count cap")
        for record in records.values():
            parent_id = record["parent"]
            if parent_id is not None:
                require(parent_id in records, "missing native parent record")
                parent = records[parent_id]
                require(
                    record["parent_user"] == parent["author_id"]
                    and record["parent_handle"] == parent["handle"],
                    "native parent status/user/handle mismatch",
                )
                require(
                    record["published"] >= parent["published"],
                    "reply precedes native parent",
                )
            if record["author_id"] == SOURCE_AUTHOR_ID:
                require(
                    record["id"] in known,
                    "new self continuation requires source capture",
                )
                source = known[record["id"]]
                require(
                    record["count"] == source["source_reply_count"],
                    "source reply counter changed",
                )
                require(
                    record["parent"] == (source.get("self_reply_to_status_id") or None),
                    "source native parent changed",
                )
                require(
                    record["published"]
                    == datetime.fromisoformat(
                        source["published_at"].replace("Z", "+00:00")
                    ),
                    "source native timestamp changed",
                )
                require(
                    _squash(record["text"]) == _squash(source["title"]),
                    "source native text changed",
                )
        focal = records.get(focal_status_id)
        require(
            focal is not None and focal["author_id"] == SOURCE_AUTHOR_ID,
            "wrong focal author",
        )
        children = [r for r in records.values() if r["parent"] == focal_status_id]
        require(
            len(children) == focal["count"],
            "direct reply coverage incomplete/counter changed",
        )
        known_self = {
            i["status_id"]
            for i in items
            if i.get("self_reply_to_status_id") == focal_status_id
        }
        self_children = {
            r["id"] for r in children if r["author_id"] == SOURCE_AUTHOR_ID
        }
        require(self_children == known_self, "new/missing self continuation")
        other = [r for r in children if r["author_id"] != SOURCE_AUTHOR_ID]
        require(other, "no additional native nonself witness")
        return {
            "focal_status_id": focal_status_id,
            "other_reply_ids": sorted(r["id"] for r in other),
            "nonself_bindings": [
                {
                    "status_id": r["id"],
                    "author_id": r["author_id"],
                    "handle": r["handle"],
                    "parent_status_id": r["parent"],
                    "parent_user_id": r["parent_user"],
                }
                for r in other
            ],
            "sha256": hashlib.sha256(payload).hexdigest(),
            "record_count": len(records),
            "third_party_roster_claims_adopted": False,
        }
    except (KeyError, TypeError, ValueError, UnicodeError, RecursionError) as exc:
        if isinstance(exc, ReplyContextError):
            raise
        raise ReplyContextError("unsupported public native conversation") from exc
