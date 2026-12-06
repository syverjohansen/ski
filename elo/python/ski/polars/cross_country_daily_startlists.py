"""Daily individual fields only: accepted resolved pool plus explicit identity holds.

Legacy weekly/Fantasy/Tour/team entry points and their defaults are untouched.
"""
from __future__ import annotations
import argparse
import csv
import hashlib
import io
import json
import math
import tempfile
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from bs4 import BeautifulSoup
from cross_country_archive_identity import PredictionIdentityHold

SCHEMA = "nordicnumbers.cross-country-daily-field/v1"
MAX_SOURCE_BYTES = 16 * 1024 * 1024
SOURCE_FIELDS = ("fis_competitor_id", "fis_code", "fis_name", "fis_nation", "source_order")
MAP_FIELDS = (*SOURCE_FIELDS, "status", "canonical_id", "canonical_name", "canonical_nation", "reason")
REVIEW_FIELDS = ("sex", "fis_competitor_id", "fis_code", "fis_name", "fis_nation", "reason", "race_id", "source_url", "source_sha256", "candidate_identities")
ELO_FIELDS = ("Elo", "Distance_Elo", "Distance_C_Elo", "Distance_F_Elo", "Sprint_Elo", "Sprint_C_Elo", "Sprint_F_Elo", "Classic_Elo", "Freestyle_Elo")


class DailyFieldError(ValueError):
    pass


class Athlete(tuple):
    def __new__(cls, row):
        item = super().__new__(cls, (row["fis_name"], row["fis_nation"]))
        item.fis_competitor_id, item.fis_code = row["fis_competitor_id"], row["fis_code"]
        return item


def parsed_date(value):
    for fmt in ("%Y-%m-%d", "%m/%d/%Y"):
        try: return datetime.strptime(value, fmt).date()
        except ValueError: pass
    raise DailyFieldError("invalid daily schedule date")


def race_id(url):
    parsed = urlparse(url); query = parse_qs(parsed.query)
    value = query.get("raceid", [""])[0]
    if (parsed.scheme != "https" or parsed.hostname not in {"www.fis-ski.com", "fis-ski.com"}
            or query.get("sectorcode") != ["CC"] or not value.isascii() or not value.isdigit() or int(value) < 1):
        raise DailyFieldError("invalid official XC source URL")
    return value


def parse_field(data):
    if not data or len(data) > MAX_SOURCE_BYTES:
        raise DailyFieldError("empty or oversized official source")
    soup = BeautifulSoup(data.decode("utf-8-sig"), "html.parser"); rows, seen = [], set()
    anchors = soup.select("a.table-row")
    if not anchors: raise DailyFieldError("official source has no athlete rows")
    for order, row in enumerate(anchors, 1):
        query = parse_qs(urlparse(row.get("href", "")).query)
        native = query.get("competitorid", [""])[0]
        if query.get("sectorcode") not in (["CC"], ["Cc"], ["cC"], ["cc"]) or not native.isascii() or not native.isdigit() or int(native) < 1 or native in seen:
            raise DailyFieldError("invalid or duplicate official native identity")
        name = row.select_one(".athlete-name") or row.select_one("div.g-lg-18.g-md-18.g-sm-16.g-xs-16.justify-left.bold") or row.select_one("div.g-lg-12.g-md-12.g-sm-11.g-xs-8.justify-left.bold")
        nation = row.select_one(".country__name-short")
        code = row.select_one(".justify-right.gray.pr-1")
        if name is None or nation is None or not name.get_text(strip=True) or not nation.get_text(strip=True):
            raise DailyFieldError("official athlete row is malformed")
        seen.add(native)
        rows.append(dict(fis_competitor_id=native, fis_code=code.get_text(strip=True) if code else "",
                         fis_name=" ".join(name.get_text().split()), fis_nation=nation.get_text(strip=True), source_order=str(order)))
    return rows


def _csv(rows, fields):
    out = io.StringIO(newline=""); writer = csv.DictWriter(out, fieldnames=fields, lineterminator="\n")
    writer.writeheader(); writer.writerows(rows); return out.getvalue().encode()


def _write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(data); temporary = Path(handle.name)
    temporary.replace(path)


def build_daily_fields(*, schedule_bytes, logical_date, output_root, data_root, fetch, resolve, make_row):
    """Inject services for tiny tests; no resolver defaults or history reads here."""
    output_root, data_root = Path(output_root), Path(data_root)
    if output_root.exists(): raise DailyFieldError("daily field output already exists")
    output_root.mkdir(parents=True)
    def retain(relative, data):
        _write(output_root / relative, data)
        return dict(file=relative, bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
    reader = csv.DictReader(io.StringIO(schedule_bytes.decode("utf-8-sig"), newline=""))
    fields = reader.fieldnames or []; scheduled = list(reader)
    required = {"Date", "Sex", "City", "Country", "Distance", "Technique", "Race", "Startlist"}
    if (not required <= set(fields) or len(set(fields)) != len(fields) or not scheduled
            or any(None in row or any(value is None for value in row.values()) for row in scheduled)):
        raise DailyFieldError("daily individual schedule is empty or malformed")
    report = dict(schema_version=SCHEMA, logical_date=logical_date.isoformat(), status="building", prediction_eligible=False,
                  official_schedule=retain("official-schedule.csv", schedule_bytes), events=[], candidates={})
    def seal(): _write(output_root / "report.json", (json.dumps(report, indent=2, sort_keys=True)+"\n").encode())
    seal()
    try:
        seen = set(); held = set(); all_resolved = defaultdict(set)
        for index, scheduled_row in enumerate(scheduled, 1):
            if (parsed_date(scheduled_row["Date"]) != logical_date or scheduled_row["Sex"] not in {"M", "L"}
                    or scheduled_row["Distance"] in {"Rel", "Ts", "Mix"}):
                raise DailyFieldError("daily schedule contains unsupported events")
            rid = race_id(scheduled_row["Startlist"]); sex = scheduled_row["Sex"]
            if rid in seen: raise DailyFieldError("duplicate daily source event")
            seen.add(rid)
            source = fetch(scheduled_row["Startlist"])
            descriptor = retain(f"sources/{index}-{rid}.html", source)
            official = parse_field(source)
            event = dict(index=index, race_id=rid, sex=sex, schedule=scheduled_row, source=descriptor,
                         official_rows=len(official), mappings=[], omitted_identities=[])
            report["events"].append(event)
            by_id = defaultdict(list)
            for row in official:
                mapped = dict(row, status="omitted", canonical_id="", canonical_name="", canonical_nation="", reason="")
                try:
                    accepted = resolve(Athlete(row), sex, logical_date)
                    if (not isinstance(accepted.get("Skier"),str) or not accepted["Skier"].strip()
                            or not isinstance(accepted.get("Nation"),str)):
                        raise PredictionIdentityHold("Accepted identity metadata is unavailable")
                    value = accepted["ID"]
                    if (value is None or isinstance(value,bool) or isinstance(value,float) and not math.isfinite(value)):
                        raise DailyFieldError("accepted identity has an invalid ID")
                    aid = str(value).removesuffix(".0").strip()
                    if aid.casefold() in {"none","nan","null","true","false","unknown","<na>"}:
                        raise DailyFieldError("accepted identity has a placeholder ID")
                    if not aid or not accepted.get("Skier"): raise DailyFieldError("accepted identity is unusable")
                    mapped.update(status="modeled", canonical_id=aid, canonical_name=accepted["Skier"], canonical_nation=accepted.get("Nation", ""))
                    mapped["_accepted"] = accepted
                    all_resolved[sex, row["fis_competitor_id"]].add(aid)
                    by_id[aid].append(mapped)
                except PredictionIdentityHold as error:
                    mapped["reason"] = str(error)
                    held.add((sex, row["fis_competitor_id"]))
                event["mappings"].append(mapped)
            for members in by_id.values():
                if len(members) > 1:
                    for row in members: held.add((sex, row["fis_competitor_id"]))
            # Do not serialize accepted rating vectors in the identity report.
            report["events"][-1] = event
        held |= {key for key, identities in all_resolved.items() if len(identities) > 1}
        pools = defaultdict(dict); active_rows = []; reviews = []
        for event in report["events"]:
            sex = event["sex"]; gender = "men" if sex=="M" else "ladies"
            for row in event["mappings"]:
                if (sex, row["fis_competitor_id"]) in held:
                    row.update(status="omitted", canonical_id="", canonical_name="", canonical_nation="",
                               reason=row["reason"] or "Conflicting native/canonical identity requires review")
            modeled = [row for row in event["mappings"] if row["status"]=="modeled"]
            event["modeled_rows"] = len(modeled); event["omitted_rows"] = event["official_rows"]-len(modeled)
            event["coverage_ratio"] = len(modeled)/event["official_rows"]
            event["model_sheet"] = None
            if modeled:
                active_rows.append(event["schedule"])
                ordinal = 1 + sum(e.get("model_sheet") is not None and e["sex"]==sex for e in report["events"][:event["index"]-1])
                event["model_sheet"] = f"{'Men' if sex=='M' else 'Ladies'} Race {ordinal}"
                for row in modeled:
                    aid = row["canonical_id"]
                    candidate = pools[gender].setdefault(aid, make_row(row, row["_accepted"], event["schedule"]))
                    candidate[f"Race{ordinal}_Prob"] = 1.0
            for row in event["mappings"]:
                row.pop("_accepted", None)
                if row["status"]=="omitted":
                    omission = {key: row[key] for key in SOURCE_FIELDS if key!="source_order"}
                    omission.update(sex=sex, reason=row["reason"], prediction_status="unknown", omitted_from_prediction=True,
                                    race_id=event["race_id"], source_url=event["schedule"]["Startlist"], source_sha256=event["source"]["sha256"], candidate_identities=[])
                    event["omitted_identities"].append(omission)
                    reviews.append({k:json.dumps(v) if isinstance(v,list) else v for k,v in omission.items() if k in REVIEW_FIELDS})
            event["mapping"] = retain(f"mappings/{event['index']}-{event['race_id']}.csv", _csv(event.pop("mappings"), MAP_FIELDS))
        report["review_rows"] = len(reviews)
        report["review_sidecar"] = retain("unresolved_identities.csv", _csv(reviews, REVIEW_FIELDS))
        model_schedule_bytes = _csv(active_rows, fields)
        report["model_schedule"] = retain("model-schedule.csv", model_schedule_bytes)
        for gender, pool in pools.items():
            count = sum(e["model_sheet"] is not None and ("men" if e["sex"]=="M" else "ladies")==gender for e in report["events"])
            for row in pool.values():
                for i in range(1,count+1): row.setdefault(f"Race{i}_Prob", 0.0)
            rows = sorted(pool.values(), key=lambda row:(-float(row["Race_Elo"]),-float(row["Price"]),str(row["ID"])))
            output_fields = list(dict.fromkeys(k for row in rows for k in row))
            data = _csv(rows, output_fields)
            report["candidates"][gender] = retain(f"candidates/startlist_races_{gender}.csv", data)
            _write(data_root / f"startlist_races_{gender}.csv", data)
        for gender in {"men","ladies"}-set(pools):
            _write(data_root / f"startlist_races_{gender}.csv", _csv([], ["ID","Skier","Nation","In_FIS_List"]))
        report.update(status=("ready_with_warnings" if reviews else "ready") if pools else "blocked", prediction_eligible=bool(pools))
        seal()
        if not pools: raise DailyFieldError("no usable accepted daily prediction pool")
        _write(data_root / "races.csv", model_schedule_bytes)
        return report
    except Exception as error:
        report.update(status="failed" if report["status"]!="blocked" else "blocked", prediction_eligible=False, error=type(error).__name__)
        # Remove only in-memory accepted rating values before retaining failure evidence.
        for event in report["events"]:
            for row in event.get("mappings",[]): row.pop("_accepted",None)
        seal(); raise


def fetch_source(url):
    import requests
    with requests.get(url, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"}, timeout=(10,30), stream=True) as response:
        response.raise_for_status(); race_id(response.url)
        if race_id(response.url) != race_id(url): raise DailyFieldError("official source redirected to another event")
        chunks=[]; size=0
        for chunk in response.iter_content(65536):
            size += len(chunk)
            if size > MAX_SOURCE_BYTES: raise DailyFieldError("official source exceeds byte limit")
            chunks.append(chunk)
        return b"".join(chunks)


def main():
    parser=argparse.ArgumentParser(); parser.add_argument("--schedule",type=Path,required=True); parser.add_argument("--data-root",type=Path,required=True)
    parser.add_argument("--logical-date",type=date.fromisoformat,required=True); parser.add_argument("--output-root",type=Path,required=True); args=parser.parse_args()
    # Reuse the existing daily row calculations. No legacy entry point is executed.
    import importlib.util
    spec=importlib.util.spec_from_file_location("xc_legacy_startlist_rows",Path(__file__).with_name("startlist-scrape-races.py"))
    legacy=importlib.util.module_from_spec(spec); spec.loader.exec_module(legacy)
    from cross_country_archive_identity import prediction_identity
    import pandas as pd
    scores, histories, prices = {}, {}, legacy.get_fantasy_prices()
    def resolve(athlete,sex,cutoff):
        gender="men" if sex=="M" else "ladies"
        if gender not in scores:
            path=args.data_root/f"{gender}_chrono_pred.csv"
            scores[gender]=legacy.get_latest_elo_scores(str(path),strict=True); histories[gender]=pd.read_csv(path)
        converted = legacy.convert_to_first_last(athlete[0])
        processed = legacy.MANUAL_NAME_MAPPINGS.get(athlete[0], legacy.MANUAL_NAME_MAPPINGS.get(converted, converted))
        accepted = prediction_identity(athlete,scores[gender],gender,args.data_root,cutoff.isoformat(),
                                       processed_name=processed,allow_unrated=False)
        if any(value is None or not math.isfinite(float(value)) for key in ELO_FIELDS for value in [accepted.get(key)]):
            raise PredictionIdentityHold(f"Accepted prediction features unavailable: {sex}/{athlete[0]}")
        return accepted
    def make_row(source,accepted,race):
        gender="men" if race["Sex"]=="M" else "ladies"
        priority=legacy.get_elo_priority(race["Distance"],race["Technique"])
        recent=legacy.get_recent_competitors(histories[gender],race)
        return {"FIS_Name":source["fis_name"],"Skier":accepted["Skier"],"ID":accepted["ID"],"Nation":accepted.get("Nation",source["fis_nation"]),
                "In_FIS_List":True,"Price":legacy.get_fantasy_price(source["fis_name"],prices),
                **{k:accepted.get(k) for k in ELO_FIELDS},"Race_Elo":legacy.get_race_specific_elo(accepted,priority),
                "Race_Type":f"{race['Distance']}km {race['Technique']}","City":race["City"],"Country":race["Country"],
                "Distance":race["Distance"],"Technique":race["Technique"],"Race_Date":race["Date"],
                "Recent_Competitor":accepted["Skier"] in recent}
    report=build_daily_fields(schedule_bytes=args.schedule.read_bytes(),logical_date=args.logical_date,output_root=args.output_root,
                              data_root=args.data_root,fetch=fetch_source,resolve=resolve,make_row=make_row)
    print(json.dumps({k:v for k,v in report.items() if k not in {"events"}},indent=2))


if __name__=="__main__": main()
