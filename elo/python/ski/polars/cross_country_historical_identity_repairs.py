"""Two reviewed FirstSkiSport result corrections; never a person/name merge.

Apply before querying athlete metadata so the target's birthday is fetched.
The distinct L199/L5403 entries at Rybinsk2009 remain separate. Raw evidence:
FIS11666 (2007-01-21,33),13722 (2007-12-16,44),15237 (2009-01-31,26/42).
"""
from datetime import date

class HistoricalIdentityRepairError(ValueError):
    pass

RULES = (
    dict(date="2007-01-21", sex="L", city="Rybinsk", event="World Cup",
         distance="Sprint", technique="F", mass_start="0", place="33",
         source_id="199", target_id="5403", fis_native="120556", fis_code="3485347",
         official_race="11666", evidence="audit/xc-results-first-seasons2001-2010-20261210/kuznetsova-local-official-investigation.json#2007-01-21"),
    dict(date="2007-12-16", sex="L", city="Rybinsk", event="World Cup",
         distance="Sprint", technique="F", mass_start="0", place="44",
         source_id="199", target_id="5403", fis_native="120556", fis_code="3485347",
         official_race="13722", evidence="audit/xc-results-first-seasons2001-2010-20261210/kuznetsova-local-official-investigation.json#2007-12-16"),
)

def _day(value):
    value=str(value)
    if len(value)==8 and value.isascii() and value.isdigit():
        value=f"{value[:4]}-{value[4:6]}-{value[6:]}"
    return date.fromisoformat(value).isoformat()


def resolve_result_id(*, source_id, sex, raced, city, event, distance,
                      technique, mass_start, place):
    """Exact reviewed event/row scope. Same name elsewhere is irrelevant."""
    source_id=str(source_id)
    candidates=[r for r in RULES if sex==r["sex"] and _day(raced)==r["date"]
                and source_id in {r["source_id"],r["target_id"]}]
    if not candidates:
        return source_id
    if len(candidates)!=1:
        raise HistoricalIdentityRepairError("ambiguous reviewed result rule")
    rule=candidates[0]
    actual=(str(city),str(event),str(distance),str(technique),str(mass_start),str(place))
    expected=tuple(rule[k] for k in ("city","event","distance","technique","mass_start","place"))
    if actual!=expected:
        raise HistoricalIdentityRepairError("reviewed historical event/placing changed; do not guess identity")
    return rule["target_id"]


def repair_firstski_race(results, race_table, sex):
    """Copy source rows, changing only the two reviewed result IDs before DOB lookup."""
    if len(race_table)!=9:
        raise HistoricalIdentityRepairError("complete FirstSkiSport race metadata required")
    day=_day(race_table[0]);out=[];guarded=False
    for result in results:
        row=dict(result)
        source=str(row["ID"])
        target=resolve_result_id(source_id=source,sex=sex,raced=day,
            city=race_table[1],event=race_table[3],distance=race_table[4],
            technique=race_table[6],mass_start=race_table[5],place=row["Place"])
        if target!=source:
            if row.get("Birthday") is not None:
                raise HistoricalIdentityRepairError("identity correction must precede athlete birthday lookup")
            row["ID"]=target
        if any(r["date"]==day and r["sex"]==sex and source in {r["source_id"],r["target_id"]} for r in RULES):
            guarded=True
        out.append(row)
    if guarded:
        affected=[str(r["ID"]) for r in out if str(r["ID"]) in {"199","5403"}]
        if len(affected)!=len(set(affected)):
            raise HistoricalIdentityRepairError("corrected event contains duplicate person; preserve for review")
    return out
