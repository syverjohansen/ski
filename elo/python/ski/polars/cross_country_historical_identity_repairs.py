"""Reviewed FirstSkiSport event/row corrections; never a person/name merge.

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
    day=_day(race_table[0]);results=repair_lahti_places(results,race_table,sex);out=[];guarded=False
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

# FIS7270,2005-03-06 Lahti10F interval: explicit athlete-bound positions.
# Source excludes the same DNS/DSQ athletes; all68 retained pairwise outcomes/ties are unchanged.
LAHTI_2005_PLACES = (
    ('212', 1, 1),
    ('254', 2, 2),
    ('138', 3, 3),
    ('61', 4, 4),
    ('291', 5, 5),
    ('137', 6, 6),
    ('140', 7, 7),
    ('289', 8, 8),
    ('293', 9, 9),
    ('142', 10, 10),
    ('29', 11, 11),
    ('165', 12, 12),
    ('15', 13, 14),
    ('282', 14, 15),
    ('136', 15, 16),
    ('301', 16, 17),
    ('132', 16, 17),
    ('66', 18, 19),
    ('20', 19, 20),
    ('283', 20, 21),
    ('141', 21, 22),
    ('46', 22, 23),
    ('77', 23, 24),
    ('10', 24, 25),
    ('134', 25, 26),
    ('295', 26, 27),
    ('313', 27, 28),
    ('308', 28, 29),
    ('250', 29, 30),
    ('312', 30, 31),
    ('63', 31, 32),
    ('258', 32, 33),
    ('304', 33, 34),
    ('265', 34, 35),
    ('319', 35, 36),
    ('151', 36, 37),
    ('235', 37, 38),
    ('6', 38, 39),
    ('252', 39, 40),
    ('320', 40, 41),
    ('266', 41, 42),
    ('177', 42, 43),
    ('328', 43, 44),
    ('268', 44, 45),
    ('149', 45, 46),
    ('311', 46, 47),
    ('32', 47, 48),
    ('179', 48, 49),
    ('172', 49, 50),
    ('27', 50, 51),
    ('90', 51, 52),
    ('330', 52, 53),
    ('195', 53, 54),
    ('182', 54, 55),
    ('925', 55, 56),
    ('337', 56, 57),
    ('1871', 57, 58),
    ('302', 58, 59),
    ('170', 59, 60),
    ('324', 60, 61),
    ('2202', 61, 62),
    ('471', 62, 63),
    ('128', 63, 64),
    ('2247', 64, 65),
    ('2081', 65, 66),
    ('786', 66, 67),
    ('325', 67, 68),
    ('2254', 68, 69),
 )

def repair_lahti_places(results, race_table, sex):
    """Restore literal official positions, not an unconditional rank-offset rule."""
    if sex != 'L' or _day(race_table[0]) != '2005-03-06':
        return results
    actual = tuple(str(race_table[i]) for i in [1,3,4,5,6])
    if actual != ('Lahti','World Cup','10','0','F'):
        raise HistoricalIdentityRepairError('reviewed Lahti event scope changed')
    expected = {actor:(old,official) for actor,old,official in LAHTI_2005_PLACES}
    actors = [str(row['ID']) for row in results]
    if len(actors) != len(set(actors)) or set(actors) != set(expected):
        raise HistoricalIdentityRepairError('reviewed Lahti classified roster changed; do not invent missing finishers')
    fixed = []
    for source in results:
        row = dict(source);old,official = expected[str(row['ID'])]
        if str(row['Place']) not in {str(old),str(official)}:
            raise HistoricalIdentityRepairError('reviewed Lahti source position changed')
        row['Place'] = official
        fixed.append(row)
    return fixed
