"""Select one real accepted row per requested canonical ID; never synthesize streams."""
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from team_registry_identity import TeamIdentityHold

SCORE_COLUMNS = ('Elo', 'Distance_Elo', 'Distance_C_Elo', 'Distance_F_Elo',
                 'Sprint_Elo', 'Sprint_C_Elo', 'Sprint_F_Elo', 'Classic_Elo', 'Freestyle_Elo')


def canonical_id(value):
    try:
        number = Decimal(str(value))
        if not number.is_finite() or number != number.to_integral_value():
            raise ValueError
        return str(int(number))
    except (InvalidOperation, ValueError):
        raise TeamIdentityHold('invalid accepted canonical ID') from None


def _date(value):
    try:
        parsed = datetime.fromisoformat(str(value))
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
        return parsed
    except ValueError:
        raise TeamIdentityHold('invalid accepted Date') from None


def _integer(value, field):
    try:
        number = Decimal(str(value))
        if not number.is_finite() or number != number.to_integral_value():
            raise ValueError
        return int(number)
    except (InvalidOperation, ValueError):
        raise TeamIdentityHold('invalid accepted ' + field) from None


def _score(value):
    # Missing streams stay missing until the caller's existing quartile step.
    if value is None or str(value).strip().lower() in ('', 'nan', 'none', '<na>'):
        return None
    try:
        number = Decimal(str(value))
        if not number.is_finite():
            raise ValueError
        return number
    except (InvalidOperation, ValueError):
        raise TeamIdentityHold('nonfinite accepted score') from None


def latest_canonical_rows(rows, ids, *, as_of):
    """Date (including Offseason), then Season/Race; equal-latest vectors must agree.

    Source order never resolves conflicting states. For identical latest vectors,
    a lexical metadata key chooses a reproducible display row only.
    """
    requested = {canonical_id(value) for value in ids}
    cutoff = _date(as_of).date()
    grouped = {}
    for row in rows:
        try:
            aid = canonical_id(row.get('ID'))
        except TeamIdentityHold:
            continue  # Unrequested legacy rows cannot become a canonical match.
        if aid not in requested:
            continue
        date = _date(row.get('Date'))
        if date.date() > cutoff:
            continue
        key = (date, _integer(row.get('Season'), 'Season'), _integer(row.get('Race'), 'Race'))
        grouped.setdefault(aid, []).append((key, row))
    selected = []
    for aid in sorted(grouped, key=int):
        candidates = grouped[aid]
        latest = max(key for key, _ in candidates)
        peers = [row for key, row in candidates if key == latest]
        vectors = {tuple(_score(row.get(col)) for col in SCORE_COLUMNS) for row in peers}
        if len(vectors) != 1:
            raise TeamIdentityHold('conflicting equal-latest accepted states for canonical ID ' + aid)
        chosen = min(peers, key=lambda row: tuple(str(row.get(col, ''))
                    for col in ('Skier', 'Name', 'Nation', 'Country')))
        selected.append(dict(chosen, ID=aid))
    return selected
