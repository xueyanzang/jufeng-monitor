from __future__ import annotations

from collections.abc import Iterable


def normalize(rows: Iterable[dict], value_key: str, width_key: str = 'width') -> list[dict]:
    rows = [dict(row) for row in rows]
    max_value = max((float(row.get(value_key) or 0) for row in rows), default=1)
    for row in rows:
        value = float(row.get(value_key) or 0)
        row[width_key] = round((value / max_value) * 100, 2) if max_value else 0
    return rows


def kpi(label: str, value: str, hint: str, icon: str = 'bi-bar-chart', color: str = 'green') -> dict[str, str]:
    return {'label': label, 'value': value, 'hint': hint, 'icon': icon, 'color': color}
