"""Utilidades para detectar y normalizar texto en tailandés filtrado desde NowGoal/ThScore."""

from __future__ import annotations

import re
from typing import Any, Iterable

THAI_SCRIPT_RE = re.compile(r"[\u0E00-\u0E7F]")

PRIMARY_NAME_FIELDS = (
    "league",
    "league_name",
    "liga",
    "competition",
    "competition_name",
    "home_team",
    "away_team",
    "home_name",
    "away_name",
    "home",
    "away",
)

NESTED_SECTIONS = (
    "last_home_match",
    "last_away_match",
    "h2h_col3",
    "h2h_stadium",
    "h2h_general",
    "comparativas_indirectas",
    "recent_home_matches",
    "recent_away_matches",
    "recent_home_matches_all",
    "recent_away_matches_all",
    "recent_home_matches_same_league_specific",
    "recent_away_matches_same_league_specific",
    "recent_home_matches_same_league_general",
    "recent_away_matches_same_league_general",
    "pre_match_context",
    "standings",
    "home_standings",
    "away_standings",
)

_THAI_WOMEN_RE = re.compile(r"\(\s*ญ\s*\)")
_THAI_U_AGE_RE = re.compile(r"ยู\s*(\d{2})")


def has_thai_script(value: Any) -> bool:
    """Devuelve True si ``value`` contiene algún carácter del alfabeto tailandés."""
    if not value:
        return False
    return bool(THAI_SCRIPT_RE.search(str(value)))


def _contains_thai_recursive(node: Any) -> bool:
    if node is None:
        return False
    if isinstance(node, str):
        return bool(THAI_SCRIPT_RE.search(node))
    if isinstance(node, dict):
        return any(_contains_thai_recursive(val) for val in node.values())
    if isinstance(node, (list, tuple, set)):
        return any(_contains_thai_recursive(item) for item in node)
    return False


def match_has_thai_primary(match: Any, fields: Iterable[str] = PRIMARY_NAME_FIELDS) -> bool:
    """Comprueba si los campos principales del partido (liga, local o visitante) contienen tailandés."""
    if not isinstance(match, dict):
        return False
    return any(has_thai_script(match.get(field)) for field in fields)


def match_has_thai_any(match: Any) -> bool:
    """Comprueba si el partido tiene tailandés en nombres principales o en cualquier sección H2H/previa."""
    if not isinstance(match, dict):
        return False
    if match_has_thai_primary(match):
        return True
    return any(_contains_thai_recursive(match.get(section)) for section in NESTED_SECTIONS if section in match)


def normalize_thai_markers(text: Any) -> str:
    """Normaliza marcadores comunes ``(ญ)`` -> ``(W)`` y ``ยู19`` -> ``U19`` como defensa adicional."""
    if text is None:
        return ""
    cleaned = str(text)
    cleaned = _THAI_WOMEN_RE.sub("(W)", cleaned)
    cleaned = _THAI_U_AGE_RE.sub(r"U\1", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


def sanitize_primary_names_from_source(row: Any, source: Any) -> Any:
    """Sustituye liga, local o visitante en tailandés por los nombres limpios de ``source``."""
    if not isinstance(row, dict) or not isinstance(source, dict):
        return row

    src_home = next(
        (str(source.get(k)).strip() for k in ("home_name", "home_team", "home") if source.get(k) and not has_thai_script(source.get(k))),
        None,
    )
    src_away = next(
        (str(source.get(k)).strip() for k in ("away_name", "away_team", "away") if source.get(k) and not has_thai_script(source.get(k))),
        None,
    )
    src_league = next(
        (str(source.get(k)).strip() for k in ("league_name", "league", "liga", "competition_name", "competition") if source.get(k) and not has_thai_script(source.get(k))),
        None,
    )

    if src_home:
        for field in ("home_name", "home_team", "home"):
            if field in row and has_thai_script(row.get(field)):
                row[field] = src_home
    if src_away:
        for field in ("away_name", "away_team", "away"):
            if field in row and has_thai_script(row.get(field)):
                row[field] = src_away
    if src_league:
        for field in ("league_name", "league", "liga", "competition_name", "competition"):
            if field in row and has_thai_script(row.get(field)):
                row[field] = src_league
    return row
