"""Utilidades centralizadas para limpiar y comparar nombres de equipos/ligas.

Resuelve las variantes Unicode que devuelve NowGoal entre sus scripts JS
(por ejemplo `Queen＇s University` con apóstrofe fullwidth U+FF07) y sus tablas
HTML (`Queen's University` con apóstrofe ASCII U+0027 o entidades HTML `&#39;`).
"""

from __future__ import annotations

import html
import re
import unicodedata
from typing import Any

_NEUTRAL_TAG_RE = re.compile(r"<font[^>]*>\s*\(N\)\s*</font>", re.IGNORECASE)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_FULLWIDTH_ASCII_RE = re.compile(r"[\uFF01-\uFF5E]")
_APOSTROPHE_VARIANTS_RE = re.compile(r"[\u2018\u2019\u201B\u2032\uFF07\u00B4`]")
_DOUBLE_QUOTE_VARIANTS_RE = re.compile(r"[\u201C\u201D\u2033\uFF02]")
_APOSTROPHE_STRIP_RE = re.compile(r"['\u2018\u2019\u201B\u2032\uFF07\u00B4`]")
_NON_ALNUM_SPACE_RE = re.compile(r"[^a-z0-9\s]")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]")


def _fullwidth_to_ascii(match: re.Match[str]) -> str:
    return chr(ord(match.group(0)) - 0xFEE0)


def clean_team_display_name(raw_value: Any, fallback: str = "") -> str:
    """Limpia HTML y convierte apóstrofes/caracteres fullwidth a ASCII estándar."""
    if raw_value is None:
        return fallback
    text = str(raw_value)
    if not text:
        return fallback
    text = _NEUTRAL_TAG_RE.sub("", text)
    text = _HTML_TAG_RE.sub("", text)
    text = html.unescape(text)
    text = _FULLWIDTH_ASCII_RE.sub(_fullwidth_to_ascii, text)
    text = _APOSTROPHE_VARIANTS_RE.sub("'", text)
    text = _DOUBLE_QUOTE_VARIANTS_RE.sub('"', text)
    text = text.replace("\u3000", " ").replace("\u00A0", " ")
    text = " ".join(text.split()).strip()
    return text or fallback


def normalize_team_key(name: Any, *, keep_spaces: bool = True) -> str:
    """Genera una clave canónica libre de acentos, apóstrofes y signos fullwidth."""
    if name is None:
        return ""
    raw = html.unescape(str(name)).strip()
    if not raw:
        return ""
    raw = unicodedata.normalize("NFKD", raw)
    raw = "".join(ch for ch in raw if not unicodedata.combining(ch)).lower()
    raw = _APOSTROPHE_STRIP_RE.sub("", raw)
    if keep_spaces:
        raw = _NON_ALNUM_SPACE_RE.sub(" ", raw)
        return " ".join(raw.split()).strip()
    return _NON_ALNUM_RE.sub("", raw)


def same_team_name(left: Any, right: Any, *, min_substr_len: int = 4) -> bool:
    """Compara dos nombres de equipos tolerando fullwidth, comillas y acentos."""
    a = normalize_team_key(left, keep_spaces=True)
    b = normalize_team_key(right, keep_spaces=True)
    if not a or not b:
        return False
    if a == b:
        return True
    ac = a.replace(" ", "")
    bc = b.replace(" ", "")
    if ac and ac == bc:
        return True
    if len(a) >= min_substr_len and len(b) >= min_substr_len:
        return (a in b) or (b in a)
    return False
