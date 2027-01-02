"""Búsqueda Patrón 3.0 (v5): Motor Ultra-Rápido Enfocado al Favorito.

Reemplaza por completo el Patrón 3.0 anterior con un índice compacto y vectorizado en RAM
(`data/pv3_index.sqlite`, `user_version = 5`) orientado 100% al rol FAVORITO vs NO FAVORITO:

1. Hándicap + Previa Inmediata del Favorito:
   - Mismo AH exacto (con opción ±0.25 y modo Espejo por Rol Local/Visitante).
   - Previa del Favorito (AH previo, cobertura AH ✓/✕/=, resultado V/E/D, margen y salto a hoy).
2. Tasa de Victorias del Favorito (Temporada + Sede):
   - % Victorias temporada, % invicto, % victorias en sede, ranking y brecha %V vs No Favorito.
3. No Favorito · Últimos 5 en su Sede (`Res + AH`, liga actual ≤ 6 meses):
   - Rendimiento ante favoritos de línea similar o más dura (cobertura AH, derrotas y derrotas ≥2g).
   - Cobertura AH global en los 5, Mismo AH, rivales parejos, Hoy X/5 y último partido en sede.
4. Favorito · Últimos 5 en su Sede (`Res` ordenado + capa opcional `AH`, liga actual ≤ 6 meses):
   - Racha ordenada de los últimos 3 vs los 5 (victorias, puntos, sequía/pegada goleadora, racha activa).
   - Capacidad de cubrir el margen de hoy (`Hoy X/5`), victorias ≥2g, partidos sin marcar y capa opcional `AH`.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import sqlite3
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from . import pattern_search_v2 as ps2
from .team_name_utils import normalize_team_key as _util_norm_team_key
try:
    from . import render_pattern_store
except Exception:
    render_pattern_store = None

PROJECT_ROOT = Path(__file__).resolve().parents[2]
APP_DB_PATH = Path(os.getenv("APP_SQLITE_PATH", str(PROJECT_ROOT / "data" / "app_data.db")))
PV3_SCHEMA_VERSION = 6
PV3_INDEX_PATH = Path(os.getenv("PV3_INDEX_PATH", str(PROJECT_ROOT / "data" / f"pv3_index_v{PV3_SCHEMA_VERSION}.sqlite")))
_IS_RENDER = bool(os.getenv("RENDER")) or os.getenv("PV3_LOW_RAM", "").strip().lower() in ("1", "true", "yes")

_PV3_LOCK = threading.Lock()
_PV3_BUILD_LOCK = threading.Lock()
_PV3_BY_EXACT_AH: Dict[float, List[Dict[str, Any]]] = {}
_PV3_BY_ABS_AH: Dict[float, List[Dict[str, Any]]] = {}
_PV3_READY_AHS: Set[float] = set()
_PV3_META: Dict[str, Any] = {"path": None, "mtime_ns": None, "count": 0}

_CARD_CACHE_LOCK = threading.Lock()
_CARD_CACHE: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()
_CARD_CACHE_MAX = 300 if _IS_RENDER else 3000

_SEQ_POS_WEIGHTS = (0.32, 0.26, 0.20, 0.12, 0.10)

VALID_SERVER_FILTERS = frozenset({
    "FAV_WIN_10",
    "FAV_WIN_15",
    "PREV_FAV_COV",
    "PREV_FAV_STEP25",
    "PREV_FAV_STEP50",
    "PREV_FAV_WDL",
    "DOG_VS_FAV",
    "DOG_LAST_MATCH",
    "DOG_COV_BAND",
    "FAV_L3_FORM",
    "FAV_TODAY_BAND",
    "FAV_SCORELESS",
    "FAV_AH5_BAND",
    "R3_EDGE",
    "COL3_MATCH",
    "IND_FAV",
    "SIM_AH_FAV",
    "SIM_AH_DOG",
    "ULTRA_CLON",
    "FAV_V5_WINS",
    "FAV_V5_WINS_NEAR",
    "DOG_V5_WINS",
    "SAME_AH_FAV",
    "SAME_AH_DOG",
    "AH_JUMP_DIR",
    "OU_SAME",
    "FAV_WIN2_5",
    "DOG_LOSS2_5",
    "SIM75",
})


def _round_q(val: Optional[float]) -> Optional[float]:
    if val is None:
        return None
    q = round(float(val) * 4.0) / 4.0
    return 0.0 if abs(q) < 1e-9 else q


def _safe_int(val: Any) -> Optional[int]:
    if val is None or isinstance(val, bool):
        return None
    s = str(val).strip()
    if not s or s in ("-", "?", "N/A", "null", "None"):
        return None
    m = re.search(r"-?\d+", s)
    if not m:
        return None
    try:
        return int(m.group(0))
    except (TypeError, ValueError):
        return None


def _parse_date_tuple(raw: Any) -> Tuple[int, int, int]:
    text = str(raw or "").strip()
    if not text:
        return (0, 0, 0)
    m_iso = re.match(r"^(\d{4})[-/](\d{1,2})[-/](\d{1,2})", text)
    if m_iso:
        return (int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3)))
    m_dmy4 = re.match(r"^(\d{1,2})[-/](\d{1,2})[-/](\d{4})", text)
    if m_dmy4:
        a, b, y = int(m_dmy4.group(1)), int(m_dmy4.group(2)), int(m_dmy4.group(3))
        if a > 12:
            return (y, b, a)
        if b > 12:
            return (y, a, b)
        return (y, b, a)
    m_dmy2 = re.match(r"^(\d{1,2})[-/](\d{1,2})[-/](\d{2})(?:\D|$)", text)
    if m_dmy2:
        a, b, yy = int(m_dmy2.group(1)), int(m_dmy2.group(2)), int(m_dmy2.group(3))
        y = 2000 + yy if yy < 70 else 1900 + yy
        if a > 12:
            return (y, b, a)
        if b > 12:
            return (y, a, b)
        return (y, b, a)
    return (0, 0, 0)


def _parse_date_fast(raw: Any) -> Tuple[int, int, int]:
    if not raw:
        return (0, 0, 0)
    if isinstance(raw, str):
        s = raw.strip()
        if len(s) >= 10 and s[4] in ("-", "/") and s[7] in ("-", "/"):
            y_s, m_s, d_s = s[0:4], s[5:7], s[8:10]
            if y_s.isdigit() and m_s.isdigit() and d_s.isdigit():
                return (int(y_s), int(m_s), int(d_s))
        return _parse_date_tuple(s)
    return _parse_date_tuple(raw)


def _date_to_ordinal(t: Tuple[int, int, int]) -> Optional[int]:
    if t == (0, 0, 0):
        return None
    try:
        return dt.date(t[0], t[1], t[2]).toordinal()
    except ValueError:
        return None


def _parse_score_fast(raw: Any) -> Optional[Tuple[int, int]]:
    if isinstance(raw, str):
        s = raw.strip()
        if ":" in s:
            a, b = s.split(":", 1)
            a, b = a.strip(), b.strip()
            if a.isdigit() and b.isdigit():
                return (int(a), int(b))
    return ps2._parse_score(raw)


def _parse_ah_fast(raw: Any) -> Optional[float]:
    if raw is None or raw == "" or raw in ("-", "?", "N/A", "null", "None"):
        return None
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        return _round_q(float(raw))
    if isinstance(raw, str):
        s = raw.strip()
        if not s or s in ("-", "?", "N/A", "null", "None"):
            return None
        try:
            return _round_q(float(s.replace(",", ".")))
        except ValueError:
            pass
    return _round_q(ps2._parse_ah(raw))


def _cov_to_int(cov_raw: Optional[str]) -> Optional[int]:
    if cov_raw in ("COVER", "HALF_WIN"):
        return 1
    if cov_raw in ("NO_COVER", "HALF_LOSS"):
        return -1
    if cov_raw == "PUSH":
        return 0
    return None


def _fast_rival_key(name: str) -> str:
    if not name:
        return ""
    return _util_norm_team_key(name, keep_spaces=False)


def _clean_rows(
    rows: Any,
    team_name: str,
    team_low: str,
    *,
    want_home: Optional[bool],
    ref_ord: Optional[int],
    max_scan: int = 25,
    max_keep: int = 12,
) -> List[Dict[str, Any]]:
    cleaned: List[Dict[str, Any]] = []
    seen: Set[Tuple[Tuple[int, int, int], int, int, bool]] = set()
    if not isinstance(rows, list):
        return cleaned

    parse_score = _parse_score_fast
    parse_date = _parse_date_fast
    parse_ah = _parse_ah_fast
    same_team = ps2._same_team

    for idx, item in enumerate(rows):
        if idx >= max_scan:
            break
        if not isinstance(item, dict):
            continue
        m_home = str(item.get("home") or item.get("home_team") or "").strip()
        m_away = str(item.get("away") or item.get("away_team") or "").strip()
        if not m_home and not m_away:
            continue

        sc = parse_score(item.get("score") or item.get("score_raw") or item.get("result"))
        if not sc:
            continue

        if m_home == team_name or (team_low and m_home.lower() == team_low):
            is_home = True
        elif m_away == team_name or (team_low and m_away.lower() == team_low):
            is_home = False
        else:
            is_home = same_team(team_name, m_home)
            if not is_home and not same_team(team_name, m_away):
                continue

        if want_home is not None and is_home != want_home:
            continue

        m_date = str(item.get("date") or item.get("match_date") or "").strip()
        dt_t = parse_date(m_date)
        diff_days: Optional[int] = None
        if ref_ord is not None and dt_t != (0, 0, 0):
            row_ord = _date_to_ordinal(dt_t)
            if row_ord is not None:
                diff_days = ref_ord - row_ord
                # Evitar fuga de partidos posteriores al partido analizado
                if diff_days < 0:
                    continue

        dedup = (dt_t, sc[0], sc[1], is_home)
        if dedup in seen:
            continue
        seen.add(dedup)

        ah_val = parse_ah(
            item.get("ahLine")
            or item.get("ah_line")
            or item.get("ah")
            or item.get("handicap")
            or item.get("handicap_line_raw")
        )
        lg_hist = str(item.get("league_id_hist") or item.get("league_id") or "").strip() or None
        rival = m_away if is_home else m_home
        cleaned.append({
            "idx": idx,
            "date": m_date,
            "dt": dt_t,
            "days": diff_days,
            "is_home": is_home,
            "hg": sc[0],
            "ag": sc[1],
            "score": f"{sc[0]}:{sc[1]}",
            "ah": ah_val,
            "lg": lg_hist,
            "rival": rival,
            "rk": _fast_rival_key(rival),
        })
        if len(cleaned) >= max_keep:
            break

    # Garantizar orden cronológico descendente (índice 0 = partido más reciente)
    if len(cleaned) > 1 and any(r["dt"] != (0, 0, 0) for r in cleaned):
        cleaned.sort(key=lambda r: (r["dt"], -r["idx"]), reverse=True)
    return cleaned


def _apply_league_and_recency(
    rows: List[Dict[str, Any]],
    target_league_id: Optional[str],
    *,
    limit: int = 5,
    max_days: int = 185,
) -> List[Dict[str, Any]]:
    if not rows:
        return []
    pool = rows
    if target_league_id:
        same_lg = [r for r in pool if r.get("lg") == target_league_id]
        if len(same_lg) >= 3:
            pool = same_lg
    recent_6m = [r for r in pool if r["days"] is None or r["days"] <= max_days]
    if len(recent_6m) >= 3:
        return recent_6m[:limit]
    recent_9m = [r for r in pool if r["days"] is None or r["days"] <= 275]
    if len(recent_9m) >= 3:
        return recent_9m[:limit]
    return pool[:limit]


def _has_standings_totals(standings: Any) -> bool:
    if not isinstance(standings, dict):
        return False
    pj = _safe_int(standings.get("total_pj"))
    v = _safe_int(standings.get("total_v"))
    d = _safe_int(standings.get("total_d"))
    return pj is not None and pj >= 3 and v is not None and d is not None


def _collect_team_5_and_10(
    payload: Dict[str, Any],
    team_name: str,
    side: str,
    ref_ord: Optional[int],
    target_league_id: Optional[str],
    *,
    need_gen10: bool = True,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Devuelve `(venue_5_rows, general_10_rows)` respetando sede + liga actual + ≤ 6 meses."""
    ctx_curr = ((payload.get("pre_match_context") or {}).get("current") or {})
    if not isinstance(ctx_curr, dict):
        ctx_curr = {}
    want_home = side == "home"
    team_low = team_name.lower()

    if want_home:
        spec_sources = (
            payload.get("recent_home_matches_same_league_specific"),
            payload.get("recent_home_matches"),
            ctx_curr.get("home_matches"),
            payload.get("recent_home_matches_all"),
        )
        gen_sources = (
            payload.get("recent_home_matches_same_league_general"),
            payload.get("recent_home_matches_all"),
            ctx_curr.get("home_matches_all"),
            payload.get("recent_home_matches"),
        )
    else:
        spec_sources = (
            payload.get("recent_away_matches_same_league_specific"),
            payload.get("recent_away_matches"),
            ctx_curr.get("away_matches"),
            payload.get("recent_away_matches_all"),
        )
        gen_sources = (
            payload.get("recent_away_matches_same_league_general"),
            payload.get("recent_away_matches_all"),
            ctx_curr.get("away_matches_all"),
            payload.get("recent_away_matches"),
        )

    venue_5: List[Dict[str, Any]] = []
    for src_idx, src in enumerate(spec_sources):
        if not src:
            continue
        cleaned = _clean_rows(
            src, team_name, team_low,
            want_home=want_home, ref_ord=ref_ord,
            max_scan=20 if src_idx == 0 else 28,
            max_keep=10,
        )
        if not cleaned:
            continue
        # src_idx == 0 ya viene filtrado por liga actual desde NowGoal
        lg_filter = None if src_idx == 0 else target_league_id
        cand5 = _apply_league_and_recency(cleaned, lg_filter, limit=5, max_days=185)
        if len(cand5) > len(venue_5):
            venue_5 = cand5
        if (src_idx == 0 and len(venue_5) >= 3) or len(venue_5) >= 5:
            break

    gen_10: List[Dict[str, Any]] = []
    if need_gen10:
        for src_idx, src in enumerate(gen_sources):
            if not src:
                continue
            cleaned = _clean_rows(
                src, team_name, team_low,
                want_home=None, ref_ord=ref_ord,
                max_scan=22,
                max_keep=12,
            )
            if not cleaned:
                continue
            lg_filter = None if src_idx == 0 else target_league_id
            gen_10 = _apply_league_and_recency(cleaned, lg_filter, limit=10, max_days=275)
            if len(gen_10) >= 5:
                break

    if not gen_10 and venue_5:
        gen_10 = list(venue_5)

    return venue_5, gen_10


def _collect_team_rows_v6(
    payload: Dict[str, Any],
    team_name: str,
    side: str,
    ref_ord: Optional[int],
    target_league_id: Optional[str],
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Devuelve `(venue_5_rows, all_recent_15)` para sede + todos los rivales recientes de temporada."""
    venue_5, gen_from_fn = _collect_team_5_and_10(
        payload, team_name, side, ref_ord, target_league_id, need_gen10=True,
    )
    # _collect_team_5_and_10 recolectó hasta 10; ampliamos a 15 fusionando sede + general sin duplicar
    ctx_curr = ((payload.get("pre_match_context") or {}).get("current") or {})
    if not isinstance(ctx_curr, dict):
        ctx_curr = {}
    want_home = side == "home"
    team_low = team_name.lower()

    extra_sources = (
        (
            payload.get("recent_home_matches_same_league_general"),
            payload.get("recent_home_matches_all"),
            ctx_curr.get("home_matches_all"),
        )
        if want_home
        else (
            payload.get("recent_away_matches_same_league_general"),
            payload.get("recent_away_matches_all"),
            ctx_curr.get("away_matches_all"),
        )
    )

    merged: List[Dict[str, Any]] = []
    seen: Set[Tuple[Tuple[int, int, int], int, int, bool]] = set()
    for r in venue_5 + gen_from_fn:
        key = (r["dt"], r["hg"], r["ag"], r["is_home"])
        if key not in seen:
            seen.add(key)
            merged.append(r)

    if len(merged) < 12:
        for src_idx, src in enumerate(extra_sources):
            if not src:
                continue
            cleaned = _clean_rows(
                src, team_name, team_low,
                want_home=None, ref_ord=ref_ord,
                max_scan=20, max_keep=15,
            )
            if not cleaned:
                continue
            lg_filter = None if src_idx == 0 else target_league_id
            rec = _apply_league_and_recency(cleaned, lg_filter, limit=15, max_days=275)
            for r in rec:
                key = (r["dt"], r["hg"], r["ag"], r["is_home"])
                if key not in seen:
                    seen.add(key)
                    merged.append(r)
                    if len(merged) >= 15:
                        break
            if len(merged) >= 12:
                break

    if len(merged) > 1 and any(r["dt"] != (0, 0, 0) for r in merged):
        merged.sort(key=lambda r: (r["dt"], -r["idx"]), reverse=True)
    return venue_5, merged[:15]


def _eval_prev_cell(
    raw_last: Any,
    fallback_rows: List[Dict[str, Any]],
    team_name: str,
    default_is_home: bool,
) -> Dict[str, Any]:
    """Extrae la celda Prev Home / Prev Away (AH, AH ✓/✕/=, resultado y margen orientado al equipo)."""
    empty = {
        "ah": None,
        "exig": None,
        "cov": None,
        "wdl": None,
        "gd": None,
        "score": None,
    }
    if isinstance(raw_last, dict):
        sc = ps2._parse_score(raw_last.get("score") or raw_last.get("score_raw") or raw_last.get("result"))
        if sc:
            m_home = str(raw_last.get("home_team") or raw_last.get("home") or "").strip()
            m_away = str(raw_last.get("away_team") or raw_last.get("away") or "").strip()
            if m_home and ps2._same_team(team_name, m_home):
                is_home = True
            elif m_away and ps2._same_team(team_name, m_away):
                is_home = False
            else:
                is_home = default_is_home
            ah_val = _round_q(ps2._parse_ah(
                raw_last.get("handicap_line_raw")
                or raw_last.get("ah_line")
                or raw_last.get("ahLine")
                or raw_last.get("ah")
                or raw_last.get("handicap")
            ))
            hg, ag = sc
            gf, ga = (hg, ag) if is_home else (ag, hg)
            gd = gf - ga
            wdl = "W" if gd > 0 else ("L" if gd < 0 else "D")
            exig = _round_q(ah_val if is_home else -ah_val) if ah_val is not None else None
            cov = _cov_to_int(ps2._eval_team_ah(hg, ag, ah_val, is_home)[0]) if ah_val is not None else None
            return {
                "ah": ah_val,
                "exig": exig,
                "cov": cov,
                "wdl": wdl,
                "gd": gd,
                "score": f"{hg}:{ag}",
            }

    if fallback_rows:
        r0 = fallback_rows[0]
        hg, ag = int(r0["hg"]), int(r0["ag"])
        is_home = bool(r0["is_home"])
        gf, ga = (hg, ag) if is_home else (ag, hg)
        gd = gf - ga
        wdl = "W" if gd > 0 else ("L" if gd < 0 else "D")
        ah_val = r0.get("ah")
        exig = _round_q(ah_val if is_home else -ah_val) if ah_val is not None else None
        cov = _cov_to_int(ps2._eval_team_ah(hg, ag, ah_val, is_home)[0]) if ah_val is not None else None
        return {
            "ah": ah_val,
            "exig": exig,
            "cov": cov,
            "wdl": wdl,
            "gd": gd,
            "score": r0.get("score") or f"{hg}:{ag}",
        }
    return empty


def _extract_team_win_rate(
    standings: Any,
    gen10: List[Dict[str, Any]],
    venue5: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """Calcula tasa de victorias de temporada + sede + ranking (con fallback limpio a últimos 10/5)."""
    st = standings if isinstance(standings, dict) else {}
    rank = _safe_int(st.get("ranking"))
    pj = _safe_int(st.get("total_pj"))
    v = _safe_int(st.get("total_v"))
    e = _safe_int(st.get("total_e"))
    d = _safe_int(st.get("total_d"))

    win_pct: Optional[float] = None
    unbeaten_pct: Optional[float] = None
    total_record: Optional[str] = None

    if pj is not None and pj >= 3 and v is not None and d is not None:
        e_eff = e if e is not None else max(0, pj - v - d)
        win_pct = round((v / pj) * 100.0, 1)
        unbeaten_pct = round(((v + e_eff) / pj) * 100.0, 1)
        total_record = f"{v}-{e_eff}-{d} ({pj})"
    elif len(gen10) >= 3:
        gpj = len(gen10)
        gw = gd_cnt = gl = 0
        for r in gen10:
            gf, ga = (r["hg"], r["ag"]) if r["is_home"] else (r["ag"], r["hg"])
            if gf > ga:
                gw += 1
            elif gf < ga:
                gl += 1
            else:
                gd_cnt += 1
        win_pct = round((gw / gpj) * 100.0, 1)
        unbeaten_pct = round(((gw + gd_cnt) / gpj) * 100.0, 1)
        total_record = f"{gw}-{gd_cnt}-{gl} ({gpj}*)"

    spec_pj = _safe_int(st.get("specific_pj"))
    spec_v = _safe_int(st.get("specific_v"))
    spec_e = _safe_int(st.get("specific_e"))
    spec_d = _safe_int(st.get("specific_d"))

    venue_win_pct: Optional[float] = None
    venue_loss_pct: Optional[float] = None
    venue_record: Optional[str] = None

    if spec_pj is not None and spec_pj >= 3 and spec_v is not None and spec_d is not None:
        se_eff = spec_e if spec_e is not None else max(0, spec_pj - spec_v - spec_d)
        venue_win_pct = round((spec_v / spec_pj) * 100.0, 1)
        venue_loss_pct = round((spec_d / spec_pj) * 100.0, 1)
        venue_record = f"{spec_v}-{se_eff}-{spec_d} ({spec_pj})"
    elif len(venue5) >= 3:
        vn = len(venue5)
        vw = vd_cnt = vl = 0
        for r in venue5:
            gf, ga = (r["hg"], r["ag"]) if r["is_home"] else (r["ag"], r["hg"])
            if gf > ga:
                vw += 1
            elif gf < ga:
                vl += 1
            else:
                vd_cnt += 1
        venue_win_pct = round((vw / vn) * 100.0, 1)
        venue_loss_pct = round((vl / vn) * 100.0, 1)
        venue_record = f"{vw}-{vd_cnt}-{vl} ({vn}*)"

    return {
        "rank": rank,
        "win_pct": win_pct,
        "unbeaten_pct": unbeaten_pct,
        "venue_win_pct": venue_win_pct,
        "venue_loss_pct": venue_loss_pct,
        "total_record": total_record,
        "venue_record": venue_record,
    }


def _summarize_dog5(
    rows: List[Dict[str, Any]],
    dog_is_home: bool,
    target_ah: float,
    fav_abs_ah: float,
) -> Dict[str, Any]:
    """Radiografía Res + AH de los últimos 5 en su sede del NO FAVORITO."""
    n = len(rows)
    if n == 0:
        return {
            "n": 0, "w": 0, "d": 0, "l": 0, "loss_pct": None, "loss2_n": 0,
            "cov": 0, "cov_n": 0, "cov_pct": None,
            "today_cov": 0, "today_n": 0, "today_pct": None,
            "vf_n": 0, "vf_cov": 0, "vf_cov_pct": None, "vf_loss": 0, "vf_loss2": 0, "vf_avg_gd": None,
            "same_n": 0, "same_cov": 0,
            "ev_n": 0, "ev_cov_pct": None,
            "gf_avg": None, "ga_avg": None,
            "last_wdl": None, "last_cov": None, "last_exig": None, "last_gd": None,
            "strip": [],
        }

    # Umbral para "rival favorito duro" ante el No Favorito:
    # Si hoy el rival da -1.25 (fav_abs_ah=1.25), duro = rival favorito >= 1.0 (exig del dog <= -1.0).
    hard_fav_thresh = max(0.5, round(fav_abs_ah - 0.25, 2)) if fav_abs_ah >= 0.5 else 0.25
    dog_target_exig = -fav_abs_ah

    w = d = l = loss2_n = 0
    gf_s = ga_s = 0
    cov = cov_n = 0
    tod_cov = tod_n = 0
    vf_n = vf_cov = vf_dec = vf_loss = vf_loss2 = 0
    vf_gds: List[int] = []
    same_n = same_cov = 0
    ev_n = ev_cov = ev_dec = 0
    last_wdl: Optional[str] = None
    last_cov: Optional[int] = None
    last_exig: Optional[float] = None
    last_gd: Optional[int] = None
    strip: List[List[Any]] = []

    for idx, r in enumerate(rows[:5]):
        hg, ag = int(r["hg"]), int(r["ag"])
        gf, ga = (hg, ag) if dog_is_home else (ag, hg)
        gd = gf - ga
        gf_s += gf
        ga_s += ga
        if gd > 0:
            w += 1
            wdl = "W"
        elif gd < 0:
            l += 1
            wdl = "L"
            if gd <= -2:
                loss2_n += 1
        else:
            d += 1
            wdl = "D"

        ah_val = r.get("ah")
        exig = _round_q(ah_val if dog_is_home else -ah_val) if ah_val is not None else None
        cov_int = _cov_to_int(ps2._eval_team_ah(hg, ag, float(ah_val), dog_is_home)[0]) if ah_val is not None else None

        if cov_int == 1:
            cov += 1
            cov_n += 1
        elif cov_int == -1:
            cov_n += 1

        if exig is not None:
            rival_fav_mag = -float(exig)
            # 1) Ante favoritos de línea dura (similar o superior a hoy)
            if rival_fav_mag >= hard_fav_thresh - 0.01:
                vf_n += 1
                vf_gds.append(gd)
                if cov_int == 1:
                    vf_cov += 1
                    vf_dec += 1
                elif cov_int == -1:
                    vf_dec += 1
                if gd < 0:
                    vf_loss += 1
                    if gd <= -2:
                        vf_loss2 += 1
            # 2) Ante rivales parejos o donde el NoFav fue favorito (exig >= -0.25)
            elif float(exig) >= -0.26:
                ev_n += 1
                if cov_int == 1:
                    ev_cov += 1
                    ev_dec += 1
                elif cov_int == -1:
                    ev_dec += 1

            # 3) Exactamente el Mismo AH que hoy
            if abs(float(exig) - dog_target_exig) <= 0.01 and cov_int in (1, -1):
                same_n += 1
                if cov_int == 1:
                    same_cov += 1

        # Simulación "Hoy" con la línea actual del partido
        tod_int = _cov_to_int(ps2._eval_team_ah(hg, ag, float(target_ah), dog_is_home)[0])
        if tod_int == 1:
            tod_cov += 1
            tod_n += 1
        elif tod_int == -1:
            tod_n += 1

        if idx == 0:
            last_wdl = wdl
            last_cov = cov_int
            last_exig = exig
            last_gd = gd

        strip.append([r["score"], ah_val, cov_int, wdl])

    return {
        "n": n,
        "w": w,
        "d": d,
        "l": l,
        "loss_pct": round((l / n) * 100.0, 1),
        "loss2_n": loss2_n,
        "cov": cov,
        "cov_n": cov_n,
        "cov_pct": round((cov / cov_n) * 100.0, 1) if cov_n > 0 else None,
        "today_cov": tod_cov,
        "today_n": tod_n,
        "today_pct": round((tod_cov / tod_n) * 100.0, 1) if tod_n > 0 else None,
        "vf_n": vf_n,
        "vf_cov": vf_cov,
        "vf_cov_pct": round((vf_cov / vf_dec) * 100.0, 1) if vf_dec > 0 else None,
        "vf_loss": vf_loss,
        "vf_loss2": vf_loss2,
        "vf_avg_gd": round(sum(vf_gds) / len(vf_gds), 2) if vf_gds else None,
        "same_n": same_n,
        "same_cov": same_cov,
        "ev_n": ev_n,
        "ev_cov_pct": round((ev_cov / ev_dec) * 100.0, 1) if ev_dec > 0 else None,
        "gf_avg": round(gf_s / n, 2),
        "ga_avg": round(ga_s / n, 2),
        "last_wdl": last_wdl,
        "last_cov": last_cov,
        "last_exig": last_exig,
        "last_gd": last_gd,
        "strip": strip,
    }


def _summarize_fav5(
    rows: List[Dict[str, Any]],
    fav_is_home: bool,
    target_ah: float,
    fav_abs_ah: float,
) -> Dict[str, Any]:
    """Radiografía Res ordenada (+ capa opcional AH) de los últimos 5 en su sede del FAVORITO."""
    n = len(rows)
    if n == 0:
        return {
            "n": 0, "w": 0, "d": 0, "l": 0, "win_pct": None, "unb_pct": None,
            "seq": "", "l3_w": 0, "l3_pts_pct": None, "l3_gf": 0, "l3_sl": 0,
            "no_win_streak": 0, "win_streak": 0, "momentum": None,
            "today_cov": 0, "today_n": 0, "today_pct": None,
            "win2_n": 0, "sl_n": 0,
            "gf_avg": None, "ga_avg": None, "avg_gd": None,
            "cov": 0, "cov_n": 0, "cov_pct": None,
            "l3_cov": 0, "l3_cov_n": 0,
            "same_cov": 0, "same_n": 0,
            "strip": [],
        }

    w = d = l = 0
    win2_n = sl_n = 0
    gf_s = ga_s = 0
    seq_chars: List[str] = []
    l3_w = l3_pts = l3_gf = l3_sl = l3_cnt = 0
    tot_pts = 0
    tod_cov = tod_n = 0
    cov = cov_n = 0
    l3_cov = l3_cov_n = 0
    same_cov = same_n = 0
    strip: List[List[Any]] = []

    for idx, r in enumerate(rows[:5]):
        hg, ag = int(r["hg"]), int(r["ag"])
        gf, ga = (hg, ag) if fav_is_home else (ag, hg)
        gd = gf - ga
        gf_s += gf
        ga_s += ga
        if gf == 0:
            sl_n += 1

        if gd > 0:
            w += 1
            wdl = "W"
            pts = 3
            if gd >= 2:
                win2_n += 1
        elif gd < 0:
            l += 1
            wdl = "L"
            pts = 0
        else:
            d += 1
            wdl = "D"
            pts = 1
        tot_pts += pts
        seq_chars.append(wdl)

        if idx < 3:
            l3_cnt += 1
            l3_pts += pts
            l3_gf += gf
            if wdl == "W":
                l3_w += 1
            if gf == 0:
                l3_sl += 1

        # Simulación "Hoy" sobre Res con la línea actual del favorito
        tod_int = _cov_to_int(ps2._eval_team_ah(hg, ag, float(target_ah), fav_is_home)[0])
        if tod_int == 1:
            tod_cov += 1
            tod_n += 1
        elif tod_int == -1:
            tod_n += 1

        # Capa opcional AH
        ah_val = r.get("ah")
        exig = _round_q(ah_val if fav_is_home else -ah_val) if ah_val is not None else None
        cov_int = _cov_to_int(ps2._eval_team_ah(hg, ag, float(ah_val), fav_is_home)[0]) if ah_val is not None else None
        if cov_int == 1:
            cov += 1
            cov_n += 1
            if idx < 3:
                l3_cov += 1
                l3_cov_n += 1
        elif cov_int == -1:
            cov_n += 1
            if idx < 3:
                l3_cov_n += 1

        if exig is not None and abs(float(exig) - fav_abs_ah) <= 0.01 and cov_int in (1, -1):
            same_n += 1
            if cov_int == 1:
                same_cov += 1

        strip.append([r["score"], ah_val, cov_int, wdl])

    # Rachas activas desde el partido más reciente (idx 0)
    no_win_streak = 0
    for ch in seq_chars:
        if ch != "W":
            no_win_streak += 1
        else:
            break
    win_streak = 0
    for ch in seq_chars:
        if ch == "W":
            win_streak += 1
        else:
            break

    v5_pts_pct = round((tot_pts / (n * 3.0)) * 100.0, 1)
    l3_pts_pct = round((l3_pts / (l3_cnt * 3.0)) * 100.0, 1) if l3_cnt > 0 else None
    momentum = round(l3_pts_pct - v5_pts_pct, 1) if l3_pts_pct is not None else None

    return {
        "n": n,
        "w": w,
        "d": d,
        "l": l,
        "win_pct": round((w / n) * 100.0, 1),
        "unb_pct": round(((w + d) / n) * 100.0, 1),
        "seq": "".join(seq_chars),
        "l3_w": l3_w,
        "l3_pts_pct": l3_pts_pct,
        "l3_gf": l3_gf,
        "l3_sl": l3_sl,
        "no_win_streak": no_win_streak,
        "win_streak": win_streak,
        "momentum": momentum,
        "today_cov": tod_cov,
        "today_n": tod_n,
        "today_pct": round((tod_cov / tod_n) * 100.0, 1) if tod_n > 0 else None,
        "win2_n": win2_n,
        "sl_n": sl_n,
        "gf_avg": round(gf_s / n, 2),
        "ga_avg": round(ga_s / n, 2),
        "avg_gd": round((gf_s - ga_s) / n, 2),
        "cov": cov,
        "cov_n": cov_n,
        "cov_pct": round((cov / cov_n) * 100.0, 1) if cov_n > 0 else None,
        "l3_cov": l3_cov,
        "l3_cov_n": l3_cov_n,
        "same_cov": same_cov,
        "same_n": same_n,
        "strip": strip,
    }


def _compute_common_rivals_all(
    fav_all: List[Dict[str, Any]],
    dog_all: List[Dict[str, Any]],
    *,
    include_samples: bool = False,
) -> Dict[str, Any]:
    """Calcula Regla de 3 sobre TODOS los rivales recientes de ambos equipos, orientada al Favorito."""
    def _eval_side(rows: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for idx, r in enumerate(rows):
            rk = r.get("rk") or ""
            if not rk:
                continue
            is_h = bool(r["is_home"])
            hg, ag = int(r["hg"]), int(r["ag"])
            gf, ga = (hg, ag) if is_h else (ag, hg)
            gd = gf - ga
            wdl_rank = 2 if gd > 0 else (1 if gd == 0 else 0)
            ah_val = r.get("ah")
            exig = _round_q(ah_val if is_h else -ah_val) if ah_val is not None else None
            cov_int = _cov_to_int(ps2._eval_team_ah(hg, ag, float(ah_val), is_h)[0]) if ah_val is not None else None
            grouped.setdefault(rk, []).append({
                "idx": idx,
                "dt": r.get("dt") or (0, 0, 0),
                "rival": r.get("rival") or rk,
                "is_home": is_h,
                "ah": ah_val,
                "exig": exig,
                "cov": cov_int,
                "gd": gd,
                "wdl_rank": wdl_rank,
                "score": r.get("score") or f"{hg}:{ag}",
            })
        return grouped

    f_map = _eval_side(fav_all)
    d_map = _eval_side(dog_all)
    common_keys = [k for k in f_map if k in d_map]

    if not common_keys:
        return {
            "r3_n": 0, "r3_fb": 0, "r3_db": 0, "r3_eq": 0,
            "r3_edge": "NONE",
            "r3_fc": 0, "r3_fn": 0, "r3_fcp": None,
            "r3_dc": 0, "r3_dn": 0, "r3_dcp": None,
            "r3_exg": None, "r3_gdg": None,
            "r3_top": [],
        }

    fb = db = eq = 0
    fc = fn = dc = dn = 0
    adj_diffs: List[float] = []
    gd_diffs: List[int] = []
    decorated: List[Tuple[Tuple[int, Tuple[int, int, int]], List[Any]]] = []

    for rk in common_keys:
        flist = f_map[rk]
        dlist = d_map[rk]
        best_pair: Optional[Tuple[Dict[str, Any], Dict[str, Any]]] = None
        best_rank = 10**9
        for i, fev in enumerate(flist):
            for j, dev in enumerate(dlist):
                if fev["is_home"] == dev["is_home"]:
                    rank = max(i, j) * 100 + (i + j)
                    if rank < best_rank:
                        best_rank = rank
                        best_pair = (fev, dev)
        f_ch, d_ch = best_pair if best_pair else (flist[0], dlist[0])
        same_venue = f_ch["is_home"] == d_ch["is_home"]

        if f_ch["cov"] in (1, -1):
            fn += 1
            if f_ch["cov"] == 1:
                fc += 1
        if d_ch["cov"] in (1, -1):
            dn += 1
            if d_ch["cov"] == 1:
                dc += 1

        if f_ch["exig"] is not None and d_ch["exig"] is not None:
            f_adj = f_ch["exig"] - (0.25 if f_ch["is_home"] else -0.25)
            d_adj = d_ch["exig"] - (0.25 if d_ch["is_home"] else -0.25)
            adj_diffs.append(round(f_adj - d_adj, 2))

        gd_diffs.append(f_ch["gd"] - d_ch["gd"])

        if f_ch["cov"] == 1 and d_ch["cov"] == -1:
            winner = "F"
            fb += 1
        elif d_ch["cov"] == 1 and f_ch["cov"] == -1:
            winner = "D"
            db += 1
        elif f_ch["wdl_rank"] > d_ch["wdl_rank"]:
            winner = "F"
            fb += 1
        elif d_ch["wdl_rank"] > f_ch["wdl_rank"]:
            winner = "D"
            db += 1
        else:
            winner = "E"
            eq += 1

        if include_samples:
            sort_k = (1 if same_venue else 0, max(f_ch["dt"], d_ch["dt"]))
            decorated.append((sort_k, [
                f_ch["rival"],
                f_ch["exig"],
                f_ch["cov"],
                d_ch["exig"],
                d_ch["cov"],
                winner,
            ]))

    exg = round(sum(adj_diffs) / len(adj_diffs), 2) if adj_diffs else None
    gdg = round(sum(gd_diffs) / len(gd_diffs), 2) if gd_diffs else None

    if fb > db:
        edge = "FAV"
    elif db > fb:
        edge = "DOG"
    elif exg is not None and exg >= 0.40:
        edge = "FAV"
    elif exg is not None and exg <= -0.40:
        edge = "DOG"
    else:
        edge = "EVEN"

    r3_top: List[List[Any]] = []
    if include_samples and decorated:
        decorated.sort(key=lambda x: x[0], reverse=True)
        r3_top = [x[1] for x in decorated[:3]]

    return {
        "r3_n": len(common_keys),
        "r3_fb": fb,
        "r3_db": db,
        "r3_eq": eq,
        "r3_edge": edge,
        "r3_fc": fc,
        "r3_fn": fn,
        "r3_fcp": round((fc / fn) * 100.0, 1) if fn > 0 else None,
        "r3_dc": dc,
        "r3_dn": dn,
        "r3_dcp": round((dc / dn) * 100.0, 1) if dn > 0 else None,
        "r3_exg": exg,
        "r3_gdg": gdg,
        "r3_top": r3_top,
    }


def _extract_col3_and_indirects(
    payload: Dict[str, Any],
    home_name: str,
    away_name: str,
    ah_q: float,
    fav_is_home: bool,
) -> Dict[str, Any]:
    """Extrae Col3 (MEJORA/IGUALA/EMPEORA + cobertura espejo) e Indirectas orientadas al Favorito."""
    col3 = payload.get("h2h_col3") if isinstance(payload.get("h2h_col3"), dict) else {}
    c3_ok = 0
    c3_st: Optional[str] = None
    c3_tp: Optional[str] = None
    c3_ah: Optional[float] = None
    c3_sc: Optional[str] = None
    c3_cov: Optional[int] = None

    if col3.get("status") == "found" and col3.get("goles_home") is not None and col3.get("goles_away") is not None:
        try:
            c_hg = int(col3["goles_home"])
            c_ag = int(col3["goles_away"])
            c3_ok = 1
            c3_sc = f"{c_hg}:{c_ag}"
            c3_info = ps2._extract_col3_status(payload, ah_q)
            c3_st = c3_info.get("status")
            c3_tp = c3_info.get("type")
            c3_ah = _round_q(c3_info.get("ah"))
            if c3_ah is not None:
                # Identificar el equipo espejo (rival previo del NoFav o equivalente en Col3)
                lhm = payload.get("last_home_match") or {}
                lam = payload.get("last_away_match") or {}
                mirror_team = ""
                if fav_is_home and isinstance(lam, dict):
                    lh = lam.get("home_team") or lam.get("home") or ""
                    la = lam.get("away_team") or lam.get("away") or ""
                    mirror_team = la if ps2._same_team(away_name, lh) else lh
                elif (not fav_is_home) and isinstance(lhm, dict):
                    lh = lhm.get("home_team") or lhm.get("home") or ""
                    la = lhm.get("away_team") or lhm.get("away") or ""
                    mirror_team = la if ps2._same_team(home_name, lh) else lh

                c_home = col3.get("h2h_home_team_name") or col3.get("home_team") or ""
                c_away = col3.get("h2h_away_team_name") or col3.get("away_team") or ""
                if mirror_team and c_home and ps2._same_team(mirror_team, c_home):
                    c3_cov = _cov_to_int(ps2._eval_team_ah(c_hg, c_ag, float(c3_ah), True)[0])
                elif mirror_team and c_away and ps2._same_team(mirror_team, c_away):
                    c3_cov = _cov_to_int(ps2._eval_team_ah(c_hg, c_ag, float(c3_ah), False)[0])
                elif c3_tp == "directa":
                    c3_cov = _cov_to_int(ps2._eval_team_ah(c_hg, c_ag, float(c3_ah), fav_is_home)[0])
                elif c3_tp == "inversa":
                    c3_cov = _cov_to_int(ps2._eval_team_ah(c_hg, c_ag, float(c3_ah), not fav_is_home)[0])
        except (TypeError, ValueError):
            pass

    def _eval_ind(node: Any, team_name: str) -> Tuple[Optional[int], Optional[float], Optional[str], Optional[str]]:
        if not isinstance(node, dict):
            return None, None, None, None
        sc_ind = _parse_score_fast(node.get("score"))
        if not sc_ind:
            return None, None, None, None
        ah_ind = _parse_ah_fast(node.get("ah_line") or node.get("ahLine") or node.get("ah"))
        loc_ind = str(node.get("localia") or "").strip().upper()
        if loc_ind == "H":
            sub_is_home = True
        elif loc_ind == "A":
            sub_is_home = False
        else:
            sub_is_home = ps2._same_team(team_name, str(node.get("home_team") or ""))
        gf, ga = (sc_ind[0], sc_ind[1]) if sub_is_home else (sc_ind[1], sc_ind[0])
        wdl = "W" if gf > ga else ("L" if gf < ga else "D")
        exig = _round_q(ah_ind if sub_is_home else -ah_ind) if ah_ind is not None else None
        cov = _cov_to_int(ps2._eval_team_ah(sc_ind[0], sc_ind[1], float(ah_ind), sub_is_home)[0]) if ah_ind is not None else None
        return cov, exig, wdl, f"{sc_ind[0]}:{sc_ind[1]}"

    ci = payload.get("comparativas_indirectas") if isinstance(payload.get("comparativas_indirectas"), dict) else {}
    left_res = _eval_ind(ci.get("left"), home_name)
    right_res = _eval_ind(ci.get("right"), away_name)
    ind_fav = left_res if fav_is_home else right_res
    ind_dog = right_res if fav_is_home else left_res

    return {
        "c3_ok": c3_ok,
        "c3_st": c3_st,
        "c3_tp": c3_tp,
        "c3_ah": c3_ah,
        "c3_sc": c3_sc,
        "c3_cov": c3_cov,
        "if_cv": ind_fav[0],
        "if_ex": ind_fav[1],
        "if_w": ind_fav[2],
        "if_sc": ind_fav[3],
        "id_cv": ind_dog[0],
        "id_ex": ind_dog[1],
        "id_w": ind_dog[2],
        "id_sc": ind_dog[3],
    }


def _summarize_similar_ah_all(all_rows: List[Dict[str, Any]], target_exig: float) -> Dict[str, Any]:
    """Hándicaps similares (±0.25) ganados/cubiertos sobre TODOS los rivales recientes del equipo."""
    n = w = l = win2 = cov = cov_n = same_n = same_cov = 0
    for r in all_rows:
        ah_val = r.get("ah")
        if ah_val is None:
            continue
        is_h = bool(r["is_home"])
        exig = _round_q(ah_val if is_h else -ah_val)
        if exig is None:
            continue
        diff = abs(float(exig) - float(target_exig))
        if diff > 0.26:
            continue
        hg, ag = int(r["hg"]), int(r["ag"])
        gf, ga = (hg, ag) if is_h else (ag, hg)
        gd = gf - ga
        n += 1
        if gd > 0:
            w += 1
            if gd >= 2:
                win2 += 1
        elif gd < 0:
            l += 1
        cov_int = _cov_to_int(ps2._eval_team_ah(hg, ag, float(ah_val), is_h)[0])
        if cov_int == 1:
            cov += 1
            cov_n += 1
        elif cov_int == -1:
            cov_n += 1

        if diff <= 0.01 and cov_int in (1, -1):
            same_n += 1
            if cov_int == 1:
                same_cov += 1

    return {
        "n": n,
        "w": w,
        "l": l,
        "win2": win2,
        "cov": cov,
        "cov_n": cov_n,
        "cov_pct": round((cov / cov_n) * 100.0, 1) if cov_n > 0 else None,
        "win_pct": round((w / n) * 100.0, 1) if n > 0 else None,
        "loss_pct": round((l / n) * 100.0, 1) if n > 0 else None,
        "same_n": same_n,
        "same_cov": same_cov,
    }


def extract_pv3_signature(payload: Dict[str, Any], *, include_samples: bool = False) -> Optional[Dict[str, Any]]:
    """Extrae la firma plana ultra-compacta Patrón 3.0 v6 enfocada al Favorito (5 Pilares)."""
    if not isinstance(payload, dict):
        return None
    mid = str(payload.get("match_id") or payload.get("id") or "").strip()
    odds = payload.get("main_match_odds") if isinstance(payload.get("main_match_odds"), dict) else {}
    ah_raw = odds.get("ah_linea") if odds else None
    if ah_raw in (None, "", "-", "N/A", "?"):
        ah_raw = payload.get("handicap")
    ah_q = _parse_ah_fast(ah_raw)
    if ah_q is None:
        return None

    ou_raw = odds.get("goals_linea") if odds else None
    if ou_raw in (None, "", "-", "N/A", "?"):
        ou_raw = payload.get("goal_line") or payload.get("ou_line")
    ou_num = _round_q(ps2._parse_ou(ou_raw))

    home_name = str(payload.get("home_name") or payload.get("home_team") or "").strip()
    away_name = str(payload.get("away_name") or payload.get("away_team") or "").strip()
    league_name = str(payload.get("league_name") or payload.get("league") or "").strip()
    ctx_curr_meta = ((payload.get("pre_match_context") or {}).get("current") or {})
    league_id = str(
        payload.get("league_id")
        or (ctx_curr_meta.get("league_id") if isinstance(ctx_curr_meta, dict) else "")
        or ""
    ).strip() or None
    raw_date = str(payload.get("match_date") or payload.get("date") or "").split(" ")[0].strip()
    ref_ord = _date_to_ordinal(_parse_date_fast(raw_date))

    if ah_q > 0.01:
        fav_side = "HOME"
        fav_is_home = True
    elif ah_q < -0.01:
        fav_side = "AWAY"
        fav_is_home = False
    else:
        fav_side = "EVEN"
        fav_is_home = True
    fav_abs_ah = round(abs(float(ah_q)), 2)

    sc = _parse_score_fast(payload.get("final_score") or payload.get("score"))
    hg = sc[0] if sc else None
    ag = sc[1] if sc else None
    wdl = ("1" if hg > ag else ("2" if ag > hg else "X")) if sc else None
    fav_res_wdl: Optional[str] = None
    if sc:
        fg, dg = (hg, ag) if fav_is_home else (ag, hg)
        fav_res_wdl = "W" if fg > dg else ("L" if fg < dg else "D")
    fav_cover = ps2._eval_match_fav_cover(hg, ag, ah_q)[0] if sc else None
    ou_res: Optional[str] = None
    if sc and ou_num is not None:
        tg = hg + ag
        if tg > ou_num + 0.01:
            ou_res = "OVER"
        elif tg < ou_num - 0.01:
            ou_res = "UNDER"
        else:
            ou_res = "PUSH"

    home_st = payload.get("home_standings")
    away_st = payload.get("away_standings")
    home_v5, home_all = _collect_team_rows_v6(payload, home_name, "home", ref_ord, league_id)
    away_v5, away_all = _collect_team_rows_v6(payload, away_name, "away", ref_ord, league_id)

    prev_home = _eval_prev_cell(payload.get("last_home_match"), home_v5, home_name, True)
    prev_away = _eval_prev_cell(payload.get("last_away_match"), away_v5, away_name, False)

    home_wr = _extract_team_win_rate(home_st, home_all[:10], home_v5)
    away_wr = _extract_team_win_rate(away_st, away_all[:10], away_v5)

    if fav_is_home:
        fav_prev, dog_prev = prev_home, prev_away
        fav_wr, dog_wr = home_wr, away_wr
        fav_rows, dog_rows = home_v5, away_v5
        fav_all, dog_all = home_all, away_all
    else:
        fav_prev, dog_prev = prev_away, prev_home
        fav_wr, dog_wr = away_wr, home_wr
        fav_rows, dog_rows = away_v5, home_v5
        fav_all, dog_all = away_all, home_all

    pf_mv = round(fav_abs_ah - float(fav_prev["exig"]), 2) if fav_prev["exig"] is not None else None
    wgap = (
        round(float(fav_wr["win_pct"]) - float(dog_wr["win_pct"]), 1)
        if fav_wr["win_pct"] is not None and dog_wr["win_pct"] is not None
        else None
    )

    dog5 = _summarize_dog5(dog_rows, not fav_is_home, ah_q, fav_abs_ah)
    fav5 = _summarize_fav5(fav_rows, fav_is_home, ah_q, fav_abs_ah)
    r3_all = _compute_common_rivals_all(fav_all, dog_all, include_samples=include_samples)
    c3_ind = _extract_col3_and_indirects(payload, home_name, away_name, ah_q, fav_is_home)
    fav_sim = _summarize_similar_ah_all(fav_all, fav_abs_ah)
    dog_sim = _summarize_similar_ah_all(dog_all, -fav_abs_ah)
    sim_gap = (
        round(float(fav_sim["cov_pct"]) - float(dog_sim["cov_pct"]), 1)
        if fav_sim["cov_pct"] is not None and dog_sim["cov_pct"] is not None
        else None
    )

    return {
        "id": mid,
        "dt": raw_date,
        "lg": league_name,
        "hm": home_name,
        "aw": away_name,
        "ah": ah_q,
        "aah": fav_abs_ah,
        "ou": ou_num,
        "fs": fav_side,
        "sc": f"{hg}:{ag}" if sc else None,
        "hg": hg,
        "ag": ag,
        "wdl": wdl,
        "fw_res": fav_res_wdl,
        "fcov": fav_cover,
        "ou_r": ou_res,
        # Pilar 1: Previa del Favorito (y NoFav)
        "pf_ah": fav_prev["ah"],
        "pf_ex": fav_prev["exig"],
        "pf_cv": fav_prev["cov"],
        "pf_w": fav_prev["wdl"],
        "pf_gd": fav_prev["gd"],
        "pf_sc": fav_prev["score"],
        "pf_mv": pf_mv,
        "pd_ex": dog_prev["exig"],
        "pd_cv": dog_prev["cov"],
        "pd_w": dog_prev["wdl"],
        "pd_sc": dog_prev["score"],
        # Pilar 2: Tasa de victorias del Favorito (y rival)
        "fw": fav_wr["win_pct"],
        "funb": fav_wr["unbeaten_pct"],
        "fvw": fav_wr["venue_win_pct"],
        "frk": fav_wr["rank"],
        "frec": fav_wr["total_record"],
        "fvrec": fav_wr["venue_record"],
        "dw": dog_wr["win_pct"],
        "dvl": dog_wr["venue_loss_pct"],
        "drk": dog_wr["rank"],
        "drec": dog_wr["total_record"],
        "wgap": wgap,
        # Pilar 3: No Favorito Últ. 5 en Sede (Res + AH)
        "dn": dog5["n"],
        "dw5": dog5["w"],
        "dd5": dog5["d"],
        "dl5": dog5["l"],
        "dl_p": dog5["loss_pct"],
        "dl2": dog5["loss2_n"],
        "dcov": dog5["cov"],
        "dcn": dog5["cov_n"],
        "dcp": dog5["cov_pct"],
        "dtod": dog5["today_cov"],
        "dtn": dog5["today_n"],
        "dtp": dog5["today_pct"],
        "dvfn": dog5["vf_n"],
        "dvfc": dog5["vf_cov"],
        "dvfcp": dog5["vf_cov_pct"],
        "dvfl": dog5["vf_loss"],
        "dvfl2": dog5["vf_loss2"],
        "dvfgd": dog5["vf_avg_gd"],
        "dsmn": dog5["same_n"],
        "dsmc": dog5["same_cov"],
        "devn": dog5["ev_n"],
        "devcp": dog5["ev_cov_pct"],
        "dgf": dog5["gf_avg"],
        "dga": dog5["ga_avg"],
        "dlast": dog5["last_wdl"],
        "dlcv": dog5["last_cov"],
        "dlex": dog5["last_exig"],
        "dlgd": dog5["last_gd"],
        "dst": dog5["strip"],
        # Pilar 4: Favorito Últ. 5 en Sede (Res + opc. AH)
        "fn": fav5["n"],
        "fw5": fav5["w"],
        "fd5": fav5["d"],
        "fl5": fav5["l"],
        "fwp": fav5["win_pct"],
        "fup": fav5["unb_pct"],
        "fseq": fav5["seq"],
        "fl3w": fav5["l3_w"],
        "fl3p": fav5["l3_pts_pct"],
        "fl3g": fav5["l3_gf"],
        "fl3s": fav5["l3_sl"],
        "fnws": fav5["no_win_streak"],
        "fws": fav5["win_streak"],
        "fmom": fav5["momentum"],
        "ftod": fav5["today_cov"],
        "ftn": fav5["today_n"],
        "ftp": fav5["today_pct"],
        "fw2": fav5["win2_n"],
        "fsl": fav5["sl_n"],
        "fgf": fav5["gf_avg"],
        "fga": fav5["ga_avg"],
        "fgd": fav5["avg_gd"],
        "fcov5": fav5["cov"],
        "fcn5": fav5["cov_n"],
        "fcp5": fav5["cov_pct"],
        "fl3c": fav5["l3_cov"],
        "fl3cn": fav5["l3_cov_n"],
        "fsmc": fav5["same_cov"],
        "fsmn": fav5["same_n"],
        "fst": fav5["strip"],
        # Pilar 5: Rivales Comunes (todos) + Col3 + Indirectas + AH Similares Ganados
        **r3_all,
        **c3_ind,
        "fs_n": fav_sim["n"],
        "fs_w": fav_sim["w"],
        "fs_wp": fav_sim["win_pct"],
        "fs_w2": fav_sim["win2"],
        "fs_cov": fav_sim["cov"],
        "fs_cn": fav_sim["cov_n"],
        "fs_cp": fav_sim["cov_pct"],
        "fs_smn": fav_sim["same_n"],
        "fs_smc": fav_sim["same_cov"],
        "ds_n": dog_sim["n"],
        "ds_l": dog_sim["l"],
        "ds_lp": dog_sim["loss_pct"],
        "ds_cov": dog_sim["cov"],
        "ds_cn": dog_sim["cov_n"],
        "ds_cp": dog_sim["cov_pct"],
        "ds_smn": dog_sim["same_n"],
        "ds_smc": dog_sim["same_cov"],
        "sim_gap": sim_gap,
    }


def _invalidate_ram_index() -> None:
    with _PV3_LOCK:
        _PV3_BY_EXACT_AH.clear()
        _PV3_BY_ABS_AH.clear()
        _PV3_READY_AHS.clear()
        _PV3_META["path"] = None
        _PV3_META["mtime_ns"] = None
        _PV3_META["count"] = 0
    with _CARD_CACHE_LOCK:
        _CARD_CACHE.clear()


def _fetch_cards_cached(match_ids: List[str]) -> Dict[str, Dict[str, Any]]:
    """Lee tarjetas del Explorador con caché LRU en RAM para re-filtrados instantáneos."""
    out: Dict[str, Dict[str, Any]] = {}
    missing: List[str] = []
    with _CARD_CACHE_LOCK:
        for mid in match_ids:
            card = _CARD_CACHE.get(mid)
            if card is not None:
                _CARD_CACHE.move_to_end(mid)
                out[mid] = card
            else:
                missing.append(mid)

    if missing:
        fetched = ps2._fetch_explorer_cards_bulk(missing)
        if fetched:
            with _CARD_CACHE_LOCK:
                for mid, card in fetched.items():
                    _CARD_CACHE[mid] = card
                    _CARD_CACHE.move_to_end(mid)
                while len(_CARD_CACHE) > _CARD_CACHE_MAX:
                    _CARD_CACHE.popitem(last=False)
            out.update(fetched)
    return out


def _safe_unlink(path: Path) -> None:
    try:
        if path.exists():
            path.unlink()
    except OSError:
        pass


def _extract_index_row(row: Tuple[Any, ...]) -> Optional[Tuple[str, str, float, float, str]]:
    mid, upd, score, mdate, handicap, pj = row
    try:
        payload = json.loads(pj)
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    payload.setdefault("match_id", str(mid))
    if not payload.get("final_score") and score:
        payload["final_score"] = score
    if not payload.get("match_date") and mdate:
        payload["match_date"] = mdate
    if not payload.get("handicap") and handicap not in (None, ""):
        payload["handicap"] = handicap
    sig = extract_pv3_signature(payload)
    if sig is None or sig.get("hg") is None:
        return None
    return (
        str(mid),
        str(upd or ""),
        float(sig["ah"]),
        float(sig["aah"]),
        json.dumps(sig, ensure_ascii=False, separators=(",", ":")),
    )


def _open_src_ro(src_db: Path) -> sqlite3.Connection:
    conn_src = sqlite3.connect(f"file:{src_db.as_posix()}?mode=ro", uri=True, timeout=30.0)
    conn_src.execute("PRAGMA busy_timeout=30000")
    return conn_src


def _cleanup_orphan_temps(idx_db: Path) -> None:
    try:
        prefix = f"{idx_db.stem}.tmp."
        for p in idx_db.parent.iterdir():
            if p.name.startswith(prefix):
                _safe_unlink(p)
    except OSError:
        pass


def _ensure_v5_schema(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS pv3_sigs (
            match_id TEXT PRIMARY KEY,
            updated_at TEXT,
            ah REAL NOT NULL,
            abs_ah REAL NOT NULL,
            sig_json TEXT NOT NULL
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_pv3_ah ON pv3_sigs(ah)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_pv3_abs_ah ON pv3_sigs(abs_ah)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS pv3_ah_ready (
            ah REAL PRIMARY KEY,
            built_at TEXT NOT NULL,
            row_count INTEGER NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS pv3_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
        """
    )
    conn.execute(f"PRAGMA user_version = {PV3_SCHEMA_VERSION}")


def _needed_ahs(
    target_ah: float,
    target_abs_ah: float,
    *,
    exact_ah_only: bool,
    mirror_role: bool,
) -> List[float]:
    ahs: List[float] = []
    seen: Set[float] = set()

    def _push(val: Optional[float]) -> None:
        if val is None:
            return
        q = _round_q(float(val))
        if q is not None and q not in seen:
            seen.add(q)
            ahs.append(q)

    _push(target_ah)
    if mirror_role and target_abs_ah > 0.01:
        _push(-target_ah)

    if not exact_ah_only:
        for delta in (-0.25, 0.25):
            near_ah = _round_q(target_ah + delta)
            if near_ah is None:
                continue
            if target_ah > 0.01 and near_ah <= 0.01:
                continue
            if target_ah < -0.01 and near_ah >= -0.01:
                continue
            _push(near_ah)
            if mirror_role and abs(near_ah) > 0.01:
                _push(-near_ah)
    return ahs


def _build_full_atomic(src_db: Path, idx_db: Path) -> Tuple[int, int, int]:
    """Construye el índice completo en un archivo temporal sin bloqueos y lo intercambia atómicamente."""
    idx_db.parent.mkdir(parents=True, exist_ok=True)
    _cleanup_orphan_temps(idx_db)
    tmp_db = idx_db.with_name(f"{idx_db.stem}.tmp.{os.getpid()}.{int(time.time() * 1000)}.sqlite")
    _safe_unlink(tmp_db)

    inserted = 0
    skipped = 0
    total_rows = 0
    conn_tmp = sqlite3.connect(str(tmp_db), timeout=30.0)
    try:
        conn_tmp.execute("PRAGMA journal_mode=OFF")
        conn_tmp.execute("PRAGMA synchronous=OFF")
        conn_tmp.execute("PRAGMA temp_store=MEMORY")
        conn_tmp.execute("PRAGMA cache_size=-32000")
        conn_tmp.execute(
            """
            CREATE TABLE pv3_sigs (
                match_id TEXT PRIMARY KEY,
                updated_at TEXT,
                ah REAL NOT NULL,
                abs_ah REAL NOT NULL,
                sig_json TEXT NOT NULL
            )
            """
        )
        conn_tmp.execute(
            """
            CREATE TABLE pv3_ah_ready (
                ah REAL PRIMARY KEY,
                built_at TEXT NOT NULL,
                row_count INTEGER NOT NULL
            )
            """
        )
        conn_tmp.execute(
            """
            CREATE TABLE pv3_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )

        conn_src = _open_src_ro(src_db)
        try:
            cur = conn_src.execute(
                "SELECT match_id, updated_at, score, match_date, handicap, payload_json "
                "FROM matches WHERE state='historical'"
            )
            batch: List[Tuple[str, str, float, float, str]] = []
            while True:
                rows = cur.fetchmany(1500)
                if not rows:
                    break
                for row in rows:
                    rec = _extract_index_row(row)
                    if rec is None:
                        skipped += 1
                    else:
                        batch.append(rec)
                if batch:
                    conn_tmp.executemany(
                        "INSERT OR REPLACE INTO pv3_sigs(match_id, updated_at, ah, abs_ah, sig_json) VALUES (?, ?, ?, ?, ?)",
                        batch,
                    )
                    inserted += len(batch)
                    batch.clear()
        finally:
            conn_src.close()

        conn_tmp.execute("CREATE INDEX idx_pv3_ah ON pv3_sigs(ah)")
        conn_tmp.execute("CREATE INDEX idx_pv3_abs_ah ON pv3_sigs(abs_ah)")
        now_s = dt.datetime.utcnow().isoformat()
        conn_tmp.execute(
            "INSERT OR REPLACE INTO pv3_ah_ready(ah, built_at, row_count) "
            "SELECT ah, ?, COUNT(*) FROM pv3_sigs GROUP BY ah",
            (now_s,),
        )
        conn_tmp.execute("INSERT OR REPLACE INTO pv3_meta(key, value) VALUES ('full_built', '1')")
        conn_tmp.execute(f"PRAGMA user_version = {PV3_SCHEMA_VERSION}")
        conn_tmp.execute("PRAGMA journal_mode=DELETE")
        conn_tmp.commit()
        total_rows = int(conn_tmp.execute("SELECT COUNT(*) FROM pv3_sigs").fetchone()[0])
    except Exception:
        conn_tmp.close()
        _safe_unlink(tmp_db)
        raise
    else:
        conn_tmp.close()

    with _PV3_LOCK:
        _PV3_BY_EXACT_AH.clear()
        _PV3_BY_ABS_AH.clear()
        _PV3_READY_AHS.clear()
        _PV3_META["path"] = None
        _PV3_META["mtime_ns"] = None
        _PV3_META["count"] = 0

        last_err: Optional[OSError] = None
        for attempt in range(8):
            try:
                os.replace(str(tmp_db), str(idx_db))
                last_err = None
                break
            except OSError as exc:
                last_err = exc
                time.sleep(0.15 * (attempt + 1))

        if last_err is not None:
            _safe_unlink(tmp_db)
            raise last_err

        _safe_unlink(Path(f"{idx_db}-wal"))
        _safe_unlink(Path(f"{idx_db}-shm"))

    return total_rows, inserted, skipped


def _build_incremental_inplace(src_db: Path, idx_db: Path) -> Tuple[int, int, int]:
    """Actualiza solo los partidos nuevos/modificados (si es lazy, actualiza solo los AH ya cacheados)."""
    conn_idx = sqlite3.connect(str(idx_db), timeout=30.0)
    inserted = 0
    skipped = 0
    try:
        conn_idx.execute("PRAGMA busy_timeout=30000")
        conn_idx.execute("PRAGMA journal_mode=DELETE")
        conn_idx.execute("PRAGMA synchronous=NORMAL")
        conn_idx.execute("PRAGMA temp_store=MEMORY")
        _ensure_v5_schema(conn_idx)

        meta_row = conn_idx.execute("SELECT value FROM pv3_meta WHERE key='full_built'").fetchone()
        full_built = bool(meta_row and meta_row[0] == "1")
        ready_ahs = [float(r[0]) for r in conn_idx.execute("SELECT ah FROM pv3_ah_ready")]

        existing_updated: Dict[str, str] = {}
        for mid, upd in conn_idx.execute("SELECT match_id, updated_at FROM pv3_sigs"):
            existing_updated[str(mid)] = str(upd or "")

        conn_src = _open_src_ro(src_db)
        try:
            to_fetch: List[str] = []
            if full_built or not ready_ahs:
                src_iter = conn_src.execute(
                    "SELECT match_id, updated_at FROM matches WHERE state='historical'"
                )
                for mid, upd in src_iter:
                    mid_s = str(mid)
                    upd_s = str(upd or "")
                    if existing_updated.get(mid_s) != upd_s:
                        to_fetch.append(mid_s)
            else:
                seen_fetch: Set[str] = set()
                for ah_k in ready_ahs:
                    for mid, upd in conn_src.execute(
                        "SELECT match_id, updated_at FROM matches "
                        "WHERE state='historical' AND handicap >= ? AND handicap <= ?",
                        (ah_k - 0.01, ah_k + 0.01),
                    ):
                        mid_s = str(mid)
                        if mid_s in seen_fetch:
                            continue
                        if existing_updated.get(mid_s) != str(upd or ""):
                            seen_fetch.add(mid_s)
                            to_fetch.append(mid_s)

            batch: List[Tuple[str, str, float, float, str]] = []
            for i in range(0, len(to_fetch), 500):
                chunk = to_fetch[i:i + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = conn_src.execute(
                    f"SELECT match_id, updated_at, score, match_date, handicap, payload_json "
                    f"FROM matches WHERE match_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                for row in rows:
                    rec = _extract_index_row(row)
                    if rec is None:
                        skipped += 1
                    else:
                        batch.append(rec)
                if len(batch) >= 1000:
                    conn_idx.executemany(
                        "INSERT OR REPLACE INTO pv3_sigs(match_id, updated_at, ah, abs_ah, sig_json) VALUES (?, ?, ?, ?, ?)",
                        batch,
                    )
                    inserted += len(batch)
                    batch.clear()
            if batch:
                conn_idx.executemany(
                    "INSERT OR REPLACE INTO pv3_sigs(match_id, updated_at, ah, abs_ah, sig_json) VALUES (?, ?, ?, ?, ?)",
                    batch,
                )
                inserted += len(batch)
            if ready_ahs and inserted > 0:
                now_s = dt.datetime.utcnow().isoformat()
                for ah_k in ready_ahs:
                    cnt = int(conn_idx.execute("SELECT COUNT(*) FROM pv3_sigs WHERE ah = ?", (ah_k,)).fetchone()[0])
                    conn_idx.execute(
                        "INSERT OR REPLACE INTO pv3_ah_ready(ah, built_at, row_count) VALUES (?, ?, ?)",
                        (ah_k, now_s, cnt),
                    )
            conn_idx.commit()
        finally:
            conn_src.close()

        total_rows = int(conn_idx.execute("SELECT COUNT(*) FROM pv3_sigs").fetchone()[0])
    finally:
        conn_idx.close()
    return total_rows, inserted, skipped


def _is_valid_v5_index(idx_db: Path) -> bool:
    if not idx_db.exists():
        return False
    conn = None
    try:
        conn = sqlite3.connect(f"file:{idx_db.as_posix()}?mode=ro", uri=True, timeout=10.0)
        conn.execute("PRAGMA busy_timeout=10000")
        ver = int(conn.execute("PRAGMA user_version").fetchone()[0] or 0)
        if ver != PV3_SCHEMA_VERSION:
            return False
        tbl = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pv3_sigs'"
        ).fetchone()
        return tbl is not None
    except sqlite3.Error:
        return False
    finally:
        if conn is not None:
            conn.close()


def build_or_update_pv3_index(
    incremental: bool = True,
    *,
    app_db_path: Optional[Path] = None,
    dest_path: Optional[Path] = None,
    _already_locked: bool = False,
) -> Dict[str, Any]:
    """Construye o actualiza `data/pv3_index_v5.sqlite` sin bloqueos SQLite (construcción atómica)."""
    def _run() -> Dict[str, Any]:
        t0 = time.perf_counter()
        src_db = Path(app_db_path) if app_db_path else APP_DB_PATH
        idx_db = Path(dest_path) if dest_path else PV3_INDEX_PATH
        if not src_db.exists():
            raise FileNotFoundError(f"No existe la base SQLite origen: {src_db}")

        effective_incremental = bool(incremental) and _is_valid_v5_index(idx_db)
        mode = "incremental" if effective_incremental else "full"

        if effective_incremental:
            try:
                total_rows, inserted_or_updated, skipped_invalid = _build_incremental_inplace(src_db, idx_db)
            except sqlite3.OperationalError:
                mode = "full"
                total_rows, inserted_or_updated, skipped_invalid = _build_full_atomic(src_db, idx_db)
        else:
            total_rows, inserted_or_updated, skipped_invalid = _build_full_atomic(src_db, idx_db)

        if dest_path is None:
            _invalidate_ram_index()

        elapsed_s = round(time.perf_counter() - t0, 2)
        return {
            "status": "success",
            "schema_version": PV3_SCHEMA_VERSION,
            "index_path": str(idx_db),
            "mode": mode,
            "total_indexed": total_rows,
            "updated": inserted_or_updated,
            "skipped": skipped_invalid,
            "elapsed_seconds": elapsed_s,
        }

    if _already_locked:
        return _run()
    with _PV3_BUILD_LOCK:
        return _run()


def _resolve_pv3_index_path() -> Path:
    if PV3_INDEX_PATH.exists():
        return PV3_INDEX_PATH
    if render_pattern_store is not None:
        dl_path = render_pattern_store.ensure_pv3_index_db()
        if dl_path is not None and dl_path.exists():
            return dl_path
    return PV3_INDEX_PATH


def _ensure_ahs_in_ram(needed_ahs: Sequence[float]) -> int:
    """Garantiza en ~10 ms (cacheado) o ~1 s (primera vez de ese AH) los candidatos exactos en RAM."""
    idx_path = _resolve_pv3_index_path()
    req_ahs = [_round_q(float(a)) for a in needed_ahs if a is not None]
    req_ahs = [a for a in req_ahs if a is not None]

    # Camino rápido O(1) sin abrir SQLite
    with _PV3_LOCK:
        if _PV3_META.get("path") == str(idx_path) and all(a in _PV3_READY_AHS for a in req_ahs):
            return int(_PV3_META.get("count", 0))

    with _PV3_BUILD_LOCK:
        with _PV3_LOCK:
            if _PV3_META.get("path") != str(idx_path):
                _PV3_BY_EXACT_AH.clear()
                _PV3_BY_ABS_AH.clear()
                _PV3_READY_AHS.clear()
                _PV3_META["path"] = str(idx_path)
                _PV3_META["count"] = 0
            missing_ahs = [a for a in req_ahs if a not in _PV3_READY_AHS]
            if not missing_ahs:
                return int(_PV3_META.get("count", 0))
            if _IS_RENDER and (len(_PV3_READY_AHS) + len(missing_ahs)) > 4:
                _PV3_BY_EXACT_AH.clear()
                _PV3_BY_ABS_AH.clear()
                _PV3_READY_AHS.clear()
                missing_ahs = list(dict.fromkeys(req_ahs))

        # Modo solo lectura directo en Render sobre el índice completo preconstruido
        if _IS_RENDER and idx_path.exists():
            conn_ro = sqlite3.connect(f"file:{idx_path.as_posix()}?mode=ro", uri=True, timeout=30.0)
            loaded_by_ah: Dict[float, List[Dict[str, Any]]] = {}
            total_count = 0
            loads = json.loads
            try:
                for ah_k in missing_ahs:
                    sigs_list: List[Dict[str, Any]] = []
                    for (sig_json,) in conn_ro.execute("SELECT sig_json FROM pv3_sigs WHERE ah = ?", (ah_k,)):
                        try:
                            sig = loads(sig_json)
                        except Exception:
                            continue
                        if isinstance(sig, dict):
                            sigs_list.append(sig)
                    loaded_by_ah[ah_k] = sigs_list
                total_count = int(conn_ro.execute("SELECT COUNT(*) FROM pv3_sigs").fetchone()[0])
            finally:
                conn_ro.close()

            with _PV3_LOCK:
                for ah_k, sigs_list in loaded_by_ah.items():
                    _PV3_BY_EXACT_AH[ah_k] = sigs_list
                    _PV3_READY_AHS.add(ah_k)
                _PV3_META["path"] = str(idx_path)
                _PV3_META["count"] = total_count
            return total_count

        idx_path.parent.mkdir(parents=True, exist_ok=True)
        _cleanup_orphan_temps(idx_path)

        conn_idx = sqlite3.connect(str(idx_path), timeout=30.0)
        loaded_by_ah: Dict[float, List[Dict[str, Any]]] = {}
        total_count = 0
        loads = json.loads
        dumps = json.dumps
        try:
            conn_idx.execute("PRAGMA busy_timeout=30000")
            conn_idx.execute("PRAGMA journal_mode=WAL")
            conn_idx.execute("PRAGMA synchronous=NORMAL")
            conn_idx.execute("PRAGMA temp_store=MEMORY")

            ver = int(conn_idx.execute("PRAGMA user_version").fetchone()[0] or 0)
            if ver != PV3_SCHEMA_VERSION:
                conn_idx.execute("DROP TABLE IF EXISTS pv3_sigs")
                conn_idx.execute("DROP TABLE IF EXISTS pv3_ah_ready")
                conn_idx.execute("DROP TABLE IF EXISTS pv3_meta")
            _ensure_v5_schema(conn_idx)

            meta_row = conn_idx.execute("SELECT value FROM pv3_meta WHERE key='full_built'").fetchone()
            full_built = bool(meta_row and meta_row[0] == "1")
            ready_in_db = {
                _round_q(float(r[0]))
                for r in conn_idx.execute("SELECT ah FROM pv3_ah_ready")
            }

            to_build: List[float] = []
            for ah_k in missing_ahs:
                if full_built or ah_k in ready_in_db:
                    sigs_list: List[Dict[str, Any]] = []
                    for (sig_json,) in conn_idx.execute(
                        "SELECT sig_json FROM pv3_sigs WHERE ah = ?",
                        (ah_k,),
                    ):
                        try:
                            sig = loads(sig_json)
                        except Exception:
                            continue
                        if isinstance(sig, dict):
                            sigs_list.append(sig)
                    loaded_by_ah[ah_k] = sigs_list
                else:
                    to_build.append(ah_k)

            if to_build and APP_DB_PATH.exists():
                conn_src = _open_src_ro(APP_DB_PATH)
                try:
                    now_s = dt.datetime.utcnow().isoformat()
                    for ah_k in to_build:
                        sigs_list = []
                        batch: List[Tuple[str, str, float, float, str]] = []
                        cur = conn_src.execute(
                            "SELECT match_id, updated_at, score, match_date, handicap, payload_json "
                            "FROM matches WHERE state='historical' AND handicap >= ? AND handicap <= ?",
                            (ah_k - 0.01, ah_k + 0.01),
                        )
                        for mid, upd, score, mdate, handicap, pj in cur:
                            try:
                                payload = loads(pj)
                            except Exception:
                                continue
                            if not isinstance(payload, dict):
                                continue
                            payload.setdefault("match_id", str(mid))
                            if not payload.get("final_score") and score:
                                payload["final_score"] = score
                            if not payload.get("match_date") and mdate:
                                payload["match_date"] = mdate
                            if not payload.get("handicap") and handicap not in (None, ""):
                                payload["handicap"] = handicap
                            sig = extract_pv3_signature(payload)
                            if sig is None or sig.get("hg") is None:
                                continue
                            sig_ah = float(sig["ah"])
                            if abs(sig_ah - ah_k) > 0.01:
                                continue
                            sigs_list.append(sig)
                            batch.append((
                                str(mid),
                                str(upd or ""),
                                sig_ah,
                                float(sig["aah"]),
                                dumps(sig, ensure_ascii=False, separators=(",", ":")),
                            ))
                        if batch:
                            conn_idx.executemany(
                                "INSERT OR REPLACE INTO pv3_sigs(match_id, updated_at, ah, abs_ah, sig_json) VALUES (?, ?, ?, ?, ?)",
                                batch,
                            )
                        conn_idx.execute(
                            "INSERT OR REPLACE INTO pv3_ah_ready(ah, built_at, row_count) VALUES (?, ?, ?)",
                            (ah_k, now_s, len(sigs_list)),
                        )
                        loaded_by_ah[ah_k] = sigs_list
                    conn_idx.commit()
                finally:
                    conn_src.close()
            else:
                for ah_k in to_build:
                    loaded_by_ah[ah_k] = []
                conn_idx.commit()

            total_count = int(conn_idx.execute("SELECT COUNT(*) FROM pv3_sigs").fetchone()[0])
        finally:
            conn_idx.close()

        with _PV3_LOCK:
            for ah_k, sigs_list in loaded_by_ah.items():
                _PV3_BY_EXACT_AH[ah_k] = sigs_list
                _PV3_READY_AHS.add(ah_k)
            _PV3_META["path"] = str(idx_path)
            _PV3_META["count"] = total_count
        return total_count


def _seq_similarity(seq_a: str, seq_b: str) -> Optional[float]:
    if not seq_a or not seq_b:
        return None
    n = min(len(seq_a), len(seq_b), 5)
    if n == 0:
        return None
    w_sum = 0.0
    e_sum = 0.0
    for i in range(n):
        w = _SEQ_POS_WEIGHTS[i]
        w_sum += w
        ca, cb = seq_a[i], seq_b[i]
        if ca == cb:
            e_sum += w
        elif ca == "D" or cb == "D":
            e_sum += w * 0.35
    return e_sum / w_sum if w_sum > 0 else None


def _same_ah_rate(
    sig: Dict[str, Any],
    v_n_key: str,
    v_c_key: str,
    a_n_key: str,
    a_c_key: str,
) -> Optional[float]:
    vn = int(sig.get(v_n_key) or 0)
    if vn >= 1:
        return float(sig.get(v_c_key) or 0) / vn
    an = int(sig.get(a_n_key) or 0)
    if an >= 1:
        return float(sig.get(a_c_key) or 0) / an
    return None


def _jump_dir(mv: Optional[float]) -> Optional[str]:
    if mv is None:
        return None
    if float(mv) >= 0.25:
        return "UP"
    if float(mv) <= -0.25:
        return "DOWN"
    return "KEEP"


def _score_candidate_v5(
    t: Dict[str, Any],
    c: Dict[str, Any],
    *,
    is_exact_ah: bool,
    same_side: bool,
    include_fav_ah: bool,
) -> Dict[str, Any]:
    """Puntuación plana ultra-rápida sobre los 4 pilares enfocados al Favorito."""
    # --- PILAR 1: Hándicap + Previa Inmediata del Favorito (25%) ---
    p1_p = 0.0
    p1_e = 0.0

    t_pf_ex = t["pf_ex"]
    c_pf_ex = c["pf_ex"]
    pf_ah_diff: Optional[float] = None
    step_fav = 4
    role_flip = False
    if t_pf_ex is not None:
        p1_p += 4.0
        if c_pf_ex is not None:
            pf_ah_diff = round(abs(c_pf_ex - t_pf_ex), 2)
            role_flip = (t_pf_ex >= 0.25 and c_pf_ex <= -0.25) or (t_pf_ex <= -0.25 and c_pf_ex >= 0.25)
            if role_flip:
                step_fav = 4
            elif pf_ah_diff <= 0.01:
                step_fav = 0
                p1_e += 4.0
            elif pf_ah_diff <= 0.26:
                step_fav = 1
                p1_e += 3.4
            elif pf_ah_diff <= 0.51:
                step_fav = 2
                p1_e += 2.6
            elif pf_ah_diff <= 0.76:
                step_fav = 3
                p1_e += 1.2

    t_pf_cv = t["pf_cv"]
    c_pf_cv = c["pf_cv"]
    prev_fav_cov_match = False
    if t_pf_cv is not None:
        p1_p += 3.5
        if c_pf_cv == t_pf_cv:
            p1_e += 3.5
            prev_fav_cov_match = True

    t_pf_w = t["pf_w"]
    c_pf_w = c["pf_w"]
    prev_fav_wdl_match = False
    if t_pf_w is not None:
        p1_p += 1.5
        if c_pf_w == t_pf_w:
            p1_e += 1.5
            prev_fav_wdl_match = True
        elif c_pf_w == "D" or t_pf_w == "D":
            p1_e += 0.45

    t_pf_gd = t["pf_gd"]
    c_pf_gd = c["pf_gd"]
    if t_pf_gd is not None:
        p1_p += 1.0
        if c_pf_gd is not None:
            sim_gd = 1.0 - abs(c_pf_gd - t_pf_gd) / 3.0
            if sim_gd > 0.0:
                p1_e += sim_gd

    t_pf_mv = t["pf_mv"]
    c_pf_mv = c["pf_mv"]
    if t_pf_mv is not None:
        p1_p += 1.0
        if c_pf_mv is not None:
            sim_mv = 1.0 - abs(c_pf_mv - t_pf_mv) / 1.0
            if sim_mv > 0.0:
                p1_e += sim_mv

    p1_pct = round((p1_e / p1_p) * 100.0, 1) if p1_p > 0.0 else None
    if p1_pct is not None and not is_exact_ah:
        p1_pct = max(0.0, round(p1_pct - 6.0, 1))

    # --- PILAR 2: Tasa de Victorias del Favorito + Nivel (25%) ---
    p2_p = 0.0
    p2_e = 0.0
    t_fw = t["fw"]
    c_fw = c["fw"]
    fav_win_diff: Optional[float] = None
    fav_win_10_match = False
    fav_win_15_match = False

    if t_fw is not None:
        p2_p += 4.5
        if c_fw is not None:
            fav_win_diff = round(abs(c_fw - t_fw), 1)
            if fav_win_diff <= 10.0:
                fav_win_10_match = True
            if fav_win_diff <= 15.0:
                fav_win_15_match = True
            sim_fw = 1.0 - fav_win_diff / 28.0
            if sim_fw > 0.0:
                p2_e += sim_fw * 4.5

    t_fvw = t["fvw"]
    c_fvw = c["fvw"]
    if t_fvw is not None:
        p2_p += 2.5
        if c_fvw is not None:
            sim = 1.0 - abs(c_fvw - t_fvw) / 38.0
            if sim > 0.0:
                p2_e += sim * 2.5

    t_funb = t["funb"]
    c_funb = c["funb"]
    if t_funb is not None:
        p2_p += 1.5
        if c_funb is not None:
            sim = 1.0 - abs(c_funb - t_funb) / 28.0
            if sim > 0.0:
                p2_e += sim * 1.5

    t_wgap = t["wgap"]
    c_wgap = c["wgap"]
    if t_wgap is not None:
        p2_p += 2.0
        if c_wgap is not None:
            sim = 1.0 - abs(c_wgap - t_wgap) / 38.0
            if sim > 0.0:
                p2_e += sim * 2.0

    t_dw = t["dw"]
    c_dw = c["dw"]
    if t_dw is not None:
        p2_p += 1.0
        if c_dw is not None:
            sim = 1.0 - abs(c_dw - t_dw) / 35.0
            if sim > 0.0:
                p2_e += sim

    t_frk = t["frk"]
    c_frk = c["frk"]
    if t_frk is not None:
        p2_p += 1.0
        if c_frk is not None:
            if (t_frk <= 3) == (c_frk <= 3):
                p2_e += 1.0 if abs(t_frk - c_frk) <= 2 else 0.75
            else:
                sim = 1.0 - abs(c_frk - t_frk) / 10.0
                if sim > 0.0:
                    p2_e += sim * 0.5

    p2_pct = round((p2_e / p2_p) * 100.0, 1) if p2_p > 0.0 else None

    # --- PILAR 3: No Favorito Últ. 5 en Sede · Res + AH (25%) ---
    p3_p = 0.0
    p3_e = 0.0
    dog_vs_fav_match = False
    dog_last_match = False
    dog_cov_band_match = False

    if t["dn"] > 0:
        t_dvfn = t["dvfn"]
        c_dvfn = c["dvfn"]
        if t_dvfn > 0:
            t_dvfcp = t["dvfcp"]
            c_dvfcp = c["dvfcp"]
            if t_dvfcp is not None:
                p3_p += 3.5
                if c_dvfn > 0 and c_dvfcp is not None:
                    sim = 1.0 - abs(c_dvfcp - t_dvfcp) / 65.0
                    if sim > 0.0:
                        p3_e += sim * 3.5
                    if (t_dvfcp <= 25.0 and c_dvfcp <= 34.0) or (t_dvfcp >= 65.0 and c_dvfcp >= 60.0) or abs(c_dvfcp - t_dvfcp) <= 25.0:
                        dog_vs_fav_match = True
                elif c_dvfn == 0:
                    p3_e += 0.5

            p3_p += 2.0
            t_l2_rate = t["dvfl2"] / t_dvfn
            if c_dvfn > 0:
                c_l2_rate = c["dvfl2"] / c_dvfn
                sim = 1.0 - abs(c_l2_rate - t_l2_rate) / 0.85
                if sim > 0.0:
                    p3_e += sim * 2.0

            t_dvfgd = t["dvfgd"]
            c_dvfgd = c["dvfgd"]
            if t_dvfgd is not None:
                p3_p += 1.5
                if c_dvfgd is not None:
                    sim = 1.0 - abs(c_dvfgd - t_dvfgd) / 3.0
                    if sim > 0.0:
                        p3_e += sim * 1.5

        t_dcp = t["dcp"]
        c_dcp = c["dcp"]
        if t_dcp is not None:
            p3_p += 2.5
            if c_dcp is not None:
                diff_dcp = abs(c_dcp - t_dcp)
                if diff_dcp <= 25.0:
                    dog_cov_band_match = True
                sim = 1.0 - diff_dcp / 55.0
                if sim > 0.0:
                    p3_e += sim * 2.5

        t_dlp = t["dl_p"]
        c_dlp = c["dl_p"]
        if t_dlp is not None:
            p3_p += 1.5
            if c_dlp is not None:
                sim = 1.0 - abs(c_dlp - t_dlp) / 55.0
                if sim > 0.0:
                    p3_e += sim * 1.5

        t_dtp = t["dtp"]
        c_dtp = c["dtp"]
        if t_dtp is not None:
            p3_p += 1.0
            if c_dtp is not None:
                sim = 1.0 - abs(c_dtp - t_dtp) / 55.0
                if sim > 0.0:
                    p3_e += sim

        t_dga = t["dga"]
        c_dga = c["dga"]
        if t_dga is not None:
            p3_p += 1.0
            if c_dga is not None:
                sim = 1.0 - abs(c_dga - t_dga) / 1.8
                if sim > 0.0:
                    p3_e += sim

        if t["dlast"] is not None:
            p3_p += 2.5
            last_pts = 0.0
            if c["dlast"] == t["dlast"]:
                last_pts += 1.0
            if t["dlcv"] is not None and c["dlcv"] == t["dlcv"]:
                last_pts += 1.0
            if t["dlex"] is not None and c["dlex"] is not None and abs(c["dlex"] - t["dlex"]) <= 0.51:
                last_pts += 0.5
            p3_e += last_pts
            if c["dlast"] == t["dlast"] and (t["dlcv"] is None or c["dlcv"] == t["dlcv"]):
                dog_last_match = True

        if t["dsmn"] > 0:
            p3_p += 1.0
            if c["dsmn"] > 0:
                t_sm_r = t["dsmc"] / t["dsmn"]
                c_sm_r = c["dsmc"] / c["dsmn"]
                sim = 1.0 - abs(c_sm_r - t_sm_r)
                if sim > 0.0:
                    p3_e += sim

    p3_pct = round((p3_e / p3_p) * 100.0, 1) if p3_p > 0.0 else None

    # --- PILAR 4: Favorito Últ. 5 en Sede · Res (+ capa opcional AH) (25%) ---
    p4_p = 0.0
    p4_e = 0.0
    fav_l3_form_match = False
    fav_today_band_match = False
    fav_scoreless_match = False
    fav_ah5_band_match = False

    if t["fn"] > 0:
        t_fl3p = t["fl3p"]
        c_fl3p = c["fl3p"]
        if t_fl3p is not None:
            p4_p += 3.5
            if c_fl3p is not None:
                diff_l3 = abs(c_fl3p - t_fl3p)
                sim = 1.0 - diff_l3 / 55.0
                if sim > 0.0:
                    p4_e += sim * 3.5
                # Match de dinámica en los últimos 3 (frío vs caliente)
                if (t_fl3p <= 34.0 and c_fl3p <= 34.0) or (t_fl3p >= 66.0 and c_fl3p >= 66.0) or diff_l3 <= 23.0:
                    fav_l3_form_match = True

        seq_sim = _seq_similarity(t["fseq"], c["fseq"])
        if seq_sim is not None:
            p4_p += 2.0
            p4_e += seq_sim * 2.0

        p4_p += 2.0
        if c["fn"] > 0:
            if t["fnws"] >= 2:
                sim_strk = 1.0 - abs(c["fnws"] - t["fnws"]) / 3.0
            elif t["fws"] >= 2:
                sim_strk = 1.0 - abs(c["fws"] - t["fws"]) / 3.0
            else:
                sim_strk = 1.0 - abs((c["fws"] - c["fnws"]) - (t["fws"] - t["fnws"])) / 4.0
            if sim_strk > 0.0:
                p4_e += sim_strk * 2.0

        p4_p += 2.0
        if c["fn"] > 0:
            t_sl_r = t["fsl"] / t["fn"]
            c_sl_r = c["fsl"] / c["fn"]
            sim_sl = 1.0 - abs(c_sl_r - t_sl_r) / 0.70
            if sim_sl > 0.0:
                p4_e += sim_sl * 1.2
            sim_l3s = 1.0 - abs(c["fl3s"] - t["fl3s"]) / 2.5
            if sim_l3s > 0.0:
                p4_e += sim_l3s * 0.8
            if (t["fl3s"] >= 2 and c["fl3s"] >= 2) or (t["fl3s"] == 0 and c["fl3s"] == 0) or abs(c_sl_r - t_sl_r) <= 0.21:
                fav_scoreless_match = True

        t_ftp = t["ftp"]
        c_ftp = c["ftp"]
        if t_ftp is not None:
            p4_p += 3.0
            if c_ftp is not None:
                diff_ftp = abs(c_ftp - t_ftp)
                if diff_ftp <= 25.0:
                    fav_today_band_match = True
                sim = 1.0 - diff_ftp / 55.0
                if sim > 0.0:
                    p4_e += sim * 3.0

        t_fwp = t["fwp"]
        c_fwp = c["fwp"]
        if t_fwp is not None:
            p4_p += 2.0
            if c_fwp is not None:
                sim = 1.0 - abs(c_fwp - t_fwp) / 55.0
                if sim > 0.0:
                    p4_e += sim * 2.0

        t_fgd = t["fgd"]
        c_fgd = c["fgd"]
        if t_fgd is not None:
            p4_p += 1.5
            if c_fgd is not None:
                sim = 1.0 - abs(c_fgd - t_fgd) / 2.5
                if sim > 0.0:
                    p4_e += sim * 1.5

        # Capa opcional AH de los 5 del Favorito
        t_fcp5 = t["fcp5"]
        c_fcp5 = c["fcp5"]
        if t_fcp5 is not None and c_fcp5 is not None and abs(c_fcp5 - t_fcp5) <= 25.0:
            fav_ah5_band_match = True

        if include_fav_ah:
            if t_fcp5 is not None:
                p4_p += 2.5
                if c_fcp5 is not None:
                    sim = 1.0 - abs(c_fcp5 - t_fcp5) / 55.0
                    if sim > 0.0:
                        p4_e += sim * 2.5
            if t["fl3cn"] > 0:
                p4_p += 1.5
                if c["fl3cn"] > 0:
                    sim = 1.0 - abs((c["fl3c"] / c["fl3cn"]) - (t["fl3c"] / t["fl3cn"]))
                    if sim > 0.0:
                        p4_e += sim * 1.5
            if t["fsmn"] > 0:
                p4_p += 1.0
                if c["fsmn"] > 0:
                    sim = 1.0 - abs((c["fsmc"] / c["fsmn"]) - (t["fsmc"] / t["fsmn"]))
                    if sim > 0.0:
                        p4_e += sim

    p4_pct = round((p4_e / p4_p) * 100.0, 1) if p4_p > 0.0 else None

    # --- PILAR 5: Rivales Comunes (todos) + Col3/Indirectas + AH Similares Ganados (24%) ---
    p5_p = 0.0
    p5_e = 0.0
    r3_edge_match = False
    col3_match = False
    ind_fav_match = False
    sim_ah_fav_match = False
    sim_ah_dog_match = False

    t_r3_n = int(t.get("r3_n") or 0)
    c_r3_n = int(c.get("r3_n") or 0)
    if t_r3_n >= 1:
        t_r3_edge = t.get("r3_edge") or "NONE"
        c_r3_edge = c.get("r3_edge") or "NONE"
        p5_p += 3.0
        if c_r3_n >= 1 and t_r3_edge != "NONE" and c_r3_edge == t_r3_edge:
            p5_e += 3.0
            r3_edge_match = True

        t_fcp = t.get("r3_fcp")
        c_fcp = c.get("r3_fcp")
        if t_fcp is not None:
            p5_p += 1.5
            if c_r3_n >= 1 and c_fcp is not None:
                sim = 1.0 - abs(c_fcp - t_fcp) / 60.0
                if sim > 0.0:
                    p5_e += sim * 1.5

        t_dcp = t.get("r3_dcp")
        c_dcp = c.get("r3_dcp")
        if t_dcp is not None:
            p5_p += 1.0
            if c_r3_n >= 1 and c_dcp is not None:
                sim = 1.0 - abs(c_dcp - t_dcp) / 60.0
                if sim > 0.0:
                    p5_e += sim * 1.0

        t_exg = t.get("r3_exg")
        c_exg = c.get("r3_exg")
        if t_exg is not None:
            p5_p += 1.5
            if c_r3_n >= 1 and c_exg is not None:
                sim = 1.0 - abs(c_exg - t_exg) / 1.0
                if sim > 0.0:
                    p5_e += sim * 1.5

    t_c3_st = t.get("c3_st")
    c_c3_st = c.get("c3_st")
    if t_c3_st is not None:
        p5_p += 2.0
        if c_c3_st == t_c3_st:
            p5_e += 2.0
            col3_match = True
        elif c_c3_st == "IGUALA" or t_c3_st == "IGUALA":
            p5_e += 0.5

        if t.get("c3_tp") is not None:
            p5_p += 0.75
            if c.get("c3_tp") == t.get("c3_tp"):
                p5_e += 0.75
        if t.get("c3_cov") is not None:
            p5_p += 0.75
            if c.get("c3_cov") == t.get("c3_cov"):
                p5_e += 0.75
        if t.get("c3_ah") is not None:
            p5_p += 0.5
            if c.get("c3_ah") is not None and abs(float(c["c3_ah"]) - float(t["c3_ah"])) <= 0.51:
                p5_e += 0.5

    t_if_cv = t.get("if_cv")
    c_if_cv = c.get("if_cv")
    if t_if_cv is not None:
        p5_p += 1.0
        if c_if_cv == t_if_cv:
            p5_e += 1.0
            ind_fav_match = True

    t_fs_cn = int(t.get("fs_cn") or 0)
    c_fs_cn = int(c.get("fs_cn") or 0)
    t_fs_cp = t.get("fs_cp")
    c_fs_cp = c.get("fs_cp")
    if t_fs_cn >= 1 and t_fs_cp is not None:
        p5_p += 2.5
        if c_fs_cn >= 1 and c_fs_cp is not None:
            sim = 1.0 - abs(c_fs_cp - t_fs_cp) / 55.0
            if sim > 0.0:
                p5_e += sim * 2.5
            if (
                abs(c_fs_cp - t_fs_cp) <= 25.0
                or (t_fs_cp >= 60.0 and c_fs_cp >= 60.0)
                or (t_fs_cp <= 35.0 and c_fs_cp <= 35.0)
            ):
                sim_ah_fav_match = True
        t_fs_wp = t.get("fs_wp")
        c_fs_wp = c.get("fs_wp")
        if t_fs_wp is not None:
            p5_p += 1.0
            if c_fs_wp is not None:
                sim = 1.0 - abs(c_fs_wp - t_fs_wp) / 55.0
                if sim > 0.0:
                    p5_e += sim * 1.0

    t_ds_cn = int(t.get("ds_cn") or 0)
    c_ds_cn = int(c.get("ds_cn") or 0)
    t_ds_cp = t.get("ds_cp")
    c_ds_cp = c.get("ds_cp")
    if t_ds_cn >= 1 and t_ds_cp is not None:
        p5_p += 1.5
        if c_ds_cn >= 1 and c_ds_cp is not None:
            sim = 1.0 - abs(c_ds_cp - t_ds_cp) / 55.0
            if sim > 0.0:
                p5_e += sim * 1.5
            if (
                abs(c_ds_cp - t_ds_cp) <= 25.0
                or (t_ds_cp <= 35.0 and c_ds_cp <= 35.0)
                or (t_ds_cp >= 60.0 and c_ds_cp >= 60.0)
            ):
                sim_ah_dog_match = True

    t_sim_gap = t.get("sim_gap")
    c_sim_gap = c.get("sim_gap")
    if t_sim_gap is not None:
        p5_p += 1.0
        if c_sim_gap is not None:
            sim = 1.0 - abs(c_sim_gap - t_sim_gap) / 75.0
            if sim > 0.0:
                p5_e += sim * 1.0

    p5_pct = round((p5_e / p5_p) * 100.0, 1) if p5_p > 0.0 else None

    # Combinación ponderada de los 5 pilares (20 + 20 + 18 + 18 + 24 = 100)
    tot_w = 0.0
    weighted = 0.0
    for pct, w in ((p1_pct, 20.0), (p2_pct, 20.0), (p3_pct, 18.0), (p4_pct, 18.0), (p5_pct, 24.0)):
        if pct is not None:
            tot_w += w
            weighted += (pct / 100.0) * w
    similarity_pct = round((weighted / tot_w) * 100.0, 1) if tot_w > 0.0 else 0.0
    if not same_side:
        similarity_pct = max(0.0, round(similarity_pct - 2.0, 1))

    step25_match = bool(step_fav <= 1 and not role_flip)
    step50_match = bool(step_fav <= 2 and not role_flip)
    ah_step_band = (
        "EXACTO" if step_fav == 0 else
        ("±0.25" if step_fav == 1 else
         ("±0.50" if step_fav == 2 else
          ("±0.75" if step_fav == 3 else "LEJANO")))
    )
    ultra_clon = bool(
        similarity_pct >= 76.0
        and (fav_win_15_match or t_fw is None)
        and (step50_match or t_pf_ex is None)
        and (r3_edge_match if t_r3_n >= 1 else True)
        and ((sim_ah_fav_match or sim_ah_dog_match) if (t_fs_cn >= 1 or t_ds_cn >= 1) else True)
    )

    fav_v5_wins_match = bool(
        (t.get("fn") or 0) >= 3
        and (c.get("fn") or 0) >= 3
        and c.get("fw5") == t.get("fw5")
    )
    fav_v5_wins_near_match = bool(
        (t.get("fn") or 0) >= 3
        and (c.get("fn") or 0) >= 3
        and abs(int(c.get("fw5") or 0) - int(t.get("fw5") or 0)) <= 1
    )
    dog_v5_wins_match = bool(
        (t.get("dn") or 0) >= 3
        and (c.get("dn") or 0) >= 3
        and c.get("dw5") == t.get("dw5")
    )

    t_saf = _same_ah_rate(t, "fsmn", "fsmc", "fs_smn", "fs_smc")
    c_saf = _same_ah_rate(c, "fsmn", "fsmc", "fs_smn", "fs_smc")
    same_ah_fav_match = bool(
        t_saf is not None
        and c_saf is not None
        and ((t_saf >= 0.5 and c_saf >= 0.5) or (t_saf < 0.5 and c_saf < 0.5))
    )

    t_sad = _same_ah_rate(t, "dsmn", "dsmc", "ds_smn", "ds_smc")
    c_sad = _same_ah_rate(c, "dsmn", "dsmc", "ds_smn", "ds_smc")
    same_ah_dog_match = bool(
        t_sad is not None
        and c_sad is not None
        and ((t_sad >= 0.5 and c_sad >= 0.5) or (t_sad < 0.5 and c_sad < 0.5))
    )

    t_jdir = _jump_dir(t.get("pf_mv"))
    c_jdir = _jump_dir(c.get("pf_mv"))
    ah_jump_dir_match = bool(t_jdir is not None and c_jdir == t_jdir)

    ou_same_match = bool(
        t.get("ou") is not None
        and c.get("ou") is not None
        and abs(float(c["ou"]) - float(t["ou"])) <= 0.26
    )

    fav_win2_match = bool(
        (t.get("fn") or 0) >= 3
        and (c.get("fn") or 0) >= 3
        and (
            ((t.get("fw2") or 0) >= 2 and (c.get("fw2") or 0) >= 2)
            or ((t.get("fw2") or 0) <= 1 and (c.get("fw2") or 0) <= 1)
        )
    )
    dog_loss2_match = bool(
        (t.get("dn") or 0) >= 3
        and (c.get("dn") or 0) >= 3
        and (
            ((t.get("dl2") or 0) >= 2 and (c.get("dl2") or 0) >= 2)
            or ((t.get("dl2") or 0) == (c.get("dl2") or 0))
        )
    )

    return {
        "similarity_pct": similarity_pct,
        "pillars": {
            "ah_prev_pct": p1_pct,
            "win_pct": p2_pct,
            "dog5_pct": p3_pct,
            "fav5_pct": p4_pct,
            "cruces_pct": p5_pct,
        },
        "ah_step_band": ah_step_band,
        "step_fav": step_fav,
        "pf_ah_diff": pf_ah_diff,
        "fav_win_diff": fav_win_diff,
        "exact_ah": is_exact_ah,
        "same_side": same_side,
        "flags": {
            "FAV_WIN_10": fav_win_10_match,
            "FAV_WIN_15": fav_win_15_match,
            "PREV_FAV_COV": prev_fav_cov_match,
            "PREV_FAV_STEP25": step25_match,
            "PREV_FAV_STEP50": step50_match,
            "PREV_FAV_WDL": prev_fav_wdl_match,
            "DOG_VS_FAV": dog_vs_fav_match,
            "DOG_LAST_MATCH": dog_last_match,
            "DOG_COV_BAND": dog_cov_band_match,
            "FAV_L3_FORM": fav_l3_form_match,
            "FAV_TODAY_BAND": fav_today_band_match,
            "FAV_SCORELESS": fav_scoreless_match,
            "FAV_AH5_BAND": fav_ah5_band_match,
            "R3_EDGE": r3_edge_match,
            "COL3_MATCH": col3_match,
            "IND_FAV": ind_fav_match,
            "SIM_AH_FAV": sim_ah_fav_match,
            "SIM_AH_DOG": sim_ah_dog_match,
            "FAV_V5_WINS": fav_v5_wins_match,
            "FAV_V5_WINS_NEAR": fav_v5_wins_near_match,
            "DOG_V5_WINS": dog_v5_wins_match,
            "SAME_AH_FAV": same_ah_fav_match,
            "SAME_AH_DOG": same_ah_dog_match,
            "AH_JUMP_DIR": ah_jump_dir_match,
            "OU_SAME": ou_same_match,
            "FAV_WIN2_5": fav_win2_match,
            "DOG_LOSS2_5": dog_loss2_match,
            "ULTRA_CLON": ultra_clon,
            "SIM75": similarity_pct >= 75.0,
        },
    }


def _aggregate_stats(rows: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    n = hw = dr = aw = fw = fd = fl = fc = dc = fc_n = ov = un = ou_n = goals = 0
    for r in rows:
        n += 1
        wdl = r.get("wdl")
        if wdl == "1":
            hw += 1
        elif wdl == "X":
            dr += 1
        elif wdl == "2":
            aw += 1

        fw_res = r.get("fw_res")
        if fw_res == "W":
            fw += 1
        elif fw_res == "D":
            fd += 1
        elif fw_res == "L":
            fl += 1

        fcov = r.get("fcov")
        if fcov in ("COVER", "HALF_WIN"):
            fc += 1
            fc_n += 1
        elif fcov in ("NO_COVER", "HALF_LOSS"):
            dc += 1
            fc_n += 1

        ou_r = r.get("ou_r")
        if ou_r == "OVER":
            ov += 1
            ou_n += 1
        elif ou_r == "UNDER":
            un += 1
            ou_n += 1
        goals += int((r.get("hg") or 0) + (r.get("ag") or 0))

    if n == 0:
        return {
            "n": 0,
            "home_win_pct": 0.0, "draw_pct": 0.0, "away_win_pct": 0.0,
            "fav_win_pct": 0.0, "fav_draw_pct": 0.0, "dog_win_pct": 0.0,
            "fav_cov_n": 0, "dog_cov_n": 0, "fav_decided_n": 0,
            "fav_cover_pct": 0.0, "dog_cover_pct": 0.0,
            "over_pct": 0.0, "under_pct": 0.0, "avg_goals": 0.0,
        }

    return {
        "n": n,
        "home_win_pct": round(hw / n * 100.0, 1),
        "draw_pct": round(dr / n * 100.0, 1),
        "away_win_pct": round(aw / n * 100.0, 1),
        "fav_win_pct": round(fw / n * 100.0, 1),
        "fav_draw_pct": round(fd / n * 100.0, 1),
        "dog_win_pct": round(fl / n * 100.0, 1),
        "fav_cov_n": fc,
        "dog_cov_n": dc,
        "fav_decided_n": fc_n,
        "fav_cover_pct": round(fc / fc_n * 100.0, 1) if fc_n > 0 else 0.0,
        "dog_cover_pct": round(dc / fc_n * 100.0, 1) if fc_n > 0 else 0.0,
        "over_pct": round(ov / ou_n * 100.0, 1) if ou_n > 0 else 0.0,
        "under_pct": round(un / ou_n * 100.0, 1) if ou_n > 0 else 0.0,
        "avg_goals": round(goals / n, 2),
    }


def _select_candidate_pool(
    target_ah: float,
    target_abs_ah: float,
    *,
    exact_ah_only: bool,
    mirror_role: bool,
) -> List[Tuple[bool, bool, Dict[str, Any]]]:
    """Recoge el pool O(1) desde RAM según AH exacto/±0.25 y Misma Sede/Espejo por Rol."""
    out: List[Tuple[bool, bool, Dict[str, Any]]] = []
    seen: Set[str] = set()

    def _add_list(items: Sequence[Dict[str, Any]], is_exact: bool, same_side: bool) -> None:
        for c in items:
            cid = c["id"]
            if cid and cid not in seen:
                seen.add(cid)
                out.append((is_exact, same_side, c))

    with _PV3_LOCK:
        # 1) Exacto misma sede
        _add_list(_PV3_BY_EXACT_AH.get(target_ah, ()), True, True)

        # 2) Exacto espejo (otro signo del mismo abs_ah)
        if mirror_role and target_abs_ah > 0.01:
            _add_list(_PV3_BY_EXACT_AH.get(-target_ah, ()), True, False)

        # 3) ±0.25 si exact_ah_only es False
        if not exact_ah_only:
            for delta in (-0.25, 0.25):
                near_ah = _round_q(target_ah + delta)
                if near_ah is None:
                    continue
                # No cruzar a AH 0 ni al bando contrario al ampliar ±0.25
                if target_ah > 0.01 and near_ah <= 0.01:
                    continue
                if target_ah < -0.01 and near_ah >= -0.01:
                    continue
                _add_list(_PV3_BY_EXACT_AH.get(near_ah, ()), False, True)
                if mirror_role and abs(near_ah) > 0.01:
                    _add_list(_PV3_BY_EXACT_AH.get(-near_ah, ()), False, False)

    return out


def search_pattern_v3(
    target_match: Dict[str, Any],
    top_n: int = 120,
    exact_ah_only: bool = True,
    mirror_role: bool = False,
    include_fav_ah: bool = False,
    strict_mode: bool = False,
    active_filters: Optional[Sequence[str]] = None,
    fav_v5_wins: Optional[int] = None,
    dog_v5_wins: Optional[int] = None,
) -> Dict[str, Any]:
    """Busca clones ultra-rápidos de máxima similitud (5 Pilares enfocados al Favorito)."""
    t0 = time.perf_counter()
    target_sig = extract_pv3_signature(target_match, include_samples=True)
    if target_sig is None:
        return {
            "status": "error",
            "error": "El partido actual no tiene línea de hándicap asiático válida para Patrón 3.0.",
        }

    target_id = str(target_sig["id"] or "").strip()
    target_ah = float(target_sig["ah"])
    target_abs_ah = float(target_sig["aah"])
    req_filters = [f for f in (active_filters or ()) if f in VALID_SERVER_FILTERS]

    def _norm_wins_opt(val: Optional[int]) -> Optional[int]:
        if val is None or isinstance(val, bool):
            return None
        try:
            iv = int(val)
        except (TypeError, ValueError):
            return None
        return iv if 0 <= iv <= 5 else None

    fav_v5_wins_val = _norm_wins_opt(fav_v5_wins)
    dog_v5_wins_val = _norm_wins_opt(dog_v5_wins)

    needed = _needed_ahs(
        target_ah,
        target_abs_ah,
        exact_ah_only=exact_ah_only,
        mirror_role=mirror_role,
    )
    total_indexed = _ensure_ahs_in_ram(needed)

    pool = _select_candidate_pool(
        target_ah,
        target_abs_ah,
        exact_ah_only=exact_ah_only,
        mirror_role=mirror_role,
    )

    scored_all: List[Tuple[Tuple[int, int, int, float, str], Dict[str, Any], Dict[str, Any]]] = []
    pool_filter_counts: Dict[str, int] = {k: 0 for k in VALID_SERVER_FILTERS}

    for is_exact, same_side, cand in pool:
        if cand["id"] == target_id:
            continue
        sc_info = _score_candidate_v5(
            target_sig,
            cand,
            is_exact_ah=is_exact,
            same_side=same_side,
            include_fav_ah=include_fav_ah,
        )
        flags = sc_info["flags"]
        for fk, fv in flags.items():
            if fv:
                pool_filter_counts[fk] += 1

        if req_filters and not all(flags.get(fk, False) for fk in req_filters):
            continue
        if fav_v5_wins_val is not None and ((cand.get("fn") or 0) < 3 or cand.get("fw5") != fav_v5_wins_val):
            continue
        if dog_v5_wins_val is not None and ((cand.get("dn") or 0) < 3 or cand.get("dw5") != dog_v5_wins_val):
            continue

        cruces_hits = (
            int(flags["R3_EDGE"])
            + int(flags["COL3_MATCH"])
            + int(flags["SIM_AH_FAV"])
            + int(flags["SIM_AH_DOG"])
        )
        sort_key = (
            1 if is_exact else 0,
            1 if same_side else 0,
            1 if flags["ULTRA_CLON"] else 0,
            round(float(sc_info["similarity_pct"]) + cruces_hits * 1.5, 2),
            str(cand.get("dt") or ""),
        )
        scored_all.append((sort_key, cand, sc_info))

    # Modo Acotado MAX: exige coincidencia simultánea en todos los ejes disponibles
    if strict_mode and scored_all:
        def _passes_base_strict(sc_info: Dict[str, Any]) -> bool:
            fl = sc_info["flags"]
            if float(sc_info["similarity_pct"]) < 68.0:
                return False
            if target_sig.get("fw") is not None and not fl["FAV_WIN_15"]:
                return False
            if target_sig.get("pf_ex") is not None and not fl["PREV_FAV_STEP50"]:
                return False
            if (target_sig.get("r3_n") or 0) >= 1 and target_sig.get("r3_edge") in ("FAV", "DOG") and not fl["R3_EDGE"]:
                return False
            if (target_sig.get("fs_cn") or 0) >= 2 and not fl["SIM_AH_FAV"]:
                return False
            return True

        strict_core = [item for item in scored_all if _passes_base_strict(item[2])]
        if strict_core:
            if target_sig.get("c3_st") is not None:
                with_col3 = [item for item in strict_core if item[2]["flags"]["COL3_MATCH"]]
                scored = with_col3 if len(with_col3) >= 5 else strict_core
            else:
                scored = strict_core
        else:
            scored = [item for item in scored_all if float(item[2]["similarity_pct"]) >= 68.0] or scored_all
    else:
        scored = scored_all

    matched_pool_sigs: List[Dict[str, Any]] = [cand for _, cand, _ in scored]
    scored.sort(key=lambda item: item[0], reverse=True)
    limit = max(20, min(int(top_n), 200))
    top_slice = scored[:limit]

    top_ids = [cand["id"] for _, cand, _ in top_slice]
    cards_map = _fetch_cards_cached(top_ids)

    target_card = ps2.build_explorer_card(target_match)
    if target_card is None:
        target_card = ps2._enrich_card_ou({
            "match_id": target_id,
            "candidate": {
                "date": target_sig.get("dt", ""),
                "league": target_sig.get("lg", ""),
                "home": target_sig.get("hm", ""),
                "away": target_sig.get("aw", ""),
                "score": target_sig.get("sc") or "?:?",
                "ah_real": target_ah,
                "ou_line": target_sig.get("ou"),
            },
            "prev_home": target_match.get("last_home_match"),
            "prev_away": target_match.get("last_away_match"),
            "h2h_stadium": target_match.get("h2h_stadium"),
            "h2h_general": target_match.get("h2h_general"),
            "h2h_col3": target_match.get("h2h_col3"),
            "ind_local": (target_match.get("comparativas_indirectas") or {}).get("left"),
            "ind_visitante": (target_match.get("comparativas_indirectas") or {}).get("right"),
            "home_standings": target_match.get("home_standings"),
            "away_standings": target_match.get("away_standings"),
        }, target_payload=target_match)
    target_pc = ps2._build_pre_match_context_from_payload(target_match, target_id)

    explorer_results: List[Dict[str, Any]] = []
    hydrated_sigs: List[Dict[str, Any]] = []
    for _, cand, sc_info in top_slice:
        cid = cand["id"]
        card = cards_map.get(cid)
        if not card:
            continue
        card_out = dict(card)
        card_out["_pv3"] = {
            **sc_info,
            "sig": cand,
            "ah": cand["ah"],
            "aah": cand["aah"],
            "ou": cand["ou"],
            "fs": cand["fs"],
            "wdl": cand["wdl"],
            "fw_res": cand["fw_res"],
            "fav_cover": cand["fcov"],
            "ou_res": cand["ou_r"],
            "hg": cand["hg"],
            "ag": cand["ag"],
        }
        explorer_results.append(card_out)
        hydrated_sigs.append(cand)

    pool_stats = _aggregate_stats(matched_pool_sigs)
    visible_stats = _aggregate_stats(hydrated_sigs)
    top30_stats = _aggregate_stats(hydrated_sigs[:30])

    verdict_signal = "NEUTRO"
    if top30_stats["n"] >= 5:
        if top30_stats["fav_cover_pct"] >= 60.0:
            verdict_signal = "FAVORITO CUBRE"
        elif top30_stats["dog_cover_pct"] >= 60.0:
            verdict_signal = "NO FAVORITO CUBRE"

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    return {
        "status": "success",
        "schema_version": PV3_SCHEMA_VERSION,
        "elapsed_ms": elapsed_ms,
        "index_count": total_indexed,
        "pool_size": len(pool),
        "matched_pool_size": len(matched_pool_sigs),
        "options": {
            "exact_ah_only": exact_ah_only,
            "mirror_role": mirror_role,
            "include_fav_ah": include_fav_ah,
            "strict_mode": strict_mode,
            "fav_v5_wins": fav_v5_wins_val,
            "dog_v5_wins": dog_v5_wins_val,
            "active_filters": req_filters,
        },
        "pool_filter_counts": pool_filter_counts,
        "target_signature": target_sig,
        "target_explorer_card": target_card,
        "target_pre_match_context": target_pc,
        "stats_pool": pool_stats,
        "stats_all": visible_stats,
        "stats_top30": top30_stats,
        "verdict_signal": verdict_signal,
        "explorer_results": explorer_results,
    }
