# -*- coding: utf-8 -*-
"""
Motor cuantitativo y comparativo para la vista dedicada de Triangulación Automática Avanzada
(`/triangulacion/<match_id>` y `/api/triangulacion/<match_id>`).

Calcula en un solo paso paralelo:
- Historiales actualizados "Al día" (con fecha de corte en hoy / partido actual) y foto histórica.
- Capas duales simultáneas: Capa A (Últimos 10 totales) y Capa B (Local / Visitante).
- Control de muestra baja (n < 3 en <= 6 meses) y soporte para ampliar ventana.
- Todas las triangulaciones expandidas:
  1. Rivales Comunes Directos (Regla de 3)
  2. Espejo del Local (Prev Home Rival vs Visitante Actual, Col3)
  3. Espejo del Visitante (Prev Away Rival vs Local Actual, Col3)
  4. H2H Directo (Mismo estadio y Estadio diferente) con salto de líneas
- Motor de Veredicto Automático para Hándicap y Goles O/U con detección de Ancla Inflada,
  Doble Confirmación / Divergencia, Outlier filtrado, Veto Under y Portería Local Probable.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
import logging
import math
import re
import statistics
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from src.modules import ficha_completa
from src.modules import pattern_search_v2 as ps2
from src.modules import precache_fast_store, sql_store
from src.modules import team_recent_history as trh


LOGGER = logging.getLogger(__name__)

_BUNDLE_CACHE_LOCK = threading.Lock()
_BUNDLE_CACHE: Dict[Tuple[str, bool, bool], Dict[str, Any]] = {}
_BUNDLE_CACHE_TTL_SEC = 600  # 10 minutos para alternar filtros en < 15 ms


# ---------------------------------------------------------------------------
# Utilidades de parseo y formato
# ---------------------------------------------------------------------------

def _safe_str(val: Any, default: str = "") -> str:
    if val is None:
        return default
    txt = str(val).strip()
    return txt if txt else default


def _clean_id(val: Any) -> str:
    return re.sub(r"\D", "", str(val or ""))


def _parse_date_obj(raw: Any) -> Optional[date]:
    s = _safe_str(raw)
    if not s:
        return None
    s_date = s.split(" ")[0].strip()
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d", "%d-%m-%y", "%d/%m/%y"):
        try:
            return datetime.strptime(s_date, fmt).date()
        except ValueError:
            continue
    # Formato MM-DD o DD-MM sin año: intentar inferir con año actual
    m = re.match(r"^(\d{1,2})[-/](\d{1,2})$", s_date)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
        cur_year = datetime.now().year
        # En NowGoal muchas fechas cortas vienen DD-MM o MM-DD; probamos DD/MM y luego MM/DD
        for day, month in ((a, b), (b, a)):
            if 1 <= month <= 12 and 1 <= day <= 31:
                try:
                    cand = date(cur_year, month, day)
                    if (cand - datetime.now().date()).days > 180:
                        cand = date(cur_year - 1, month, day)
                    return cand
                except ValueError:
                    continue
    m_full = re.search(r"(\d{4})[-/](\d{1,2})[-/](\d{1,2})", s)
    if m_full:
        try:
            return date(int(m_full.group(1)), int(m_full.group(2)), int(m_full.group(3)))
        except ValueError:
            return None
    m_rev = re.search(r"(\d{1,2})[-/](\d{1,2})[-/](\d{4})", s)
    if m_rev:
        try:
            return date(int(m_rev.group(3)), int(m_rev.group(2)), int(m_rev.group(1)))
        except ValueError:
            return None
    return None


def _short_date(raw: Any, parsed: Optional[date] = None) -> str:
    if parsed is not None:
        return f"{parsed.day:02d}/{parsed.month:02d}/{str(parsed.year)[2:]}"
    s = _safe_str(raw)
    if not s:
        return "-"
    return s[:10]


def _fmt_signed(val: Optional[float], decimals: int = 2, suffix: str = "") -> str:
    if val is None or (isinstance(val, float) and (math.isnan(val) or math.isinf(val))):
        return "-"
    sign = "+" if val > 0 else ""
    fmt = f"{{:.{decimals}f}}".format(val)
    if decimals == 2:
        # Mantener estilo compacto en líneas AH/O/U o 2 decimales en márgenes
        pass
    return f"{sign}{fmt}{suffix}"


def _fmt_line(val: Optional[float]) -> str:
    if val is None:
        return "-"
    return ps2._format_ah(val)


def _collapse_ou_valid(raw: Any) -> Tuple[str, Optional[float]]:
    if raw in (None, "", "-", "N/A", "?", "null"):
        return "-", None
    ou_num = ps2._parse_ou(raw)
    if ou_num is None or ou_num <= 0 or ou_num > 15:
        return "-", None
    return ps2._format_ah(ou_num), round(ou_num, 2)


def _eval_ou(hg: Optional[int], ag: Optional[int], ou_num: Optional[float]) -> str:
    if hg is None or ag is None or ou_num is None:
        return "SIN_DATO"
    diff = (hg + ag) - ou_num
    if diff > 1e-6:
        return "OVER"
    if diff < -1e-6:
        return "UNDER"
    return "PUSH"


def _eval_ah_for_exig(gf: Optional[int], ga: Optional[int], team_exig: Optional[float]) -> Dict[str, Any]:
    if gf is None or ga is None or team_exig is None:
        return {"code": "SIN_DATO", "short": "-", "covered": None, "residual": None}
    code, _ = ps2._eval_split_net(gf - ga, team_exig)
    residual = round((gf - ga) - team_exig, 2)
    collapsed = ps2._collapse_cover_3(code) or "SIN_DATO"
    short_map = {
        "COVER": "✓",
        "HALF_WIN": "½✓",
        "PUSH": "=",
        "HALF_LOSS": "½✕",
        "NO_COVER": "✕",
    }
    covered: Optional[bool] = None
    if collapsed == "COVER":
        covered = True
    elif collapsed == "NO_COVER":
        covered = False
    return {
        "code": code,
        "collapsed": collapsed,
        "short": short_map.get(code, "-"),
        "covered": covered,
        "residual": residual,
    }


# ---------------------------------------------------------------------------
# Normalización de partidos (desde team_recent_history o ficha_completa)
# ---------------------------------------------------------------------------

def _normalize_history_row(
    raw: Dict[str, Any],
    team_name: str,
    cutoff_date: date,
    target_match_id: str,
    target_league_id: str = "",
    target_league_name: str = "",
) -> Optional[Dict[str, Any]]:
    if not isinstance(raw, dict):
        return None
    mid = _clean_id(raw.get("match_id") or raw.get("matchIndex") or raw.get("id"))
    if target_match_id and mid and mid == target_match_id:
        return None

    raw_date = _safe_str(raw.get("date") or raw.get("date_raw") or raw.get("match_date") or raw.get("date_txt") or raw.get("match_time"))
    parsed_date = _parse_date_obj(raw_date)
    # Excluir partidos futuros posteriores a la fecha de corte cuando estamos en snapshot
    if parsed_date is not None and parsed_date > cutoff_date:
        return None

    home_team = _safe_str(raw.get("home_team") or raw.get("home"))
    away_team = _safe_str(raw.get("away_team") or raw.get("away"))
    venue = _safe_str(raw.get("venue")).lower()
    is_home: Optional[bool] = None
    if venue == "home":
        is_home = True
    elif venue == "away":
        is_home = False
    elif raw.get("is_home") is not None:
        is_home = bool(raw.get("is_home"))
    elif home_team and ps2._same_team(home_team, team_name):
        is_home = True
    elif away_team and ps2._same_team(away_team, team_name):
        is_home = False

    if is_home is None:
        return None
    venue = "home" if is_home else "away"

    rival = _safe_str(raw.get("rival") or (away_team if is_home else home_team))
    if not home_team:
        home_team = team_name if is_home else rival
    if not away_team:
        away_team = rival if is_home else team_name

    score_str = _safe_str(raw.get("score") or raw.get("res") or raw.get("score_raw") or raw.get("result"), "-").replace("-", ":")
    score_tuple = ps2._parse_score(score_str)
    if not score_tuple:
        return None
    hg, ag = score_tuple
    gf = hg if is_home else ag
    ga = ag if is_home else hg
    total_goals = hg + ag

    if gf > ga:
        wdl, res_letter = "W", "G"
    elif gf < ga:
        wdl, res_letter = "L", "P"
    else:
        wdl, res_letter = "D", "E"

    raw_ah = next((raw[key] for key in ("ah", "ahLine", "ah_line", "ahLine_raw")
                   if raw.get(key) not in (None, "", "-", "N/A", "?")), None)
    ah_num = ps2._parse_ah(raw_ah)
    ah_str = _fmt_line(ah_num) if ah_num is not None else _safe_str(raw_ah, "-")

    # Exigencia desde la perspectiva del equipo analizado:
    # ah > 0 en NowGoal => local da ventaja (+ah), visitante recibe ventaja (-ah).
    team_exig: Optional[float] = None
    if raw.get("team_ah") is not None:
        try:
            team_exig = round(float(raw["team_ah"]), 2)
        except (TypeError, ValueError):
            team_exig = None
    if team_exig is None and ah_num is not None:
        team_exig = round(ah_num if is_home else -ah_num, 2)

    ah_eval = _eval_ah_for_exig(gf, ga, team_exig)

    raw_ou = (
        raw.get("ou")
        or raw.get("ou_line")
        or raw.get("ouLine")
        or raw.get("goals_line")
        or raw.get("over_under")
    )
    ou_str, ou_num = _collapse_ou_valid(raw_ou)
    ou_res = _eval_ou(hg, ag, ou_num)

    row_lid = _safe_str(raw.get("league_id") or raw.get("league_id_hist") or raw.get("leagueId"))
    row_lname = _safe_str(raw.get("league_name") or raw.get("league"))
    if target_league_id and row_lid:
        same_league = (row_lid == target_league_id) or (_clean_id(row_lid) != "" and _clean_id(row_lid) == _clean_id(target_league_id))
    elif target_league_name and row_lname:
        same_league = ps2._norm_team(row_lname) == ps2._norm_team(target_league_name)
    elif raw.get("same_league") is not None:
        same_league = bool(raw.get("same_league"))
    else:
        same_league = True  # Sin metadatos de liga, no descartamos filas válidas

    days_ago: Optional[int] = None
    if parsed_date is not None:
        days_ago = max(0, (cutoff_date - parsed_date).days)

    sort_key = parsed_date.isoformat() if parsed_date else _safe_str(raw_date)

    return {
        "match_id": mid,
        "date": raw_date or (parsed_date.isoformat() if parsed_date else "-"),
        "short_date": _short_date(raw_date, parsed_date),
        "date_iso": parsed_date.isoformat() if parsed_date else "",
        "days_ago": days_ago,
        "league_id": row_lid,
        "league_name": row_lname,
        "same_league": same_league,
        "venue": venue,
        "is_home": is_home,
        "home_team": home_team,
        "away_team": away_team,
        "rival": rival or "-",
        "rival_id": _clean_id(raw.get("rival_id") or (raw.get("away_id") if is_home else raw.get("home_id"))),
        "rival_norm": ps2._norm_team(rival),
        "score": f"{hg}:{ag}",
        "hg": hg,
        "ag": ag,
        "gf": gf,
        "ga": ga,
        "total_goals": total_goals,
        "wdl": wdl,
        "res_letter": res_letter,
        "ah": ah_str,
        "ah_num": round(ah_num, 2) if ah_num is not None else None,
        "team_exig": team_exig,
        "ah_eval": ah_eval,
        "ou": ou_str,
        "ou_num": ou_num,
        "ou_res": ou_res,
        "_sort_key": sort_key,
    }


def _dedup_and_sort_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    seen_mids: set = set()
    seen_keys: set = set()
    cleaned: List[Dict[str, Any]] = []
    for r in rows:
        mid = r.get("match_id")
        if mid and mid in seen_mids:
            continue
        k = (r.get("date_iso") or r.get("date"), ps2._norm_team(r.get("home_team")), ps2._norm_team(r.get("away_team")), r.get("score"))
        if k in seen_keys:
            continue
        if mid:
            seen_mids.add(mid)
        seen_keys.add(k)
        cleaned.append(r)
    cleaned.sort(key=lambda x: x.get("_sort_key") or "", reverse=True)
    return cleaned


def _fetch_team_bundle_live(
    team_name: str,
    team_id: str,
    league_id: str,
    parent_match_id: str,
    opponent_name: str,
    fallback_rows: List[Dict[str, Any]],
    al_dia: bool,
    force_refresh: bool,
    cutoff_date: date,
    target_league_name: str,
    team_match_id: str = "",
) -> Tuple[List[Dict[str, Any]], bool]:
    """Obtiene historial normalizado vía live Al día con fallback a ficha_completa."""
    raw_list: List[Dict[str, Any]] = []
    used_live = False

    if al_dia and team_name:
        try:
            res = trh.get_team_recent_history(
                team_name=team_name,
                match_id=team_match_id or None,
                parent_match_id=parent_match_id or None,
                league_id=league_id or None,
                team_id=team_id or None,
                force_refresh=force_refresh,
                force_live=True,
                opponent_name=opponent_name or None,
            )
            if isinstance(res, dict) and res.get("status") == "success" and res.get("matches"):
                raw_list = list(res["matches"])
                used_live = bool(res.get("is_live", True))
        except Exception as exc:
            LOGGER.warning("triangulacion: live history falló para %s: %s", team_name, exc)

    if not raw_list and fallback_rows:
        raw_list = list(fallback_rows)

    normalized: List[Dict[str, Any]] = []
    for item in raw_list:
        nrow = _normalize_history_row(
            item,
            team_name=team_name,
            cutoff_date=cutoff_date,
            target_match_id=parent_match_id,
            target_league_id=league_id,
            target_league_name=target_league_name,
        )
        if nrow is not None:
            normalized.append(nrow)

    return _dedup_and_sort_rows(normalized), used_live


def _enrich_missing_ou_in_rows(all_lists: List[List[Dict[str, Any]]], max_live: int = 16) -> None:
    """Enriquece en un único lote las líneas O/U faltantes en partidos recientes relevantes."""
    missing_ids: List[str] = []
    seen = set()
    for lst in all_lists:
        for r in lst[:15]:
            mid = r.get("match_id")
            if mid and r.get("ou_num") is None and mid not in seen:
                seen.add(mid)
                missing_ids.append(mid)
    if not missing_ids:
        return
    try:
        res = trh.resolve_ou_lines_batch(missing_ids[:24], max_live=max_live)
        ou_map = res.get("ou_lines") if isinstance(res, dict) else None
        if not isinstance(ou_map, dict) or not ou_map:
            return
        for lst in all_lists:
            for r in lst:
                mid = r.get("match_id")
                if mid and r.get("ou_num") is None and mid in ou_map:
                    ou_str, ou_num = _collapse_ou_valid(ou_map[mid])
                    if ou_num is not None:
                        r["ou"] = ou_str
                        r["ou_num"] = ou_num
                        r["ou_res"] = _eval_ou(r.get("hg"), r.get("ag"), ou_num)
    except Exception as exc:
        LOGGER.debug("triangulacion: fallo enriqueciendo O/U batch: %s", exc)


# ---------------------------------------------------------------------------
# Obtención y caché del bundle bruto
# ---------------------------------------------------------------------------

def _pick_mirror_rival_info(
    side: str,
    working_target: Dict[str, Any],
    ficha_payload: Dict[str, Any],
    team_rows: List[Dict[str, Any]],
    team_name: str,
) -> Dict[str, Any]:
    """Identifica al rival espejo del último partido relevante en Casa (Local) o Fuera (Visitante)."""
    raw_key = "last_home_match" if side == "home" else "last_away_match"
    card_key = "prev_home" if side == "home" else "prev_away"
    venue_filter = "home" if side == "home" else "away"

    # Prioridad 1: si ya tenemos historiales frescos al día en esa condición, usar el más reciente con rival válido
    venue_rows = [r for r in team_rows if r.get("venue") == venue_filter]
    chosen_row = venue_rows[0] if venue_rows else (team_rows[0] if team_rows else None)

    card = ficha_payload.get("row0") if isinstance(ficha_payload.get("row0"), dict) else {}
    card_prev = card.get(card_key) if isinstance(card.get(card_key), dict) else {}
    raw_prev = working_target.get(raw_key) if isinstance(working_target.get(raw_key), dict) else {}

    # Si chosen_row existe y además coincide o es más reciente que card_prev, usamos su información
    rival_name = ""
    rival_id = ""
    score = "-"
    ah_str = "-"
    ah_num: Optional[float] = None
    ou_str = "-"
    match_date = "-"
    match_id = ""
    covered_ah: Optional[bool] = None
    cover_code = "SIN_DATO"
    home_team = ""
    away_team = ""
    team_exig: Optional[float] = None
    ou_num: Optional[float] = None
    ou_res = "SIN_DATO"
    venue = venue_filter
    league_id = ""

    if chosen_row is not None:
        rival_name = chosen_row.get("rival", "")
        rival_id = _clean_id(chosen_row.get("rival_id"))
        score = chosen_row.get("score", "-")
        team_exig = chosen_row.get("team_exig")
        ou_num = chosen_row.get("ou_num")
        ou_res = chosen_row.get("ou_res", "SIN_DATO")
        venue = chosen_row.get("venue", venue_filter)
        league_id = chosen_row.get("league_id", "")
        ah_str = chosen_row.get("ah", "-")
        ah_num = chosen_row.get("ah_num")
        ou_str = chosen_row.get("ou", "-")
        match_date = chosen_row.get("short_date") or chosen_row.get("date") or "-"
        match_id = chosen_row.get("match_id", "")
        covered_ah = chosen_row.get("ah_eval", {}).get("covered")
        cover_code = chosen_row.get("ah_eval", {}).get("code", "SIN_DATO")
        home_team = chosen_row.get("home_team", "")
        away_team = chosen_row.get("away_team", "")
    elif card_prev or raw_prev:
        src = card_prev or raw_prev
        home_team = _safe_str(src.get("home_team") or src.get("home"))
        away_team = _safe_str(src.get("away_team") or src.get("away"))
        if home_team and ps2._same_team(home_team, team_name):
            rival_name = away_team
        elif away_team and ps2._same_team(away_team, team_name):
            rival_name = home_team
        else:
            rival_name = away_team if side == "home" else home_team
        score = _safe_str(src.get("score"), "-")
        raw_ah = src.get("ah") or src.get("handicap_line_raw") or src.get("handicap")
        ah_num = ps2._parse_ah(raw_ah)
        ah_str = _fmt_line(ah_num) if ah_num is not None else _safe_str(raw_ah, "-")
        ou_str, ou_num = _collapse_ou_valid(src.get("ou") or src.get("ou_line") or src.get("over_under_line_raw"))
        match_date = _short_date(src.get("date"))
        match_id = _clean_id(src.get("match_id"))
        st = ps2._parse_score(score)
        if st:
            ou_res = _eval_ou(st[0], st[1], ou_num)
        if st and ah_num is not None:
            exig = ah_num if side == "home" else -ah_num
            team_exig = round(exig, 2)
            gf_val = st[0] if side == "home" else st[1]
            ga_val = st[1] if side == "home" else st[0]
            ev = _eval_ah_for_exig(gf_val, ga_val, exig)
            covered_ah = ev.get("covered")
            cover_code = ev.get("code", "SIN_DATO")

    # Buscar team_id del rival espejo si viene en raw_prev y aún no lo tenemos
    if raw_prev and not rival_id:
        rival_id = _clean_id(raw_prev.get("away_id") if side == "home" else raw_prev.get("home_id"))

    return {
        "side": side,
        "rival_name": rival_name,
        "rival_norm": ps2._norm_team(rival_name),
        "rival_id": rival_id,
        "match_id": match_id,
        "date": match_date,
        "home_team": home_team,
        "away_team": away_team,
        "score": score,
        "ah": ah_str,
        "ah_num": ah_num,
        "ou": ou_str,
        "ou_num": ou_num,
        "ou_res": ou_res,
        "team_exig": team_exig,
        "team_hcp": _fmt_team_hcp(team_exig),
        "venue": venue,
        "league_id": league_id,
        "covered_ah": covered_ah,
        "cover_code": cover_code,
    }


def _saved_mirror_matches(mirrors: Tuple[Dict[str, Any], ...]) -> Dict[str, Dict[str, Any]]:
    ids = list(dict.fromkeys(mirror["match_id"] for mirror in mirrors if mirror.get("match_id")))
    saved = precache_fast_store.load_payloads(ids)
    missing = [mid for mid in ids if mid not in saved]
    if missing:
        try:
            matches = sql_store.fetch_matches_by_ids(missing)
        except Exception as exc:
            LOGGER.warning("triangulacion: no se pudieron leer los partidos espejo guardados: %s", exc)
            return saved
        for match in matches:
            mid = _clean_id(match.get("match_id") or match.get("id"))
            if mid:
                saved[mid] = match
    return saved


def _fetch_raw_bundle(
    target_match: Dict[str, Any],
    match_id: str,
    al_dia: bool = True,
    force_refresh: bool = False,
    snapshot_only: bool = False,
) -> Dict[str, Any]:
    clean_id = _clean_id(match_id) or _safe_str(match_id)
    snapshot_only = bool(snapshot_only and not al_dia and not force_refresh)
    full_key = (clean_id, bool(al_dia), False)
    cache_key = (clean_id, bool(al_dia), snapshot_only)

    if not force_refresh:
        with _BUNDLE_CACHE_LOCK:
            for key in dict.fromkeys((full_key, cache_key)):
                cached = _BUNDLE_CACHE.get(key)
                if cached and (time.time() - cached["_ts"]) < _BUNDLE_CACHE_TTL_SEC:
                    return cached

    ficha_payload = ficha_completa.build_ficha_completa_payload(
        target_match,
        clean_id,
        force_refresh=force_refresh,
        blind=False,
        allow_live_fetch=not snapshot_only,
    )

    target = dict(ficha_payload.get("target") or {})
    row0 = ficha_payload.get("row0") if isinstance(ficha_payload.get("row0"), dict) else {}
    cand = row0.get("candidate") if isinstance(row0.get("candidate"), dict) else {}
    tables = ficha_payload.get("tables") if isinstance(ficha_payload.get("tables"), dict) else {}

    home_name = _safe_str(target.get("home") or target_match.get("home_name") or target_match.get("home"), "Local")
    away_name = _safe_str(target.get("away") or target_match.get("away_name") or target_match.get("away"), "Visitante")
    home_id = _clean_id(target.get("home_id") or target_match.get("home_id"))
    away_id = _clean_id(target.get("away_id") or target_match.get("away_id"))
    league_id = _safe_str(target.get("league_id") or target_match.get("league_id"))
    league_name = _safe_str(target.get("league_name") or target_match.get("league_name") or target_match.get("league"))
    match_date_raw = _safe_str(target.get("date") or target_match.get("time") or target_match.get("match_time"))
    parsed_match_date = _parse_date_obj(match_date_raw)

    today_date = datetime.now().date()
    if al_dia:
        # Corte al día actual (o fecha del partido si es hoy/futuro próximo)
        cutoff_date = max(today_date, parsed_match_date) if parsed_match_date else today_date
    else:
        cutoff_date = parsed_match_date or today_date

    # Extraer historiales de Home y Away en paralelo si Al día está activo
    home_fallback = list(tables.get("home_all") or [])
    away_fallback = list(tables.get("away_all") or [])

    home_rows: List[Dict[str, Any]] = []
    away_rows: List[Dict[str, Any]] = []
    home_live = False
    away_live = False

    if al_dia:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_home = pool.submit(
                _fetch_team_bundle_live,
                home_name, home_id, league_id, clean_id, away_name,
                home_fallback, True, force_refresh, cutoff_date, league_name,
            )
            f_away = pool.submit(
                _fetch_team_bundle_live,
                away_name, away_id, league_id, clean_id, home_name,
                away_fallback, True, force_refresh, cutoff_date, league_name,
            )
            home_rows, home_live = f_home.result()
            away_rows, away_live = f_away.result()
    else:
        home_rows, home_live = _fetch_team_bundle_live(
            home_name, home_id, league_id, clean_id, away_name,
            home_fallback, False, False, cutoff_date, league_name,
        )
        away_rows, away_live = _fetch_team_bundle_live(
            away_name, away_id, league_id, clean_id, home_name,
            away_fallback, False, False, cutoff_date, league_name,
        )

    # Identificar rivales espejo tras conocer el historial real Al día (o snapshot)
    mirror_home = _pick_mirror_rival_info("home", target_match, ficha_payload, home_rows, home_name)
    mirror_away = _pick_mirror_rival_info("away", target_match, ficha_payload, away_rows, away_name)

    # Traer historiales de los 2 rivales espejo en paralelo
    mh_rows: List[Dict[str, Any]] = []
    ma_rows: List[Dict[str, Any]] = []
    mh_live = False
    ma_live = False

    mirrors = (mirror_home, mirror_away)
    saved_matches = _saved_mirror_matches(mirrors) if snapshot_only else {}
    tasks = {}
    with ThreadPoolExecutor(max_workers=2) as pool:
        for key, mirror, opponent in (("mh", mirror_home, away_name), ("ma", mirror_away, home_name)):
            rival_name = mirror.get("rival_name")
            if not rival_name:
                continue
            fallback = []
            if snapshot_only:
                anchor = saved_matches.get(mirror["match_id"], {})
                anchor_home = anchor.get("home_name") or anchor.get("home") or mirror["home_team"]
                anchor_away = anchor.get("away_name") or anchor.get("away") or mirror["away_team"]
                if ps2._same_team(rival_name, anchor_home):
                    fallback = ficha_completa._extract_raw_rows_from_payload(anchor)["home_all"]
                elif ps2._same_team(rival_name, anchor_away):
                    fallback = ficha_completa._extract_raw_rows_from_payload(anchor)["away_all"]
            tasks[key] = pool.submit(
                _fetch_team_bundle_live,
                rival_name,
                mirror.get("rival_id", ""),
                league_id,
                clean_id,
                opponent,
                fallback,
                not snapshot_only,
                force_refresh,
                cutoff_date,
                league_name,
                mirror.get("match_id", ""),
            )
        if "mh" in tasks:
            mh_rows, mh_live = tasks["mh"].result()
        if "ma" in tasks:
            ma_rows, ma_live = tasks["ma"].result()

    # Completar O/U faltantes en paralelo en un solo lote
    _enrich_missing_ou_in_rows([home_rows, away_rows, mh_rows, ma_rows], max_live=0 if snapshot_only else 16)

    # Standings / posiciones
    home_stand = cand.get("home_standings") if isinstance(cand.get("home_standings"), dict) else {}
    away_stand = cand.get("away_standings") if isinstance(cand.get("away_standings"), dict) else {}
    if not home_stand and isinstance(target_match.get("home_standings"), dict):
        home_stand = target_match.get("home_standings") or {}
    if not away_stand and isinstance(target_match.get("away_standings"), dict):
        away_stand = target_match.get("away_standings") or {}

    target_ah = target.get("ah_num")
    if target_ah is None:
        target_ah = ps2._parse_ah(target_match.get("handicap") or target_match.get("ah"))
    target_ou = target.get("ou_num")
    if target_ou is None:
        target_ou = ps2._parse_ou(target_match.get("ou_line") or target_match.get("ou") or target_match.get("over_under"))

    fav_side = ps2._get_favorite_side(target_ah)

    bundle = {
        "_ts": time.time(),
        "al_dia": bool(al_dia),
        "snapshot_only": snapshot_only,
        "cutoff_date": cutoff_date.isoformat(),
        "target": {
            "match_id": clean_id,
            "home": home_name,
            "away": away_name,
            "home_id": home_id,
            "away_id": away_id,
            "league_id": league_id,
            "league_name": league_name or "Liga sin nombre",
            "date": match_date_raw or "-",
            "score": _safe_str(target.get("score"), "?:?"),
            "ah": _fmt_line(target_ah) if target_ah is not None else _safe_str(target.get("ah"), "-"),
            "ah_num": round(target_ah, 2) if target_ah is not None else None,
            "home_target_ah": round(target_ah, 2) if target_ah is not None else None,
            "away_target_ah": round(-target_ah, 2) if target_ah is not None else None,
            "fav_side": fav_side,
            "dog_side": "away" if fav_side == "home" else ("home" if fav_side == "away" else "even"),
            "ou": _fmt_line(target_ou) if target_ou is not None else _safe_str(target.get("ou"), "-"),
            "ou_num": round(target_ou, 2) if target_ou is not None else None,
            "home_rank": home_stand.get("ranking") or home_stand.get("rank") or "",
            "away_rank": away_stand.get("ranking") or away_stand.get("rank") or "",
            "is_neutral": bool(target.get("is_neutral_venue")),
            "live_sources": {
                "home": home_live,
                "away": away_live,
                "mirror_home": mh_live,
                "mirror_away": ma_live,
            },
        },
        "mirror_home_info": mirror_home,
        "mirror_away_info": mirror_away,
        "raw_rows": {
            "home": home_rows,
            "away": away_rows,
            "mirror_home": mh_rows,
            "mirror_away": ma_rows,
        },
        "h2h_history": list(ficha_payload.get("h2h_history") or []),
        "row0": row0,
    }

    with _BUNDLE_CACHE_LOCK:
        now = time.time()
        for key in list(_BUNDLE_CACHE):
            if now - _BUNDLE_CACHE[key]["_ts"] >= _BUNDLE_CACHE_TTL_SEC:
                del _BUNDLE_CACHE[key]
        _BUNDLE_CACHE[cache_key] = bundle
    return bundle


# ---------------------------------------------------------------------------
# Filtrado por capas duales y control de muestra baja
# ---------------------------------------------------------------------------

def _apply_date_window(rows: List[Dict[str, Any]], wide_window: bool) -> List[Dict[str, Any]]:
    """
    Si wide_window=False: limita a <= 180 días (6 meses) y corta si detecta salto
    anómalo > 75 días entre partidos consecutivos.
    Si wide_window=True: amplía hasta 540 días sin corte de salto.
    """
    max_days = 540 if wide_window else 180
    out: List[Dict[str, Any]] = []
    prev_days: Optional[int] = None

    for r in rows:
        d_ago = r.get("days_ago")
        if d_ago is not None and d_ago > max_days:
            break
        if not wide_window and prev_days is not None and d_ago is not None:
            if (d_ago - prev_days) > 75 and len(out) >= 1:
                break
        out.append(r)
        if d_ago is not None:
            prev_days = d_ago
    return out


def _filter_layer_rows(
    all_rows: List[Dict[str, Any]],
    venue_filter: Optional[str],
    same_league: bool,
    wide_window: bool,
    limit: int = 10,
) -> Dict[str, Any]:
    pool = all_rows
    league_applied = False
    if same_league and pool:
        same_l_rows = [r for r in pool if r.get("same_league")]
        # Solo aplicamos el filtro si existen metadatos o coincidencias en esa liga;
        # si la fuente tiene league_id y ninguno coincide, respetamos vacío real
        has_league_meta = any(bool(r.get("league_id") or r.get("league_name")) for r in pool)
        if has_league_meta:
            pool = same_l_rows
            league_applied = True

    if venue_filter in ("home", "away"):
        pool = [r for r in pool if r.get("venue") == venue_filter]

    windowed = _apply_date_window(pool, wide_window=wide_window)[:limit]
    wide_rows = _apply_date_window(pool, wide_window=True)[:limit]

    # Eliminar campos internos antes de serializar
    clean_rows = [{k: v for k, v in r.items() if k != "_sort_key"} for r in windowed]
    return {
        "rows": clean_rows,
        "n": len(clean_rows),
        "low_sample": (len(clean_rows) < 3) and (not wide_window),
        "wide_available_n": len(wide_rows),
        "can_widen": (not wide_window) and len(wide_rows) > len(clean_rows),
        "league_applied": league_applied,
    }


def _compute_team_layer_metrics(
    layer_data: Dict[str, Any],
    today_exig: Optional[float],
    target_ou: Optional[float],
) -> Dict[str, Any]:
    rows = layer_data.get("rows") or []
    n = len(rows)

    wins = sum(1 for r in rows if r.get("wdl") == "W")
    draws = sum(1 for r in rows if r.get("wdl") == "D")
    losses = sum(1 for r in rows if r.get("wdl") == "L")

    gf_vals = [r["gf"] for r in rows if isinstance(r.get("gf"), int)]
    ga_vals = [r["ga"] for r in rows if isinstance(r.get("ga"), int)]
    tot_goals_list = [r["total_goals"] for r in rows if isinstance(r.get("total_goals"), int)]

    gf_avg = round(sum(gf_vals) / len(gf_vals), 2) if gf_vals else None
    ga_avg = round(sum(ga_vals) / len(ga_vals), 2) if ga_vals else None
    goal_diff_avg = round((sum(gf_vals) - sum(ga_vals)) / len(gf_vals), 2) if gf_vals else None

    # AH propio
    ah_cover = 0
    ah_fail = 0
    ah_push = 0
    residuals: List[float] = []
    for r in rows:
        ev = r.get("ah_eval") or {}
        col = ev.get("collapsed")
        if col == "COVER":
            ah_cover += 1
        elif col == "NO_COVER":
            ah_fail += 1
        elif col == "PUSH":
            ah_push += 1
        if isinstance(ev.get("residual"), (int, float)):
            residuals.append(float(ev["residual"]))

    ah_decided = ah_cover + ah_fail
    ah_scored = ah_decided + ah_push
    ah_cover_pct = round(ah_cover * 100.0 / ah_decided, 1) if ah_decided > 0 else None
    avg_residual = round(sum(residuals) / len(residuals), 2) if residuals else goal_diff_avg

    # Simulación Hoy X/N frente a today_exig
    hoy_cover = 0
    hoy_fail = 0
    hoy_push = 0
    if today_exig is not None:
        for r in rows:
            ev_h = _eval_ah_for_exig(r.get("gf"), r.get("ga"), today_exig)
            col = ev_h.get("collapsed")
            if col == "COVER":
                hoy_cover += 1
            elif col == "NO_COVER":
                hoy_fail += 1
            elif col == "PUSH":
                hoy_push += 1
    hoy_decided = hoy_cover + hoy_fail
    hoy_total = hoy_decided + hoy_push
    hoy_pct = round(hoy_cover * 100.0 / hoy_decided, 1) if hoy_decided > 0 else None

    # Goles O/U vs línea actual (frecuencia prioritaria) y Exp->Real
    ou_over_today = 0
    ou_under_today = 0
    ou_push_today = 0
    if target_ou is not None:
        for r in rows:
            res_t = _eval_ou(r.get("hg"), r.get("ag"), target_ou)
            if res_t == "OVER":
                ou_over_today += 1
            elif res_t == "UNDER":
                ou_under_today += 1
            elif res_t == "PUSH":
                ou_push_today += 1
    ou_decided_today = ou_over_today + ou_under_today
    ou_total_today = ou_decided_today + ou_push_today
    ou_over_today_pct = round(ou_over_today * 100.0 / ou_decided_today, 1) if ou_decided_today > 0 else None

    # Propia línea O/U y Exp -> Real
    ou_own_over = sum(1 for r in rows if r.get("ou_res") == "OVER")
    ou_own_under = sum(1 for r in rows if r.get("ou_res") == "UNDER")
    ou_own_push = sum(1 for r in rows if r.get("ou_res") == "PUSH")
    ou_own_decided = ou_own_over + ou_own_under
    ou_own_over_pct = round(ou_own_over * 100.0 / ou_own_decided, 1) if ou_own_decided > 0 else None

    exp_pairs = [
        (float(r["ou_num"]), float(r["total_goals"]))
        for r in rows
        if isinstance(r.get("ou_num"), (int, float)) and isinstance(r.get("total_goals"), int)
    ]
    avg_exp_ou = round(sum(p[0] for p in exp_pairs) / len(exp_pairs), 2) if exp_pairs else None
    avg_real_on_exp = round(sum(p[1] for p in exp_pairs) / len(exp_pairs), 2) if exp_pairs else None
    exp_to_real_delta = (
        round(avg_real_on_exp - avg_exp_ou, 2)
        if (avg_exp_ou is not None and avg_real_on_exp is not None)
        else None
    )

    avg_goals = round(sum(tot_goals_list) / len(tot_goals_list), 2) if tot_goals_list else None
    median_goals = round(float(statistics.median(tot_goals_list)), 2) if tot_goals_list else None

    # Filtro Anti-Outlier:
    # 1 partido con >= 7 goles OR > 25% de los goles totales de la muestra, y frecuencia real <= 35%
    outlier_candidate = False
    outlier_filtered = False
    outlier_match = None
    trimmed_mean_goals = avg_goals

    if len(tot_goals_list) >= 3:
        sum_g = sum(tot_goals_list)
        max_row = max(
            (r for r in rows if isinstance(r.get("total_goals"), int)),
            key=lambda r: r["total_goals"],
            default=None,
        )
        if max_row is not None:
            max_g = int(max_row["total_goals"])
            share = (max_g / sum_g) if sum_g > 0 else 0.0
            if max_g >= 7 or share > 0.25:
                outlier_candidate = True
                rest_goals = [
                    int(r["total_goals"])
                    for r in rows
                    if r is not max_row and isinstance(r.get("total_goals"), int)
                ]
                if rest_goals:
                    trimmed_mean_goals = round(sum(rest_goals) / len(rest_goals), 2)
                if ou_over_today_pct is not None and ou_over_today_pct <= 35.0:
                    outlier_filtered = True
                outlier_match = {
                    "rival": max_row.get("rival", "-"),
                    "score": max_row.get("score", "-"),
                    "total_goals": max_g,
                    "share_pct": round(share * 100.0, 1),
                    "date": max_row.get("short_date", "-"),
                }

    return {
        "n": n,
        "low_sample": bool(layer_data.get("low_sample")),
        "wide_available_n": int(layer_data.get("wide_available_n") or n),
        "can_widen": bool(layer_data.get("can_widen")),
        "wins": wins,
        "draws": draws,
        "losses": losses,
        "ved_str": f"{wins}-{draws}-{losses}",
        "gf_avg": gf_avg,
        "ga_avg": ga_avg,
        "goal_diff_avg": goal_diff_avg,
        "ah_cover": ah_cover,
        "ah_fail": ah_fail,
        "ah_push": ah_push,
        "ah_decided": ah_decided,
        "ah_scored": ah_scored,
        "ah_cover_pct": ah_cover_pct,
        "avg_residual": avg_residual,
        "hoy_cover": hoy_cover,
        "hoy_fail": hoy_fail,
        "hoy_push": hoy_push,
        "hoy_decided": hoy_decided,
        "hoy_total": hoy_total,
        "hoy_pct": hoy_pct,
        "ou_over_today": ou_over_today,
        "ou_under_today": ou_under_today,
        "ou_push_today": ou_push_today,
        "ou_decided_today": ou_decided_today,
        "ou_total_today": ou_total_today,
        "ou_over_today_pct": ou_over_today_pct,
        "ou_own_over": ou_own_over,
        "ou_own_under": ou_own_under,
        "ou_own_push": ou_own_push,
        "ou_own_over_pct": ou_own_over_pct,
        "avg_goals": avg_goals,
        "median_goals": median_goals,
        "trimmed_mean_goals": trimmed_mean_goals,
        "avg_exp_ou": avg_exp_ou,
        "exp_to_real_delta": exp_to_real_delta,
        "outlier_candidate": outlier_candidate,
        "outlier_filtered": outlier_filtered,
        "outlier_match": outlier_match,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Triangulaciones automáticas (Regla de 3 directa, Espejos Col3 y H2H)
# ---------------------------------------------------------------------------

def _index_by_rival(rows: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    idx: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        rn = r.get("rival_norm")
        if rn:
            idx.setdefault(rn, []).append(r)
    return idx


def _build_direct_common_rivals(
    home_rows: List[Dict[str, Any]],
    away_rows: List[Dict[str, Any]],
    target_ah: Optional[float],
    target_ou: Optional[float],
    home_name: str,
    away_name: str,
) -> Dict[str, Any]:
    """Triangulación 1: Rivales Comunes Directos entre Local y Visitante (Regla de 3)."""
    by_h = _index_by_rival(home_rows)
    by_a = _index_by_rival(away_rows)
    common_keys = sorted(set(by_h.keys()) & set(by_a.keys()))

    pairs: List[Dict[str, Any]] = []
    home_better = 0
    equal = 0
    away_better = 0
    delta_ah_list: List[float] = []
    delta_gol_list: List[float] = []
    over_today_hits = 0
    over_today_decided = 0

    for rn in common_keys:
        hm = by_h[rn][0]
        am = by_a[rn][0]

        h_gd = hm["gf"] - hm["ga"]
        a_gd = am["gf"] - am["ga"]
        delta_gol = round(float(h_gd - a_gd), 2)
        delta_gol_list.append(delta_gol)

        h_exig = hm.get("team_exig")
        a_exig = am.get("team_exig")
        delta_ah: Optional[float] = None
        if h_exig is not None and a_exig is not None:
            delta_ah = round(float(h_exig - a_exig), 2)
            delta_ah_list.append(delta_ah)

        # Modo 1: evaluar ventaja comparada contra el AH de hoy
        ah_ref = target_ah if target_ah is not None else 0.0
        net_eval = round(delta_gol - ah_ref, 2)
        h_cov = hm.get("ah_eval", {}).get("collapsed")
        a_cov = am.get("ah_eval", {}).get("collapsed")

        if net_eval > 0.25:
            winner = "HOME"
            label = f"▲ +{home_name}"
            tone = "home"
            home_better += 1
        elif net_eval < -0.25:
            winner = "AWAY"
            label = f"▼ +{away_name}"
            tone = "away"
            away_better += 1
        else:
            # Desempate por cobertura AH propia si net_eval está justo en la línea
            if h_cov == "COVER" and a_cov == "NO_COVER":
                winner = "HOME"
                label = f"▲ +{home_name} (AH)"
                tone = "home"
                home_better += 1
            elif a_cov == "COVER" and h_cov == "NO_COVER":
                winner = "AWAY"
                label = f"▼ +{away_name} (AH)"
                tone = "away"
                away_better += 1
            else:
                winner = "EQUAL"
                label = "● Iguala"
                tone = "eq"
                equal += 1

        if target_ou is not None:
            for side_m in (hm, am):
                ou_ev = _eval_ou(side_m.get("hg"), side_m.get("ag"), target_ou)
                if ou_ev == "OVER":
                    over_today_hits += 1
                    over_today_decided += 1
                elif ou_ev == "UNDER":
                    over_today_decided += 1

        hv_tag = "H" if hm.get("venue") == "home" else "V"
        av_tag = "H" if am.get("venue") == "home" else "V"
        pairs.append({
            "rival": hm.get("rival") or am.get("rival") or rn,
            "venue_rel": f"{hv_tag}={av_tag}" if hv_tag == av_tag else f"{hv_tag}≠{av_tag}",
            "same_venue": hv_tag == av_tag,
            "home_match": hm,
            "away_match": am,
            "delta_ah": delta_ah,
            "delta_gol": delta_gol,
            "net_eval": net_eval,
            "winner": winner,
            "label": label,
            "tone": tone,
        })

    # Ordenar primero los de igual condición y fecha más reciente primero
    pairs.sort(key=lambda p: p["home_match"].get("date_iso") or "", reverse=True)
    pairs.sort(key=lambda p: 0 if p["same_venue"] else 1)

    return {
        "count": len(pairs),
        "home_better": home_better,
        "equal": equal,
        "away_better": away_better,
        "avg_delta_ah": round(sum(delta_ah_list) / len(delta_ah_list), 2) if delta_ah_list else None,
        "avg_delta_gol": round(sum(delta_gol_list) / len(delta_gol_list), 2) if delta_gol_list else None,
        "over_today_hits": over_today_hits,
        "over_today_total": over_today_decided,
        "pairs": pairs,
    }


def _evaluate_col3_pair(m_eval: Dict[str, Any], m_ref: Dict[str, Any]) -> Tuple[str, str, str]:
    """
    Regla 1 · Cobertura Real (Col3) con valor numérico:
    ✓ = 1, ½✓ = 0.5, = = 0, ½✗ = -0.5, ✗ = -1.
    MEJORA solo si actual > 0 y espejo <= 0; EMPEORA solo si actual <= 0 y espejo > 0.
    Ambos fallan (✗ vs ✗) o ambos cubren (✓ vs ✓) => IGUALA siempre.
    """
    cov_actual = _cov_value(m_eval)
    cov_espejo = _cov_value(m_ref)
    if cov_actual is None or cov_espejo is None:
        return "IGUALA", "● Iguala", "is-eq"
    if cov_actual > 0 and cov_espejo <= 0:
        return "MEJORA", "▲ Mejora", "is-up"
    if cov_actual <= 0 and cov_espejo > 0:
        return "EMPEORA", "▼ Empeora", "is-down"
    return "IGUALA", "● Iguala", "is-eq"


_COV_VALUE = {
    "COVER": 1.0,
    "HALF_WIN": 0.5,
    "PUSH": 0.0,
    "HALF_LOSS": -0.5,
    "NO_COVER": -1.0,
}
_LOCALIA_FACTOR = 0.40


def _cov_value(m: Dict[str, Any]) -> Optional[float]:
    code = (m.get("ah_eval") or {}).get("code")
    return _COV_VALUE.get(code)


def _ah_ajustado(exig: Optional[float], venue: str) -> Optional[float]:
    """Regla 2 · Ajuste Localía: H => ah - 0.40 ; V => ah + 0.40."""
    if exig is None:
        return None
    return round(exig - _LOCALIA_FACTOR, 2) if venue == "home" else round(exig + _LOCALIA_FACTOR, 2)


def _fmt_team_hcp(team_exig: Optional[float]) -> str:
    """Convierte la exigencia de un equipo (positivo = da goles) a su hándicap visible (-0.75 / +0.5 / 0)."""
    if team_exig is None:
        return "-"
    h = -team_exig
    if abs(h) < 0.01:
        return "0"
    return f"+{_fmt_line(abs(h))}" if h > 0 else f"-{_fmt_line(abs(h))}"


def _is_under_row(m: Dict[str, Any], target_ou: Optional[float]) -> bool:
    if m.get("ou_res") in ("UNDER", "OVER", "PUSH"):
        return m.get("ou_res") == "UNDER"
    return _eval_ou(m.get("hg"), m.get("ag"), target_ou) == "UNDER"


def _synthesize_column(
    mirror: Dict[str, Any],
    anchor_team: str,
    eval_team: str,
    today_exig: Optional[float],
    target_ou: Optional[float],
    ou_disp: str,
) -> Dict[str, Any]:
    """
    Regla 3 · Cruce Ancla vs Hoy y Regla 4 (prioridad del Ancla en O/U) para una columna.
    AH Teórico = AH Ancla − ΔAH medio ; Edge = AH Hoy − AH Teórico (perspectiva del equipo ancla).
    """
    pairs = mirror.get("pairs") or []
    anchor = mirror.get("mirror_match") or {}
    anchor_exig = anchor.get("team_exig")

    deltas = [p["delta_ah_adj"] for p in pairs if p.get("delta_ah_adj") is not None]
    delta_medio = round(sum(deltas) / len(deltas), 2) if deltas else None

    ah_teorico: Optional[float] = None
    edge: Optional[float] = None
    signal_code = "SIN_DATOS"
    signal_label = "SIN DATOS AH"
    signal_team = ""
    signal_line = ""
    signal_is_fav: Optional[bool] = None

    if anchor_exig is not None and delta_medio is not None and today_exig is not None:
        ah_teorico = round(anchor_exig - delta_medio, 2)
        edge = round(today_exig - ah_teorico, 2)
        if abs(edge) < 0.25:
            signal_code = "AJUSTADA"
            signal_label = "LÍNEA AJUSTADA"
        elif edge > 0:
            # El mercado pide de más al equipo ancla => valor en el rival de hoy
            signal_code = "VALUE"
            signal_team = eval_team
            signal_line = _fmt_team_hcp(-today_exig)
            signal_is_fav = (-today_exig) > 0.01
        else:
            # El mercado rebajó de más al equipo ancla => valor en el equipo ancla
            signal_code = "VALUE"
            signal_team = anchor_team
            signal_line = _fmt_team_hcp(today_exig)
            signal_is_fav = today_exig > 0.01
        if signal_code == "VALUE":
            role = "FAVORITO" if signal_is_fav else ("NO FAVORITO" if signal_is_fav is False else "")
            signal_label = f"SEÑAL {role} · {signal_team} {signal_line}".replace("  ", " ")

    # O/U: prioridad del Ancla
    under_count = 0
    for p in pairs:
        if _is_under_row(p["ref_match"], target_ou):
            under_count += 1
        if _is_under_row(p["eval_match"], target_ou):
            under_count += 1
    total_ou = len(pairs) * 2
    under_ratio = round(under_count / total_ou, 3) if total_ou else None
    anchor_under = anchor.get("ou_res") == "UNDER"
    ou_signal = bool(anchor_under and total_ou > 0 and under_ratio is not None and under_ratio >= 0.65)

    cover_actual = sum(1 for p in pairs if (p.get("cov_actual") or 0) > 0)
    cover_espejo = sum(1 for p in pairs if (p.get("cov_espejo") or 0) > 0)

    return {
        "anchor_team": anchor_team,
        "eval_team": eval_team,
        "anchor_exig": anchor_exig,
        "anchor_hcp": _fmt_team_hcp(anchor_exig),
        "today_exig": today_exig,
        "today_hcp": _fmt_team_hcp(today_exig),
        "delta_medio": delta_medio,
        "ah_teorico": ah_teorico,
        "ah_teorico_hcp": _fmt_team_hcp(ah_teorico),
        "edge": edge,
        "signal_code": signal_code,
        "signal_label": signal_label,
        "signal_team": signal_team,
        "signal_line": signal_line,
        "signal_is_fav": signal_is_fav,
        "rows": len(pairs),
        "rows_with_delta": len(deltas),
        "cover_actual": cover_actual,
        "cover_espejo": cover_espejo,
        "under_count": under_count,
        "under_total": total_ou,
        "under_ratio": under_ratio,
        "anchor_under": anchor_under,
        "ou_signal": ou_signal,
        "ou_label": f"SEÑAL UNDER {ou_disp}" if ou_signal else "O/U NEUTRO",
        "ou_vetoed": False,
    }


def _build_mirror_col3(
    title: str,
    ref_name: str,
    ref_metrics: Dict[str, Any],
    eval_name: str,
    eval_metrics: Dict[str, Any],
    mirror_info: Dict[str, Any],
    target_ou: Optional[float],
) -> Dict[str, Any]:
    """
    Triangulación Espejo Col3:
    `ref_name` = Rival Espejo (Prev Home Rival o Prev Away Rival).
    `eval_name` = Equipo actual evaluado (Visitante Actual o Local Actual).
    """
    ref_rows = ref_metrics.get("rows") or []
    eval_rows = eval_metrics.get("rows") or []

    by_ref = _index_by_rival(ref_rows)
    by_eval = _index_by_rival(eval_rows)
    common_keys = sorted(set(by_ref.keys()) & set(by_eval.keys()))

    pairs: List[Dict[str, Any]] = []
    mejora = 0
    iguala = 0
    empeora = 0
    over_common_hits = 0
    over_common_total = 0

    for rn in common_keys:
        rm = by_ref[rn][0]
        em = by_eval[rn][0]
        # Buscar pareja con misma condición si hay varios partidos contra el mismo rival
        same_v = next((cand for cand in by_ref[rn] if cand.get("venue") == em.get("venue")), None)
        if same_v is not None:
            rm = same_v

        perf, verdict_label, verdict_cls = _evaluate_col3_pair(em, rm)
        if perf == "MEJORA":
            mejora += 1
        elif perf == "EMPEORA":
            empeora += 1
        else:
            iguala += 1

        e_exig = em.get("team_exig")
        r_exig = rm.get("team_exig")
        ah_diff = round(float(e_exig - r_exig), 2) if (e_exig is not None and r_exig is not None) else None

        e_res = em.get("ah_eval", {}).get("residual")
        r_res = rm.get("ah_eval", {}).get("residual")
        margin_diff = round(float(e_res - r_res), 2) if (e_res is not None and r_res is not None) else round(float((em["gf"] - em["ga"]) - (rm["gf"] - rm["ga"])), 2)

        e_gd = em["gf"] - em["ga"]
        r_gd = rm["gf"] - rm["ga"]
        gol_diff = round(float(e_gd - r_gd), 2)

        ou_compare = ""
        if em.get("ou_num") is not None and rm.get("ou_num") is not None:
            ou_delta = round(float(em["ou_num"] - rm["ou_num"]), 2)
            ou_compare = f"O/U {'+' if ou_delta > 0 else ''}{ou_delta:g}" if abs(ou_delta) > 0.01 else "= O/U"

        if target_ou is not None:
            for side_m in (em, rm):
                oe = _eval_ou(side_m.get("hg"), side_m.get("ag"), target_ou)
                if oe == "OVER":
                    over_common_hits += 1
                    over_common_total += 1
                elif oe == "UNDER":
                    over_common_total += 1

        ev_v = "H" if em.get("venue") == "home" else "V"
        rf_v = "H" if rm.get("venue") == "home" else "V"
        e_adj = _ah_ajustado(e_exig, em.get("venue", ""))
        r_adj = _ah_ajustado(r_exig, rm.get("venue", ""))
        delta_ah_adj = round(e_adj - r_adj, 2) if (e_adj is not None and r_adj is not None) else None
        pairs.append({
            "rival": em.get("rival") or rm.get("rival") or rn,
            "venue_rel": f"{rf_v}={ev_v}" if rf_v == ev_v else f"{rf_v}≠{ev_v}",
            "same_venue": rf_v == ev_v,
            "ref_match": rm,
            "eval_match": em,
            "perf": perf,
            "verdict_label": verdict_label,
            "verdict_cls": verdict_cls,
            "cov_espejo": _cov_value(rm),
            "cov_actual": _cov_value(em),
            "ah_diff": ah_diff,
            "delta_ah_adj": delta_ah_adj,
            "margin_diff": margin_diff,
            "gol_diff": gol_diff,
            "ou_compare": ou_compare,
        })

    pairs.sort(key=lambda p: p["eval_match"].get("date_iso") or "", reverse=True)
    pairs.sort(key=lambda p: 0 if p["same_venue"] else 1)

    ref_cov = ref_metrics.get("ah_cover_pct")
    eval_cov = eval_metrics.get("ah_cover_pct")
    delta_cover_pct = round(eval_cov - ref_cov, 1) if (eval_cov is not None and ref_cov is not None) else None

    ref_margin = ref_metrics.get("avg_residual")
    eval_margin = eval_metrics.get("avg_residual")
    delta_margin = round(eval_margin - ref_margin, 2) if (eval_margin is not None and ref_margin is not None) else None

    ref_er = ref_metrics.get("exp_to_real_delta")
    eval_er = eval_metrics.get("exp_to_real_delta")
    delta_exp_real = round(eval_er - ref_er, 2) if (eval_er is not None and ref_er is not None) else None

    return {
        "title": title,
        "available": bool(ref_name),
        "ref_name": ref_name or "Sin rival espejo",
        "eval_name": eval_name,
        "mirror_match": mirror_info,
        "common_count": len(pairs),
        "mejora": mejora,
        "iguala": iguala,
        "empeora": empeora,
        "over_common_hits": over_common_hits,
        "over_common_total": over_common_total,
        "ref_summary": {
            "n": ref_metrics.get("n", 0),
            "ah_cover": ref_metrics.get("ah_cover", 0),
            "ah_decided": ref_metrics.get("ah_decided", 0),
            "ah_push": ref_metrics.get("ah_push", 0),
            "ah_cover_pct": ref_cov,
            "avg_residual": ref_margin,
            "avg_exp_ou": ref_metrics.get("avg_exp_ou"),
            "avg_goals": ref_metrics.get("avg_goals"),
            "exp_to_real_delta": ref_er,
            "ou_over_today": ref_metrics.get("ou_over_today", 0),
            "ou_decided_today": ref_metrics.get("ou_decided_today", 0),
            "low_sample": bool(ref_metrics.get("low_sample")),
        },
        "eval_summary": {
            "n": eval_metrics.get("n", 0),
            "ah_cover": eval_metrics.get("ah_cover", 0),
            "ah_decided": eval_metrics.get("ah_decided", 0),
            "ah_push": eval_metrics.get("ah_push", 0),
            "ah_cover_pct": eval_cov,
            "avg_residual": eval_margin,
            "avg_exp_ou": eval_metrics.get("avg_exp_ou"),
            "avg_goals": eval_metrics.get("avg_goals"),
            "exp_to_real_delta": eval_er,
            "ou_over_today": eval_metrics.get("ou_over_today", 0),
            "ou_decided_today": eval_metrics.get("ou_decided_today", 0),
            "low_sample": bool(eval_metrics.get("low_sample")),
        },
        "delta_cover_pct": delta_cover_pct,
        "delta_margin": delta_margin,
        "delta_exp_real": delta_exp_real,
        "pairs": pairs,
    }


def _build_h2h_direct(
    h2h_history: List[Dict[str, Any]],
    target_ah: Optional[float],
    target_ou: Optional[float],
) -> Dict[str, Any]:
    same_stadium: List[Dict[str, Any]] = []
    other_stadium: List[Dict[str, Any]] = []

    for row in h2h_history or []:
        if not isinstance(row, dict):
            continue
        is_same = bool(row.get("is_same_stadium"))
        hist_persp_ah = row.get("home_persp_ah")
        ah_jump = row.get("ah_movement_vs_today") or "-"
        if not ah_jump or ah_jump == "-":
            if hist_persp_ah is not None and target_ah is not None:
                ah_jump = f"{_fmt_line(hist_persp_ah)} → {_fmt_line(target_ah)}"

        ou_jump = row.get("ou_movement_vs_today") or "-"
        if not ou_jump or ou_jump == "-":
            if row.get("ou_num") is not None and target_ou is not None:
                ou_jump = f"{_fmt_line(row['ou_num'])} → {_fmt_line(target_ou)}"

        entry = {
            "match_id": row.get("match_id", ""),
            "date": row.get("date", "-"),
            "short_date": row.get("short_date") or _short_date(row.get("date")),
            "league": row.get("league", ""),
            "home_team": row.get("home_team", "-"),
            "away_team": row.get("away_team", "-"),
            "is_same_stadium": is_same,
            "score": row.get("score", "-"),
            "wdl_local": row.get("wdl_local", "SIN_DATO"),
            "ah": row.get("ah", "-"),
            "home_persp_ah": hist_persp_ah,
            "ah_jump": ah_jump,
            "ah_delta": row.get("ah_delta_vs_today"),
            "ah_mov_dir": row.get("ah_mov_dir_vs_today", ""),
            "cover_own": row.get("cover_own", "SIN_DATO"),
            "cover_today": row.get("cover_today", "SIN_DATO"),
            "ou": row.get("ou", "-"),
            "ou_jump": ou_jump,
            "ou_delta": row.get("ou_delta_vs_today"),
            "ou_mov_dir": row.get("ou_mov_dir_vs_today", ""),
            "ou_res": row.get("ou_res", "SIN_DATO"),
            "ou_res_vs_today": row.get("ou_res_vs_today", "SIN_DATO"),
        }
        if is_same:
            same_stadium.append(entry)
        else:
            other_stadium.append(entry)

    return {
        "total": len(same_stadium) + len(other_stadium),
        "same_stadium": same_stadium,
        "other_stadium": other_stadium,
    }


# ---------------------------------------------------------------------------
# Motor de Veredicto Automático (Hándicap + Goles O/U)
# ---------------------------------------------------------------------------

def _layer_ah_direction(
    fav_side: str,
    fav_m: Dict[str, Any],
    dog_m: Dict[str, Any],
    dog_mirror: Dict[str, Any],
    direct_common: Dict[str, Any],
) -> str:
    """Determina si una capa concreta (Totales o L/V) apunta a FAV, DOG o NEUTRAL."""
    if fav_side not in ("home", "away"):
        # PK (AH 0): evaluar tendencia neta Local vs Visitante
        h_hoy = fav_m.get("hoy_pct") or 50.0
        a_hoy = dog_m.get("hoy_pct") or 50.0
        if h_hoy - a_hoy >= 15.0:
            return "HOME"
        if a_hoy - h_hoy >= 15.0:
            return "AWAY"
        return "NEUTRAL"

    dog_pts = 0
    fav_pts = 0

    dm = dog_mirror.get("delta_margin")
    dc = dog_mirror.get("delta_cover_pct")
    if dm is not None and dm >= 0.50:
        dog_pts += 1
    elif dm is not None and dm <= -0.50:
        fav_pts += 1

    if dc is not None and dc >= 10.0:
        dog_pts += 1
    elif dc is not None and dc <= -10.0:
        fav_pts += 1

    if dog_mirror.get("common_count", 0) > 0:
        if dog_mirror.get("mejora", 0) >= dog_mirror.get("empeora", 0) and dog_mirror.get("mejora", 0) > 0:
            dog_pts += 1
        elif dog_mirror.get("empeora", 0) > dog_mirror.get("mejora", 0):
            fav_pts += 1

    dog_hoy = dog_m.get("hoy_pct")
    fav_hoy = fav_m.get("hoy_pct")
    if dog_hoy is not None and dog_hoy >= 60.0 and dog_m.get("hoy_decided", 0) >= 2:
        dog_pts += 1
    elif fav_hoy is not None and fav_hoy >= 60.0 and fav_m.get("hoy_decided", 0) >= 2:
        fav_pts += 1

    fav_cov = fav_m.get("ah_cover_pct")
    dog_cov = dog_m.get("ah_cover_pct")
    if fav_cov is not None and fav_cov >= 70.0 and fav_m.get("ah_decided", 0) >= 2:
        fav_pts += 1
    if dog_cov is not None and dog_cov <= 35.0 and dog_m.get("ah_decided", 0) >= 2:
        fav_pts += 1

    # Regla de 3 directa suma un voto si es clara
    if direct_common.get("count", 0) >= 2:
        fav_c = direct_common["home_better"] if fav_side == "home" else direct_common["away_better"]
        dog_c = direct_common["away_better"] if fav_side == "home" else direct_common["home_better"]
        if dog_c > fav_c:
            dog_pts += 1
        elif fav_c > dog_c:
            fav_pts += 1

    if dog_pts >= 3 and dog_pts > fav_pts:
        return "DOG"
    if fav_pts >= 3 and fav_pts > dog_pts:
        return "FAV"
    if dog_pts >= 2 and fav_pts == 0:
        return "DOG"
    if fav_pts >= 2 and dog_pts == 0:
        return "FAV"
    return "NEUTRAL"


def _compute_handicap_verdict(
    target: Dict[str, Any],
    home_tot: Dict[str, Any],
    home_ven: Dict[str, Any],
    away_tot: Dict[str, Any],
    away_ven: Dict[str, Any],
    mirror_home_tot: Dict[str, Any],
    mirror_home_ven: Dict[str, Any],
    mirror_away_tot: Dict[str, Any],
    mirror_away_ven: Dict[str, Any],
    direct_tot: Dict[str, Any],
    direct_ven: Dict[str, Any],
) -> Dict[str, Any]:
    fav_side = target.get("fav_side", "even")
    ah_num = target.get("ah_num")
    home_name = target.get("home", "Local")
    away_name = target.get("away", "Visitante")

    if fav_side == "away":
        fav_name, dog_name = away_name, home_name
        fav_tot, fav_ven = away_tot, away_ven
        dog_tot, dog_ven = home_tot, home_ven
        # Evaluando al No Favorito (Local) frente al rival espejo del Visitante (Prev Away Rival)
        dog_mirror_tot = mirror_away_tot
        dog_mirror_ven = mirror_away_ven
        anchor_info = mirror_away_tot.get("mirror_match") or {}
        anchor_covered = anchor_info.get("covered_ah")
        fav_line_str = _fmt_line(-abs(ah_num)) if ah_num is not None else "-"
        dog_line_str = f"+{_fmt_line(abs(ah_num))}" if ah_num is not None else "-"
    elif fav_side == "home":
        fav_name, dog_name = home_name, away_name
        fav_tot, fav_ven = home_tot, home_ven
        dog_tot, dog_ven = away_tot, away_ven
        # Evaluando al No Favorito (Visitante) frente al rival espejo del Local (Prev Home Rival)
        dog_mirror_tot = mirror_home_tot
        dog_mirror_ven = mirror_home_ven
        anchor_info = mirror_home_tot.get("mirror_match") or {}
        anchor_covered = anchor_info.get("covered_ah")
        fav_line_str = _fmt_line(-abs(ah_num)) if ah_num is not None else "-"
        dog_line_str = f"+{_fmt_line(abs(ah_num))}" if ah_num is not None else "-"
    else:
        # AH = 0: Local vs Visitante en PK
        fav_name, dog_name = home_name, away_name
        fav_tot, fav_ven = home_tot, home_ven
        dog_tot, dog_ven = away_tot, away_ven
        dog_mirror_tot = mirror_home_tot
        dog_mirror_ven = mirror_home_ven
        anchor_info = mirror_home_tot.get("mirror_match") or {}
        anchor_covered = None
        fav_line_str = "0"
        dog_line_str = "0"

    # Priorizar capa Local/Visitante si tiene muestra suficiente (n >= 3) o combinar con Totales
    use_ven_mirror = dog_mirror_ven.get("common_count", 0) >= 2
    primary_mirror = dog_mirror_ven if use_ven_mirror else dog_mirror_tot
    if dog_mirror_tot.get("common_count", 0) > primary_mirror.get("common_count", 0) and primary_mirror.get("common_count", 0) == 0:
        primary_mirror = dog_mirror_tot

    use_ven_dog = dog_ven.get("hoy_decided", 0) >= 3
    primary_dog = dog_ven if use_ven_dog else dog_tot

    # Los 4 criterios exactos del No Favorito (+AH) en Col3 (Al día activo)
    delta_margin = primary_mirror.get("delta_margin")
    if delta_margin is None and dog_mirror_tot.get("delta_margin") is not None:
        delta_margin = dog_mirror_tot.get("delta_margin")

    delta_cover_pct = primary_mirror.get("delta_cover_pct")
    if delta_cover_pct is None and dog_mirror_tot.get("delta_cover_pct") is not None:
        delta_cover_pct = dog_mirror_tot.get("delta_cover_pct")

    mejora_c = primary_mirror.get("mejora", 0)
    empeora_c = primary_mirror.get("empeora", 0)
    common_n = primary_mirror.get("common_count", 0)

    dog_hoy_pct = primary_dog.get("hoy_pct")
    dog_hoy_str = f"{primary_dog.get('hoy_cover', 0)}/{primary_dog.get('hoy_decided', 0)}"

    c1_pass = bool(delta_margin is not None and delta_margin >= 0.50)
    c2_pass = bool(delta_cover_pct is not None and delta_cover_pct >= 10.0)
    c3_pass = bool(common_n > 0 and mejora_c >= empeora_c)
    c4_pass = bool(dog_hoy_pct is not None and primary_dog.get("hoy_decided", 0) >= 2 and dog_hoy_pct >= 60.0)

    criteria_list = [
        {
            "key": "delta_margin",
            "label": "ΔMargen Col3 ≥ +0.50g",
            "value": f"{_fmt_signed(delta_margin, 2, 'g')}" if delta_margin is not None else "s/d",
            "passed": c1_pass,
        },
        {
            "key": "delta_cover",
            "label": "ΔCubre AH ≥ +10%",
            "value": f"{_fmt_signed(delta_cover_pct, 1, '%')}" if delta_cover_pct is not None else "s/d",
            "passed": c2_pass,
        },
        {
            "key": "common_balance",
            "label": "Balance Comunes (Mej ≥ Emp)",
            "value": f"{mejora_c}-{primary_mirror.get('iguala', 0)}-{empeora_c}" if common_n > 0 else "0 comunes",
            "passed": c3_pass,
        },
        {
            "key": "hoy_solvency",
            "label": "Solvencia Hoy X/N ≥ 60%",
            "value": f"{dog_hoy_str} ({dog_hoy_pct:.0f}%)" if dog_hoy_pct is not None else "s/d",
            "passed": c4_pass,
        },
    ]
    dog_criteria_met = sum(1 for c in criteria_list if c["passed"])

    ancla_inflada = bool(fav_side in ("home", "away") and anchor_covered is True)
    value_dog = bool(fav_side in ("home", "away") and ancla_inflada and dog_criteria_met >= 3)

    # Criterios Favorito (-AH)
    fav_ven_cov = fav_ven.get("ah_cover_pct")
    fav_cov_ok = bool(fav_ven_cov is not None and fav_ven.get("ah_decided", 0) >= 2 and fav_ven_cov >= 70.0)
    dog_worsens_mirror = bool(delta_margin is not None and delta_margin <= -0.50)
    dog_low_cov = bool(primary_dog.get("ah_cover_pct") is not None and primary_dog.get("ah_decided", 0) >= 2 and primary_dog["ah_cover_pct"] <= 35.0)
    value_fav = bool(fav_side in ("home", "away") and fav_cov_ok and dog_worsens_mirror and dog_low_cov)

    # Consistencia entre capas (Totales vs Local/Visitante)
    dir_tot = _layer_ah_direction(fav_side, fav_tot, dog_tot, dog_mirror_tot, direct_tot)
    dir_ven = _layer_ah_direction(fav_side, fav_ven, dog_ven, dog_mirror_ven, direct_ven)

    # Detectar desplome entre Totales y Casa/Fuera aunque uno no llegue a umbral completo
    cov_drop_fav = (fav_tot.get("ah_cover_pct") or 0) - (fav_ven.get("ah_cover_pct") or 0) if (fav_tot.get("ah_cover_pct") is not None and fav_ven.get("ah_cover_pct") is not None and fav_ven.get("ah_decided", 0) >= 2) else 0.0
    cov_drop_dog = (dog_tot.get("ah_cover_pct") or 0) - (dog_ven.get("ah_cover_pct") or 0) if (dog_tot.get("ah_cover_pct") is not None and dog_ven.get("ah_cover_pct") is not None and dog_ven.get("ah_decided", 0) >= 2) else 0.0

    consistency = "NEUTRAL"
    if dir_tot != "NEUTRAL" and dir_ven == dir_tot:
        if (dir_tot == "FAV" and cov_drop_fav >= 25.0) or (dir_tot == "DOG" and cov_drop_dog >= 25.0):
            consistency = "DIVERGENCE"
        else:
            consistency = "DOUBLE_CONFIRM"
    elif (dir_tot != "NEUTRAL" and dir_ven != "NEUTRAL" and dir_tot != dir_ven) or cov_drop_fav >= 30.0 or cov_drop_dog >= 30.0:
        consistency = "DIVERGENCE"

    badges: List[Dict[str, str]] = []
    if ancla_inflada:
        badges.append({
            "text": "🔥 Ancla Inflada",
            "cls": "is-warn",
            "title": f"{fav_name} cubrió AH ({anchor_info.get('ah', '-')}, {anchor_info.get('score', '-')}) ante {anchor_info.get('rival_name', 'su rival espejo')}: posible sobreajuste por recencia.",
        })
    if consistency == "DOUBLE_CONFIRM":
        badges.append({
            "text": "✅ DOBLE CONFIRMACIÓN",
            "cls": "is-up",
            "title": "Últimos 10 totales y Local/Visitante apuntan al mismo lado.",
        })
    elif consistency == "DIVERGENCE":
        badges.append({
            "text": "⚠️ DIVERGENCIA CASA/FUERA",
            "cls": "is-amber",
            "title": "Contradicción o caída fuerte entre Últimos 10 totales y Local/Visitante.",
        })

    # Decisión final + puntuación /5 + 2 líneas de explicación
    if value_dog:
        score_5 = 5 if (dog_criteria_met == 4 or consistency == "DOUBLE_CONFIRM") else 4
        if consistency == "DIVERGENCE":
            score_5 = min(score_5, 4)
        verdict_label = f"VALOR {dog_name} ({dog_line_str})"
        tone = "is-strong-away" if fav_side == "home" else "is-strong-home"
        pill_cls = "is-pos"
        line1 = f"Ancla inflada en {fav_name} ({anchor_info.get('score', '-')}, AH {anchor_info.get('ah', '-')}) y {dog_name} cumple {dog_criteria_met}/4 criterios Col3."
        line2 = f"En espejo Col3: ΔMargen {_fmt_signed(delta_margin, 2, 'g')} · ΔCubre {_fmt_signed(delta_cover_pct, 1, '%')} · Hoy {dog_hoy_str} ({dog_hoy_pct if dog_hoy_pct is not None else '-'}%)."
    elif value_fav:
        score_5 = 5 if consistency == "DOUBLE_CONFIRM" else 4
        if consistency == "DIVERGENCE":
            score_5 = min(score_5, 4)
        verdict_label = f"VALOR {fav_name} ({fav_line_str})"
        tone = "is-strong-home" if fav_side == "home" else "is-strong-away"
        pill_cls = "is-pos"
        line1 = f"{fav_name} cubre {fav_ven.get('ah_cover', 0)}/{fav_ven.get('ah_decided', 0)} ({fav_ven_cov:.0f}%) en su condición."
        line2 = f"{dog_name} empeora a su espejo (ΔMargen {_fmt_signed(delta_margin, 2, 'g')}) y solo cubre {primary_dog.get('ah_cover_pct', '-')}% de sus AH."
    elif fav_side in ("home", "away") and dog_criteria_met >= 3:
        score_5 = 3 if consistency != "DOUBLE_CONFIRM" else 4
        verdict_label = f"INCLINACIÓN +{dog_name} ({dog_line_str})"
        tone = "is-away" if fav_side == "home" else "is-home"
        pill_cls = "is-warn"
        line1 = f"{dog_name} supera {dog_criteria_met}/4 filtros Col3, aunque sin ancla previa cubierta por el favorito."
        line2 = f"ΔMargen {_fmt_signed(delta_margin, 2, 'g')} · Comunes {mejora_c}-{primary_mirror.get('iguala', 0)}-{empeora_c} · Hoy {dog_hoy_str}."
    elif fav_side in ("home", "away") and fav_cov_ok and (delta_margin is None or delta_margin < 0):
        score_5 = 3
        verdict_label = f"INCLINACIÓN {fav_name} ({fav_line_str})"
        tone = "is-home" if fav_side == "home" else "is-away"
        pill_cls = "is-blue"
        line1 = f"{fav_name} sólido en su condición ({fav_ven_cov:.0f}% cubre AH) sin presión fuerte del no favorito."
        line2 = f"{dog_name} marca Hoy {dog_hoy_str} y ΔMargen {_fmt_signed(delta_margin, 2, 'g')} frente a la línea espejo."
    else:
        score_5 = 2 if (consistency == "DIVERGENCE" or ah_num is None) else 2
        if dir_tot != "NEUTRAL" and dir_ven == dir_tot and fav_side in ("home", "away"):
            pick_side_txt = dog_name if dir_tot == "DOG" else fav_name
            pick_line_txt = dog_line_str if dir_tot == "DOG" else fav_line_str
            verdict_label = f"LIGERO {pick_side_txt} ({pick_line_txt})"
            score_5 = 3
            pill_cls = "is-blue"
        else:
            verdict_label = "NO BET / EQUILIBRADO"
            pill_cls = "is-neutral"
        tone = ""
        line1 = (
            f"Lectura dividida entre {home_name} ({home_ven.get('ah_cover', 0)}/{home_ven.get('ah_decided', 0)} casa) "
            f"y {away_name} ({away_ven.get('ah_cover', 0)}/{away_ven.get('ah_decided', 0)} fuera)."
        )
        line2 = (
            f"No favorito cumple {dog_criteria_met}/4 en Col3"
            + (f" · Regla de 3 ({direct_tot['count']}): {direct_tot['home_better']}-{direct_tot['equal']}-{direct_tot['away_better']}." if direct_tot["count"] else " · Sin ventaja matemática clara.")
        )

    return {
        "verdict_label": verdict_label,
        "score_5": score_5,
        "tone": tone,
        "pill_cls": pill_cls,
        "fav_side": fav_side,
        "fav_name": fav_name,
        "dog_name": dog_name,
        "ancla_inflada": ancla_inflada,
        "value_dog": value_dog,
        "value_fav": value_fav,
        "consistency": consistency,
        "dir_totales": dir_tot,
        "dir_venue": dir_ven,
        "dog_criteria_met": dog_criteria_met,
        "criteria": criteria_list,
        "badges": badges,
        "reasons": [line1, line2],
    }


def _compute_ou_verdict(
    target: Dict[str, Any],
    home_tot: Dict[str, Any],
    home_ven: Dict[str, Any],
    away_tot: Dict[str, Any],
    away_ven: Dict[str, Any],
) -> Dict[str, Any]:
    target_ou = target.get("ou_num")
    ou_disp = target.get("ou") or "-"
    home_name = target.get("home", "Local")
    away_name = target.get("away", "Visitante")

    def _combine_freq(m1: Dict[str, Any], m2: Dict[str, Any]) -> Dict[str, Any]:
        ov = int(m1.get("ou_over_today") or 0) + int(m2.get("ou_over_today") or 0)
        un = int(m1.get("ou_under_today") or 0) + int(m2.get("ou_under_today") or 0)
        pu = int(m1.get("ou_push_today") or 0) + int(m2.get("ou_push_today") or 0)
        dec = ov + un
        pct = round(ov * 100.0 / dec, 1) if dec > 0 else None

        goals_all = [
            int(r["total_goals"])
            for r in ((m1.get("rows") or []) + (m2.get("rows") or []))
            if isinstance(r.get("total_goals"), int)
        ]
        mean_g = round(sum(goals_all) / len(goals_all), 2) if goals_all else None
        med_g = round(float(statistics.median(goals_all)), 2) if goals_all else None

        # Media recortada quitando outlier si uno de los equipos lo dispara
        trimmed_vals = [x for x in (m1.get("trimmed_mean_goals"), m2.get("trimmed_mean_goals")) if x is not None]
        trimmed_mean = round(sum(trimmed_vals) / len(trimmed_vals), 2) if trimmed_vals else mean_g

        return {
            "over": ov,
            "under": un,
            "push": pu,
            "decided": dec,
            "total": dec + pu,
            "pct": pct,
            "mean": mean_g,
            "median": med_g,
            "trimmed_mean": trimmed_mean,
            "str": f"{ov}/{dec}" + (f" ({pu} nulo)" if pu else "") if dec > 0 else "0/0",
        }

    comb_tot = _combine_freq(home_tot, away_tot)
    comb_ven = _combine_freq(home_ven, away_ven)

    # 1. Filtro Anti-Outlier
    outlier_notes: List[str] = []
    outlier_filtered = False
    for label, layer in (
        (f"{home_name} (Tot)", home_tot),
        (f"{home_name} (Casa)", home_ven),
        (f"{away_name} (Tot)", away_tot),
        (f"{away_name} (Fuera)", away_ven),
    ):
        if layer.get("outlier_filtered") and layer.get("outlier_match"):
            outlier_filtered = True
            om = layer["outlier_match"]
            outlier_notes.append(f"{label}: {om['score']} vs {om['rival']} ({om['total_goals']}g)")

    # 2. Veto automático al UNDER: Exp->Real >= +0.70g AND GC >= 2.0 en cualquiera de los dos
    veto_reasons: List[str] = []
    veto_under = False
    for label, layer in (
        (f"{home_name} (Tot)", home_tot),
        (f"{home_name} (Casa)", home_ven),
        (f"{away_name} (Tot)", away_tot),
        (f"{away_name} (Fuera)", away_ven),
    ):
        er = layer.get("exp_to_real_delta")
        gc = layer.get("ga_avg")
        if er is not None and gc is not None and er >= 0.70 and gc >= 2.0 and layer.get("n", 0) >= 2:
            veto_under = True
            veto_reasons.append(f"{label}: Exp→Real +{er:.2f}g y GC {gc:.2f}")

    # 3. Semáforo de Gol Visitante (líneas altas >= 3.5)
    porteria_local_probable = False
    h_gc_home = home_ven.get("ga_avg")
    a_gf_away = away_ven.get("gf_avg")
    if (
        target_ou is not None
        and target_ou >= 3.5
        and h_gc_home is not None
        and a_gf_away is not None
        and home_ven.get("n", 0) >= 2
        and away_ven.get("n", 0) >= 2
        and h_gc_home <= 0.60
        and a_gf_away <= 0.50
    ):
        porteria_local_probable = True

    badges: List[Dict[str, str]] = []
    if outlier_filtered:
        badges.append({
            "text": "⚠️ Outlier filtrado",
            "cls": "is-amber",
            "title": "Un partido aislado infla la media aritmética con frecuencia ≤35%: " + " | ".join(outlier_notes),
        })
    if veto_under:
        badges.append({
            "text": "🚫 Veto Under: alta desviación + fragilidad defensiva",
            "cls": "is-red",
            "title": "Bloquea señales Under: " + " | ".join(veto_reasons),
        })
    if porteria_local_probable:
        badges.append({
            "text": "🔒 Portería Local Probable",
            "cls": "is-blue",
            "title": f"Línea {ou_disp}: {home_name} encaja {h_gc_home:.2f} en casa y {away_name} anota {a_gf_away:.2f} fuera; el Over depende casi en exclusiva del favorito.",
        })

    # Decisión priorizando frecuencia real (Supera >Línea: X/N) sobre media aritmética
    pct_tot = comb_tot["pct"]
    pct_ven = comb_ven["pct"]
    # Si hay suficiente muestra en Casa/Fuera (>= 4 decididos combinados), ponderar 55% L/V + 45% Totales; si no, Totales
    if pct_ven is not None and comb_ven["decided"] >= 4 and pct_tot is not None:
        eff_pct = round(0.55 * pct_ven + 0.45 * pct_tot, 1)
    elif pct_tot is not None:
        eff_pct = pct_tot
    else:
        eff_pct = pct_ven

    eff_median = comb_ven["median"] if (comb_ven["median"] is not None and comb_ven["decided"] >= 4) else comb_tot["median"]
    eff_mean = comb_ven["trimmed_mean"] if outlier_filtered else comb_ven["mean"]
    if eff_mean is None:
        eff_mean = comb_tot["trimmed_mean"] if outlier_filtered else comb_tot["mean"]

    # Evaluar tendencia de ambas capas para Doble Confirmación / Divergencia
    def _ou_dir(pct: Optional[float]) -> str:
        if pct is None:
            return "NEUTRAL"
        if pct >= 58.0:
            return "OVER"
        if pct <= 38.0:
            return "UNDER"
        return "NEUTRAL"

    d_tot = _ou_dir(pct_tot)
    d_ven = _ou_dir(pct_ven)
    if d_tot != "NEUTRAL" and d_tot == d_ven:
        badges.insert(0, {
            "text": "✅ DOBLE CONFIRMACIÓN",
            "cls": "is-up",
            "title": "Frecuencias O/U en Últimos 10 totales y Local/Visitante coinciden.",
        })
    elif d_tot != "NEUTRAL" and d_ven != "NEUTRAL" and d_tot != d_ven:
        badges.insert(0, {
            "text": "⚠️ DIVERGENCIA CASA/FUERA",
            "cls": "is-amber",
            "title": "Frecuencia O/U diverge entre Últimos 10 totales y Local/Visitante.",
        })

    eff_med_str = f"{eff_median:.2f}g" if eff_median is not None else "-"
    eff_mean_str = f"{eff_mean:.2f}g" if eff_mean is not None else "-"

    # Veredicto final respetando Anti-Outlier y Veto Under
    if target_ou is None or eff_pct is None:
        verdict_label = "SIN DATOS O/U"
        score_5 = 1
        tone = ""
        pill_cls = "is-neutral"
        line1 = "No hay suficientes partidos con línea o marcador para evaluar la línea O/U."
        line2 = "Prueba a ampliar la ventana temporal (>6 meses) o quitar el filtro de liga."
    elif eff_pct >= 62.0 and not outlier_filtered:
        score_5 = 5 if (d_tot == "OVER" and d_ven == "OVER" and not porteria_local_probable) else 4
        verdict_label = f"OVER >{ou_disp}"
        tone = "is-strong-over" if score_5 == 5 else "is-over"
        pill_cls = "is-pos"
        line1 = f"Frecuencia >{ou_disp}: Totales {comb_tot['str']} ({pct_tot if pct_tot is not None else '-'}%) · Casa/Fuera {comb_ven['str']} ({pct_ven if pct_ven is not None else '-'}%)."
        line2 = (
            f"Mediana {eff_med_str} · {'Portería local probable: vigilar aporte visitante' if porteria_local_probable else f'Media recortada/real {eff_mean_str}'}."
        )
    elif eff_pct >= 55.0 and not outlier_filtered and (eff_median is None or eff_median >= target_ou):
        score_5 = 3
        verdict_label = f"LIGERO OVER >{ou_disp}"
        tone = "is-over"
        pill_cls = "is-pos"
        line1 = f"Frecuencia favorable al >{ou_disp} ({eff_pct:.0f}% combinado) respaldada por mediana {eff_med_str}."
        line2 = f"Totales {comb_tot['str']} · Casa/Fuera {comb_ven['str']}."
    elif eff_pct <= 36.0:
        if veto_under:
            score_5 = 2
            verdict_label = "NO BET (VETO UNDER)"
            tone = ""
            pill_cls = "is-red"
            line1 = f"Frecuencia baja de Over ({eff_pct:.0f}%), PERO Veto Under activo ({veto_reasons[0]})."
            line2 = "Alta desviación Exp→Real + fragilidad defensiva impiden entrar al Under."
        else:
            score_5 = 5 if (d_tot == "UNDER" and d_ven == "UNDER") else 4
            verdict_label = f"UNDER <{ou_disp}"
            tone = "is-strong-under" if score_5 == 5 else "is-under"
            pill_cls = "is-warn"
            line1 = f"Baja frecuencia de >{ou_disp}: Totales {comb_tot['str']} ({pct_tot if pct_tot is not None else '-'}%) · Casa/Fuera {comb_ven['str']} ({pct_ven if pct_ven is not None else '-'}%)."
            line2 = (
                f"Outlier filtrado ({outlier_notes[0]}): mediana real {eff_med_str}."
                if outlier_filtered
                else f"Mediana {eff_med_str} · Media {eff_mean_str} bajo línea {ou_disp}."
            )
    elif eff_pct <= 44.0 and not veto_under:
        score_5 = 3
        verdict_label = f"LIGERO UNDER <{ou_disp}"
        tone = "is-under"
        pill_cls = "is-warn"
        line1 = f"Frecuencia contenida en >{ou_disp} ({eff_pct:.0f}%): Totales {comb_tot['str']} · Casa/Fuera {comb_ven['str']}."
        line2 = f"Mediana real {eff_med_str}{' (outlier filtrado en muestra)' if outlier_filtered else ''}."
    else:
        score_5 = 2
        verdict_label = "NO BET (VETO UNDER)" if veto_under else "NEUTRO / SIN VENTAJA"
        tone = ""
        pill_cls = "is-red" if veto_under else "is-neutral"
        line1 = f"Frecuencia dividida en >{ou_disp}: Totales {comb_tot['str']} ({pct_tot if pct_tot is not None else '-'}%) · Casa/Fuera {comb_ven['str']} ({pct_ven if pct_ven is not None else '-'}%)."
        line2 = f"Mediana {eff_med_str} · Media {'recortada ' if outlier_filtered else ''}{eff_mean_str}."

    return {
        "verdict_label": verdict_label,
        "score_5": score_5,
        "tone": tone,
        "pill_cls": pill_cls,
        "eff_pct": eff_pct,
        "totales": comb_tot,
        "venue": comb_ven,
        "outlier_filtered": outlier_filtered,
        "outlier_notes": outlier_notes,
        "veto_under": veto_under,
        "veto_reasons": veto_reasons,
        "porteria_local_probable": porteria_local_probable,
        "badges": badges,
        "reasons": [line1, line2],
    }


# ---------------------------------------------------------------------------
# Resumen de texto para "Copiar diagnóstico completo"
# ---------------------------------------------------------------------------

def _build_clipboard_text(payload: Dict[str, Any]) -> str:
    t = payload["target"]
    v_ah = payload["verdict_ah"]
    v_ou = payload["verdict_ou"]
    rad = payload["radiography"]
    tris = payload["triangulations"]
    h2h = payload["h2h_direct"]
    flags = payload["filters"]

    lines: List[str] = [
        f"🧠 TRIANGULACIÓN AUTOMÁTICA AL DÍA — {t['home']} vs {t['away']}",
        f"🏆 {t['league_name']} | 📅 {t['date']} | ID {t['match_id']}",
        f"⚖️ Hándicap: {t['ah']} | ⚽ O/U: {t['ou']} | Filtros: Al día={'SÍ' if flags['al_dia'] else 'NO'}, Liga={'Actual' if flags['same_league'] else 'Todas'}, Ventana={'>6m' if flags['wide_window'] else '≤6m'}",
        "",
        f"▶ VEREDICTO HÁNDICAP ({v_ah['score_5']}/5): {v_ah['verdict_label']}",
        f"  Badges: {', '.join(b['text'] for b in v_ah['badges']) or 'Ninguno'}",
        f"  • {v_ah['reasons'][0]}",
        f"  • {v_ah['reasons'][1]}",
        f"  • Criterios Col3 No Fav ({v_ah['dog_criteria_met']}/4): "
        + " | ".join(f"{'✓' if c['passed'] else '✗'} {c['label']} ({c['value']})" for c in v_ah["criteria"]),
        "",
        f"▶ VEREDICTO GOLES O/U ({v_ou['score_5']}/5): {v_ou['verdict_label']}",
        f"  Badges: {', '.join(b['text'] for b in v_ou['badges']) or 'Ninguno'}",
        f"  • {v_ou['reasons'][0]}",
        f"  • {v_ou['reasons'][1]}",
        "",
        "📊 RADIOGRAFÍA DUAL (Totales vs Local/Visitante):",
    ]

    for team_key, venue_label in (("home", "CASA"), ("away", "FUERA")):
        team_obj = rad[team_key]
        lines.append(f"  [{team_obj['name']}]")
        for layer_k, layer_lbl in (("totales", "Últ.10 Totales"), ("venue", f"Solo {venue_label}")):
            m = team_obj[layer_k]
            lines.append(
                f"    - {layer_lbl} (n={m['n']}): {m['ved_str']} | GF {m['gf_avg'] if m['gf_avg'] is not None else '-'} · GC {m['ga_avg'] if m['ga_avg'] is not None else '-'} | "
                f"AH {m['ah_cover']}/{m['ah_decided']} ({m['ah_cover_pct'] if m['ah_cover_pct'] is not None else '-'}%) | "
                f"Hoy {m['hoy_cover']}/{m['hoy_decided']} ({m['hoy_pct'] if m['hoy_pct'] is not None else '-'}%) | "
                f">{t['ou']} {m['ou_over_today']}/{m['ou_decided_today']} | Ø {m['avg_goals'] if m['avg_goals'] is not None else '-'}g / Med {m['median_goals'] if m['median_goals'] is not None else '-'}g | Exp→Real {_fmt_signed(m['exp_to_real_delta'], 2, 'g')}"
            )

    d_tot = tris["direct_totales"]
    lines.append("")
    lines.append(
        f"🤝 RIVALES COMUNES DIRECTOS (Regla de 3, n={d_tot['count']}): "
        f"+{t['home']} {d_tot['home_better']} · Iguala {d_tot['equal']} · +{t['away']} {d_tot['away_better']} "
        f"(ΔGol {_fmt_signed(d_tot['avg_delta_gol'], 2, 'g')})"
    )

    for mirror_k in ("mirror_home", "mirror_away"):
        mcol = tris[mirror_k]["totales"]
        if mcol.get("available"):
            lines.append(
                f"🪞 {mcol['title']}: {mcol['ref_name']} vs {mcol['eval_name']} (Comunes {mcol['common_count']}: "
                f"▲{mcol['mejora']} ●{mcol['iguala']} ▼{mcol['empeora']}) | ΔCover {_fmt_signed(mcol['delta_cover_pct'], 1, '%')} | ΔMargen {_fmt_signed(mcol['delta_margin'], 2, 'g')}"
            )

    lines.append(
        f"📜 H2H DIRECTO: Mismo estadio ({len(h2h['same_stadium'])}) · Estadio diferente ({len(h2h['other_stadium'])})"
    )
    for row in (h2h["same_stadium"][:3] + h2h["other_stadium"][:2]):
        tag = "Mismo Est." if row["is_same_stadium"] else "Otro Est."
        lines.append(
            f"  - [{tag}] {row['short_date']}: {row['home_team']} {row['score']} {row['away_team']} | AH {row['ah_jump']} ({row['cover_own']}) | O/U {row['ou_jump']}"
        )

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Punto de entrada principal
# ---------------------------------------------------------------------------

def build_triangulacion_payload(
    target_match: Dict[str, Any],
    match_id: str,
    al_dia: bool = True,
    same_league: bool = True,
    wide_window: bool = False,
    force_refresh: bool = False,
    snapshot_only: bool = False,
) -> Dict[str, Any]:
    bundle = _fetch_raw_bundle(
        target_match=target_match,
        match_id=match_id,
        al_dia=al_dia,
        force_refresh=force_refresh,
        snapshot_only=snapshot_only,
    )

    target = bundle["target"]
    target_ou = target.get("ou_num")
    home_exig = target.get("home_target_ah")
    away_exig = target.get("away_target_ah")
    raw = bundle["raw_rows"]

    # Capas duales para Home, Away y Rivales Espejo
    h_tot_layer = _filter_layer_rows(raw["home"], None, same_league, wide_window, limit=10)
    h_ven_layer = _filter_layer_rows(raw["home"], "home", same_league, wide_window, limit=10)
    a_tot_layer = _filter_layer_rows(raw["away"], None, same_league, wide_window, limit=10)
    a_ven_layer = _filter_layer_rows(raw["away"], "away", same_league, wide_window, limit=10)

    # Rivales espejo: en su última visita/visita espejo
    # Prev Home Rival jugó Fuera en el último partido en casa del Local -> comparar vs Visitante (Fuera)
    # Prev Away Rival jugó en Casa en el último partido fuera del Visitante -> comparar vs Local (Casa)
    mh_tot_layer = _filter_layer_rows(raw["mirror_home"], None, same_league, wide_window, limit=10)
    mh_ven_layer = _filter_layer_rows(raw["mirror_home"], "away", same_league, wide_window, limit=10)
    ma_tot_layer = _filter_layer_rows(raw["mirror_away"], None, same_league, wide_window, limit=10)
    ma_ven_layer = _filter_layer_rows(raw["mirror_away"], "home", same_league, wide_window, limit=10)

    home_tot = _compute_team_layer_metrics(h_tot_layer, home_exig, target_ou)
    home_ven = _compute_team_layer_metrics(h_ven_layer, home_exig, target_ou)
    away_tot = _compute_team_layer_metrics(a_tot_layer, away_exig, target_ou)
    away_ven = _compute_team_layer_metrics(a_ven_layer, away_exig, target_ou)

    mh_info = bundle["mirror_home_info"]
    ma_info = bundle["mirror_away_info"]
    mh_tot = _compute_team_layer_metrics(mh_tot_layer, None, target_ou)
    mh_ven = _compute_team_layer_metrics(mh_ven_layer, None, target_ou)
    ma_tot = _compute_team_layer_metrics(ma_tot_layer, None, target_ou)
    ma_ven = _compute_team_layer_metrics(ma_ven_layer, None, target_ou)

    # Triangulación 1: Rivales Comunes Directos
    direct_tot = _build_direct_common_rivals(
        home_tot["rows"], away_tot["rows"], target.get("ah_num"), target_ou, target["home"], target["away"]
    )
    direct_ven = _build_direct_common_rivals(
        home_ven["rows"], away_ven["rows"], target.get("ah_num"), target_ou, target["home"], target["away"]
    )

    # Triangulación 2: Espejo del Local (Prev Home Rival vs Visitante Actual)
    mirror_home_tot = _build_mirror_col3(
        "Espejo del Local (Prev Home Rival vs Visitante Actual)",
        mh_info.get("rival_name", ""),
        mh_tot,
        target["away"],
        away_tot,
        mh_info,
        target_ou,
    )
    mirror_home_ven = _build_mirror_col3(
        "Espejo del Local · Condición Fuera",
        mh_info.get("rival_name", ""),
        mh_ven,
        target["away"],
        away_ven,
        mh_info,
        target_ou,
    )

    # Triangulación 3: Espejo del Visitante (Prev Away Rival vs Local Actual)
    mirror_away_tot = _build_mirror_col3(
        "Espejo del Visitante (Prev Away Rival vs Local Actual)",
        ma_info.get("rival_name", ""),
        ma_tot,
        target["home"],
        home_tot,
        ma_info,
        target_ou,
    )
    mirror_away_ven = _build_mirror_col3(
        "Espejo del Visitante · Condición Casa",
        ma_info.get("rival_name", ""),
        ma_ven,
        target["home"],
        home_ven,
        ma_info,
        target_ou,
    )

    # Triangulación 4: H2H Directo
    h2h_direct = _build_h2h_direct(bundle.get("h2h_history") or [], target.get("ah_num"), target_ou)

    # Veredicto Automático
    verdict_ah = _compute_handicap_verdict(
        target=target,
        home_tot=home_tot,
        home_ven=home_ven,
        away_tot=away_tot,
        away_ven=away_ven,
        mirror_home_tot=mirror_home_tot,
        mirror_home_ven=mirror_home_ven,
        mirror_away_tot=mirror_away_tot,
        mirror_away_ven=mirror_away_ven,
        direct_tot=direct_tot,
        direct_ven=direct_ven,
    )
    verdict_ou = _compute_ou_verdict(
        target=target,
        home_tot=home_tot,
        home_ven=home_ven,
        away_tot=away_tot,
        away_ven=away_ven,
    )

    any_low_sample = any([
        home_tot["low_sample"],
        home_ven["low_sample"],
        away_tot["low_sample"],
        away_ven["low_sample"],
    ])
    any_can_widen = any([
        home_tot["can_widen"],
        home_ven["can_widen"],
        away_tot["can_widen"],
        away_ven["can_widen"],
    ])

    payload = {
        "status": "ok",
        "target": target,
        "filters": {
            "al_dia": bool(al_dia),
            "same_league": bool(same_league),
            "wide_window": bool(wide_window),
            "cutoff_date": bundle["cutoff_date"],
            "snapshot_only": bundle["snapshot_only"],
            "any_low_sample": any_low_sample,
            "any_can_widen": any_can_widen,
        },
        "verdict_ah": verdict_ah,
        "verdict_ou": verdict_ou,
        "radiography": {
            "home": {
                "name": target["home"],
                "rank": target.get("home_rank", ""),
                "totales": home_tot,
                "venue": home_ven,
            },
            "away": {
                "name": target["away"],
                "rank": target.get("away_rank", ""),
                "totales": away_tot,
                "venue": away_ven,
            },
        },
        "triangulations": {
            "direct_totales": direct_tot,
            "direct_venue": direct_ven,
            "mirror_home": {
                "totales": mirror_home_tot,
                "venue": mirror_home_ven,
            },
            "mirror_away": {
                "totales": mirror_away_tot,
                "venue": mirror_away_ven,
            },
        },
        "h2h_direct": h2h_direct,
    }
    payload["clipboard_text"] = _build_clipboard_text(payload)
    return payload
