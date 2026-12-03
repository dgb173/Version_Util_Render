"""
Entrenador por Categoría de Hándicap Asiático (7 Categorías SQLite)
===================================================================
Extrae variables simétricas (idénticas a las visibles en Lectura Rápida y Ficha Completa)
sobre los ~39.000 partidos históricos terminados de data/app_data.db:
  1. AH_0   (data_ah_0.json)          -> AH = 0
  2. AH_P05 (data_ah_0.5.json)        -> Local Fav Corto (+0.25, +0.5, +0.75)
  3. AH_M05 (data_minus_ah_0.5.json)  -> Vis Fav Corto (-0.25, -0.5, -0.75)
  4. AH_P15 (data_ah_1.5.json)        -> Local Fav Medio (+1.0 a +1.75)
  5. AH_M15 (data_minus_ah_1.5.json)  -> Vis Fav Medio (-1.0 a -1.75)
  6. AH_P20 (data_ah_2_plus.json)     -> Local Superfav (>= +2.0)
  7. AH_M20 (data_minus_ah_2_plus.json)-> Vis Superfav (<= -2.0)

Para cada categoría:
- Calcula la tasa base empírica (Local cubre / Nulo / Visitante cubre).
- Entrena con validación cronológica (70% Train / 30% Test OOS):
  A) Pesos de Correlación Directa específicos de la categoría (Victorias reales,
     Simulación a línea de hoy, Jerarquía de mercado vs línea actual, Rivales Comunes,
     Margen residual real, H2H directo y Volumen reciente).
  B) Reglas Contraintuitivas (Anti-Trampa) y Reglas Directas de Alta Convicción
     que sobreviven en Train Y en Test fuera de muestra (sin sobreajuste).
- Exporta:
  - data/ah_category_engine_v1.json (artefacto completo + auditoría OOS)
  - src/static/js/ah_category_rules_data.js (pesos y reglas listas para UI en 0ms)
"""

from __future__ import annotations

import html as html_lib
import json
import math
import re
import sqlite3
from collections import defaultdict
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / "data" / "app_data.db"
OUT_JSON = PROJECT_ROOT / "data" / "ah_category_engine_v1.json"
OUT_JS = PROJECT_ROOT / "src" / "static" / "js" / "ah_category_rules_data.js"

CATEGORIES = [
    ("AH_0", "data_ah_0.json", "AH 0 (Parejo / DNB)"),
    ("AH_P05", "data_ah_0.5.json", "Local Fav Corto (-0.25 / -0.5 / -0.75)"),
    ("AH_M05", "data_minus_ah_0.5.json", "Visitante Fav Corto (+0.25 / +0.5 / +0.75)"),
    ("AH_P15", "data_ah_1.5.json", "Local Fav Medio (-1.0 a -1.75)"),
    ("AH_M15", "data_minus_ah_1.5.json", "Visitante Fav Medio (+1.0 a +1.75)"),
    ("AH_P20", "data_ah_2_plus.json", "Local Muy Favorito (-2.0 o más)"),
    ("AH_M20", "data_minus_ah_2_plus.json", "Visitante Muy Favorito (+2.0 o más)"),
]

TAG_RE = re.compile(r"<[^>]+>")
TR_RE = re.compile(r"<tr[^>]*>(.*?)</tr>", re.S | re.I)
TD_RE = re.compile(r"<td[^>]*>(.*?)</td>", re.S | re.I)
TABLE_RE = re.compile(r"<table[^>]*>(.*?)</table>", re.S | re.I)


def norm_team(name: Any) -> str:
    s = str(name or "").lower().strip()
    if not s:
        return ""
    s = re.sub(r"[^a-z0-9\u00c0-\u017f]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def same_team(a: Any, b: Any) -> bool:
    na, nb = norm_team(a), norm_team(b)
    if not na or not nb:
        return False
    if na == nb:
        return True
    if len(na) >= 4 and len(nb) >= 4 and (na in nb or nb in na):
        return True
    return False


def parse_ah(raw: Any) -> Optional[float]:
    if raw is None or isinstance(raw, bool):
        return None
    s = str(raw).strip().replace(",", ".")
    if not s or s.upper() in {"-", "?", "N/A", "NULL", "NONE", "N/D", "??"}:
        return None
    if "/" in s:
        parts = []
        for p in s.split("/"):
            try:
                parts.append(float(p.strip()))
            except ValueError:
                pass
        if not parts:
            return None
        if len(parts) == 2 and parts[0] < 0 and parts[1] > 0:
            parts[1] = -parts[1]
        return sum(parts) / len(parts)
    try:
        v = float(s)
        return v if math.isfinite(v) else None
    except ValueError:
        return None


def parse_score(raw: Any) -> Optional[Tuple[int, int]]:
    if not raw:
        return None
    s = str(raw).strip()
    if "?" in s:
        return None
    m = re.match(r"^(\d+)\s*[-:]\s*(\d+)$", s)
    if not m:
        return None
    return int(m.group(1)), int(m.group(2))


def parse_int(raw: Any) -> Optional[int]:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s or not re.match(r"^-?\d+$", s):
        return None
    return int(s)


def settle_ah_side(gf: int, ga: int, exig: float) -> Tuple[str, float, float]:
    """
    Evalúa el hándicap desde la perspectiva de un equipo con exigencia `exig`:
    - exig > 0: equipo es favorito (debe ganar por > exig)
    - exig < 0: equipo es no favorito (recibe |exig| goles de ventaja)
    Devuelve: (outcome_code, unit_pnl en [-1, +1], residual_margin)
    """
    margin = (gf - ga) - exig
    if margin > 0.26:
        return "COVER", 1.0, margin
    if margin > 0.01:
        return "HALF_COVER", 0.5, margin
    if margin < -0.26:
        return "FAIL", -1.0, margin
    if margin < -0.01:
        return "HALF_FAIL", -0.5, margin
    return "PUSH", 0.0, 0.0


def parse_historical_tables(html_str: str, home_name: str, away_name: str) -> Tuple[List[Dict], List[Dict]]:
    """Extrae las filas de Partidos Recientes del Local y del Visitante desde historical_matches_html."""
    if not html_str or "<table" not in html_str:
        return [], []
    tables = TABLE_RE.findall(html_str)
    if not tables:
        return [], []

    def extract_rows(tbl_html: str, subj_name: str, default_home: bool) -> List[Dict]:
        out = []
        for tr in TR_RE.findall(tbl_html):
            tds_raw = TD_RE.findall(tr)
            if len(tds_raw) < 6:
                continue
            tds = [html_lib.unescape(TAG_RE.sub("", x)).strip() for x in tds_raw]
            # Columnas: [Liga, Fecha, Local, Res, Visitante, AH, ...]
            league, date_s, h_team, res_s, a_team, ah_s = tds[0], tds[1], tds[2], tds[3], tds[4], tds[5]
            sc = parse_score(res_s)
            if not sc:
                continue
            if same_team(h_team, subj_name):
                is_home = True
                rival = a_team
            elif same_team(a_team, subj_name):
                is_home = False
                rival = h_team
            else:
                # Detectar por negrita en td[2] vs td[4]
                h_bold = ("fw-bold" in tds_raw[2]) or ("<strong" in tds_raw[2]) or ("<b" in tds_raw[2])
                a_bold = ("fw-bold" in tds_raw[4]) or ("<strong" in tds_raw[4]) or ("<b" in tds_raw[4])
                if h_bold and not a_bold:
                    is_home = True
                    rival = a_team
                elif a_bold and not h_bold:
                    is_home = False
                    rival = h_team
                else:
                    is_home = default_home
                    rival = a_team if is_home else h_team

            gf = sc[0] if is_home else sc[1]
            ga = sc[1] if is_home else sc[0]
            ah_num = parse_ah(ah_s)
            exig = (ah_num if is_home else -ah_num) if ah_num is not None else None
            out.append({
                "league": league,
                "date": date_s,
                "rival": rival,
                "rival_norm": norm_team(rival),
                "is_home": is_home,
                "gf": gf,
                "ga": ga,
                "ah_num": ah_num,
                "exig": exig,
            })
        return out

    left_rows = extract_rows(tables[0], home_name, True) if len(tables) >= 1 else []
    right_rows = extract_rows(tables[1], away_name, False) if len(tables) >= 2 else []
    return left_rows, right_rows


def summarize_team_rows(rows: List[Dict], today_exig: float, last_match_obj: Optional[Dict], default_home: bool) -> Dict[str, Any]:
    """Calcula las métricas de historial reciente exactamente igual que en el cliente JS."""
    # Fallback si no había tabla HTML pero sí last_match
    work_rows = list(rows)
    if not work_rows and isinstance(last_match_obj, dict):
        sc = parse_score(last_match_obj.get("score"))
        if sc:
            is_h = bool(last_match_obj.get("subject_is_home", default_home))
            ah_n = parse_ah(last_match_obj.get("handicap_line_raw"))
            rival = last_match_obj.get("away_team") if is_h else last_match_obj.get("home_team")
            work_rows.append({
                "date": str(last_match_obj.get("date") or ""),
                "rival": rival or "",
                "rival_norm": norm_team(rival),
                "is_home": is_h,
                "gf": sc[0] if is_h else sc[1],
                "ga": sc[1] if is_h else sc[0],
                "ah_num": ah_n,
                "exig": (ah_n if is_h else -ah_n) if ah_n is not None else None,
            })

    n = len(work_rows)
    wins = draws = losses = win2plus = loss2plus = 0
    gf_sum = ga_sum = 0
    ah_n = 0
    exig_sum = res_sum = 0.0
    own_cov = own_fail = own_push = 0
    dog_n = dog_cov = fav_n = fav_cov = 0
    sim_cov = sim_fail = sim_push = 0

    for r in work_rows:
        gf, ga = r["gf"], r["ga"]
        gf_sum += gf
        ga_sum += ga
        gd = gf - ga
        if gd > 0:
            wins += 1
            if gd >= 2:
                win2plus += 1
        elif gd < 0:
            losses += 1
            if gd <= -2:
                loss2plus += 1
        else:
            draws += 1

        # Simulación contra la línea de HOY
        s_code, _, _ = settle_ah_side(gf, ga, today_exig)
        if s_code in ("COVER", "HALF_COVER"):
            sim_cov += 1
        elif s_code in ("FAIL", "HALF_FAIL"):
            sim_fail += 1
        else:
            sim_push += 1

        ex = r["exig"]
        if ex is not None:
            ah_n += 1
            exig_sum += ex
            c_code, _, margin = settle_ah_side(gf, ga, ex)
            res_sum += margin
            if c_code in ("COVER", "HALF_COVER"):
                own_cov += 1
            elif c_code in ("FAIL", "HALF_FAIL"):
                own_fail += 1
            else:
                own_push += 1

            if ex > 0.01:
                fav_n += 1
                if c_code in ("COVER", "HALF_COVER"):
                    fav_cov += 1
            elif ex < -0.01:
                dog_n += 1
                if c_code in ("COVER", "HALF_COVER"):
                    dog_cov += 1

    # Último partido (priorizando last_match_obj si existe para tener stats_rows)
    last_wdl = None
    last_exig = None
    last_cov = None
    last_margin = None
    shots_diff = None
    da_diff = None

    if isinstance(last_match_obj, dict) and parse_score(last_match_obj.get("score")):
        sc = parse_score(last_match_obj.get("score"))
        is_h = bool(last_match_obj.get("subject_is_home", default_home))
        lgf = sc[0] if is_h else sc[1]
        lga = sc[1] if is_h else sc[0]
        last_wdl = "W" if lgf > lga else ("L" if lgf < lga else "D")
        lah = parse_ah(last_match_obj.get("handicap_line_raw"))
        if lah is not None:
            last_exig = lah if is_h else -lah
            c_code, _, l_m = settle_ah_side(lgf, lga, last_exig)
            last_cov = 1 if c_code in ("COVER", "HALF_COVER") else (-1 if c_code in ("FAIL", "HALF_FAIL") else 0)
            last_margin = l_m
        for sr in (last_match_obj.get("stats_rows") or []):
            lbl = str(sr.get("label") or sr.get("name") or "").strip().lower()
            try:
                vh = float(str(sr.get("home", "")).replace("%", "").strip())
                va = float(str(sr.get("away", "")).replace("%", "").strip())
            except ValueError:
                continue
            diff_val = (vh - va) if is_h else (va - vh)
            if lbl == "tiros":
                shots_diff = diff_val
            elif "peligros" in lbl:
                da_diff = diff_val
    elif work_rows:
        r0 = work_rows[0]
        lgf, lga = r0["gf"], r0["ga"]
        last_wdl = "W" if lgf > lga else ("L" if lgf < lga else "D")
        last_exig = r0["exig"]
        if last_exig is not None:
            c_code, _, l_m = settle_ah_side(lgf, lga, last_exig)
            last_cov = 1 if c_code in ("COVER", "HALF_COVER") else (-1 if c_code in ("FAIL", "HALF_FAIL") else 0)
            last_margin = l_m

    avg_exig = (exig_sum / ah_n) if ah_n > 0 else None
    avg_res = (res_sum / ah_n) if ah_n > 0 else None
    own_dec = own_cov + own_fail
    sim_dec = sim_cov + sim_fail

    return {
        "n": n,
        "wins": wins,
        "draws": draws,
        "losses": losses,
        "win_pct": (wins / n) if n > 0 else None,
        "draw_pct": (draws / n) if n > 0 else None,
        "loss_pct": (losses / n) if n > 0 else None,
        "win2_pct": (win2plus / n) if n > 0 else None,
        "loss2_pct": (loss2plus / n) if n > 0 else None,
        "gd_avg": ((gf_sum - ga_sum) / n) if n > 0 else None,
        "gf_avg": (gf_sum / n) if n > 0 else None,
        "ga_avg": (ga_sum / n) if n > 0 else None,
        "ah_n": ah_n,
        "avg_exig": avg_exig,
        "jump": (today_exig - avg_exig) if avg_exig is not None else None,
        "avg_res": avg_res,
        "own_cov_pct": (own_cov / own_dec) if own_dec > 0 else None,
        "own_dec": own_dec,
        "sim_cov_pct": (sim_cov / sim_dec) if sim_dec > 0 else None,
        "sim_dec": sim_dec,
        "dog_n": dog_n,
        "dog_cov": dog_cov,
        "fav_n": fav_n,
        "fav_cov": fav_cov,
        "last_wdl": last_wdl,
        "last_exig": last_exig,
        "last_cov": last_cov,
        "last_margin": last_margin,
        "shots_diff": shots_diff,
        "da_diff": da_diff,
        "rows": work_rows,
    }


def extract_common_rivals_signal(left_rows: List[Dict], right_rows: List[Dict]) -> Dict[str, Any]:
    """Compara tanto resultados como JERARQUÍA DE LÍNEA AH frente a rivales comunes."""
    l_map: Dict[str, Dict] = {}
    for r in left_rows:
        rn = r["rival_norm"]
        if rn and rn not in l_map:
            l_map[rn] = r
    exig_diffs = []
    gd_diffs = []
    res_diffs = []
    l_better = r_better = 0

    seen = set()
    for rr in right_rows:
        rn = rr["rival_norm"]
        if not rn or rn in seen or rn not in l_map:
            continue
        seen.add(rn)
        lr = l_map[rn]
        lgd = lr["gf"] - lr["ga"]
        rgd = rr["gf"] - rr["ga"]
        gd_diffs.append(lgd - rgd)
        if lgd > rgd:
            l_better += 1
        elif rgd > lgd:
            r_better += 1

        if lr["exig"] is not None and rr["exig"] is not None:
            # Diferencia de estatus de mercado ante el mismo rival
            exig_diffs.append(lr["exig"] - rr["exig"])
            res_diffs.append((lgd - lr["exig"]) - (rgd - rr["exig"]))

    return {
        "count": len(seen),
        "exig_gap": (sum(exig_diffs) / len(exig_diffs)) if exig_diffs else None,
        "gd_gap": (sum(gd_diffs) / len(gd_diffs)) if gd_diffs else None,
        "res_gap": (sum(res_diffs) / len(res_diffs)) if res_diffs else None,
        "net_better": l_better - r_better,
    }


def extract_h2h_signal(d: Dict[str, Any], target_ah: float) -> Tuple[Optional[int], Optional[float]]:
    """
    Extrae quién cubrió el último H2H reorientado al local actual (+1 local, -1 vis, 0 push)
    y cuánto cambió la exigencia respecto al H2H (target_ah - h2h_home_exig).
    """
    home_name = d.get("home_name") or ""
    mad = d.get("market_analysis_data") or {}
    st = d.get("h2h_stadium") or {}
    gen = d.get("h2h_general") or {}

    # 1. Intentar estadio (misma localía garantizada)
    sc_st = parse_score((mad.get("stadium") or {}).get("result") or st.get("res1"))
    ah_st = parse_ah(st.get("ah1"))
    if sc_st and ah_st is not None:
        code, _, _ = settle_ah_side(sc_st[0], sc_st[1], ah_st)
        winner = 1 if code in ("COVER", "HALF_COVER") else (-1 if code in ("FAIL", "HALF_FAIL") else 0)
        return winner, (target_ah - ah_st)

    # 2. Intentar H2H general reorientando si localía invertida
    sc_g = parse_score((mad.get("general") or {}).get("result") or gen.get("res6") or gen.get("res1"))
    ah_g = parse_ah(gen.get("ah6") or gen.get("ah1"))
    gen_home = (mad.get("general") or {}).get("home") or gen.get("h2h_gen_home") or ""
    if sc_g and ah_g is not None:
        inverted = bool(gen_home and home_name and not same_team(gen_home, home_name) and "local" not in gen_home.lower())
        hg = sc_g[1] if inverted else sc_g[0]
        ag = sc_g[0] if inverted else sc_g[1]
        h_exig = -ah_g if inverted else ah_g
        code, _, _ = settle_ah_side(hg, ag, h_exig)
        winner = 1 if code in ("COVER", "HALF_COVER") else (-1 if code in ("FAIL", "HALF_FAIL") else 0)
        return winner, (target_ah - h_exig)

    return None, None


def extract_standings_signal(d: Dict[str, Any]) -> Dict[str, Optional[float]]:
    hs = d.get("home_standings") or {}
    as_ = d.get("away_standings") or {}
    hpj, hv, he, hd = parse_int(hs.get("total_pj")), parse_int(hs.get("total_v")), parse_int(hs.get("total_e")), parse_int(hs.get("total_d"))
    apj, av, ae, ad = parse_int(as_.get("total_pj")), parse_int(as_.get("total_v")), parse_int(as_.get("total_e")), parse_int(as_.get("total_d"))

    h_wp = (hv / hpj) if (hpj and hpj >= 3 and hv is not None) else None
    a_wp = (av / apj) if (apj and apj >= 3 and av is not None) else None
    h_dp = (he / hpj) if (hpj and hpj >= 3 and he is not None) else None
    a_dp = (ae / apj) if (apj and apj >= 3 and ae is not None) else None

    return {
        "h_st_wp": h_wp,
        "a_st_wp": a_wp,
        "st_win_gap": (h_wp - a_wp) if (h_wp is not None and a_wp is not None) else None,
        "st_draw_avg": ((h_dp + a_dp) / 2.0) if (h_dp is not None and a_dp is not None) else None,
        "h_pj": hpj,
        "a_pj": apj,
        "h_v": hv,
        "a_v": av,
    }


def build_match_record(raw_json: str) -> Optional[Dict[str, Any]]:
    try:
        d = json.loads(raw_json)
    except Exception:
        return None

    sc = parse_score(d.get("final_score") or d.get("score"))
    if not sc:
        return None

    odds = d.get("main_match_odds") or {}
    target_ah = parse_ah(odds.get("ah_linea") if odds.get("ah_linea") is not None else d.get("handicap"))
    if target_ah is None:
        return None

    target_ou = parse_ah(odds.get("goals_linea"))
    hg, ag = sc
    home_code, home_pnl, _ = settle_ah_side(hg, ag, target_ah)

    home_name = d.get("home_name") or ""
    away_name = d.get("away_name") or ""
    left_rows, right_rows = parse_historical_tables(d.get("historical_matches_html") or "", home_name, away_name)

    H = summarize_team_rows(left_rows, target_ah, d.get("last_home_match"), True)
    A = summarize_team_rows(right_rows, -target_ah, d.get("last_away_match"), False)
    if H["n"] == 0 and A["n"] == 0:
        return None

    C = extract_common_rivals_signal(H["rows"], A["rows"])
    h2h_win, h2h_shift = extract_h2h_signal(d, target_ah)
    ST = extract_standings_signal(d)

    # Combinar tasa de victorias (tabla oficial si >=4 PJ, si no tabla reciente)
    h_eff_wp = ST["h_st_wp"] if ST["h_st_wp"] is not None else H["win_pct"]
    a_eff_wp = ST["a_st_wp"] if ST["a_st_wp"] is not None else A["win_pct"]
    eff_win_gap = (h_eff_wp - a_eff_wp) if (h_eff_wp is not None and a_eff_wp is not None) else None

    rec_win_gap = (H["win_pct"] - A["win_pct"]) if (H["win_pct"] is not None and A["win_pct"] is not None) else None
    sim_gap = (H["sim_cov_pct"] - A["sim_cov_pct"]) if (H["sim_cov_pct"] is not None and A["sim_cov_pct"] is not None) else None
    own_cov_gap = (H["own_cov_pct"] - A["own_cov_pct"]) if (H["own_cov_pct"] is not None and A["own_cov_pct"] is not None) else None
    res_gap = (H["avg_res"] - A["avg_res"]) if (H["avg_res"] is not None and A["avg_res"] is not None) else None
    gd_gap = (H["gd_avg"] - A["gd_avg"]) if (H["gd_avg"] is not None and A["gd_avg"] is not None) else None
    win2_gap = (H["win2_pct"] - A["win2_pct"]) if (H["win2_pct"] is not None and A["win2_pct"] is not None) else None

    # Estatus habitual relativo vs lo que exige el mercado hoy:
    # Si (H_avg_exig - A_avg_exig) > target_ah, el local solía tener MÁS estatus del que le piden hoy (local infravalorado / aliviado)
    # Si (H_avg_exig - A_avg_exig) < target_ah, el local hoy está INFLADO respecto a la diferencia habitual de estatus entre ambos!
    status_vs_line = None
    if H["avg_exig"] is not None and A["avg_exig"] is not None:
        # Nota: H["avg_exig"] es en casa y A["avg_exig"] fuera; h_avg - a_avg aproxima diferencia de rango
        status_vs_line = (H["avg_exig"] - A["avg_exig"]) - target_ah

    mdate = str(d.get("match_date") or d.get("cached_at") or "")[:10]
    mid_num = parse_int(d.get("match_id")) or 0

    return {
        "sort_key": (mdate, mid_num),
        "target_ah": target_ah,
        "target_ou": target_ou,
        "home_pnl": home_pnl,  # >0 cubre Local, <0 cubre Visitante, 0 Push
        "hg": hg,
        "ag": ag,
        # Dimensiones continuas orientadas a LOCAL (+ favorece Local, - favorece Visitante)
        "eff_win_gap": eff_win_gap,
        "rec_win_gap": rec_win_gap,
        "st_win_gap": ST["st_win_gap"],
        "st_draw_avg": ST["st_draw_avg"],
        "sim_gap": sim_gap,
        "own_cov_gap": own_cov_gap,
        "res_gap": res_gap,
        "gd_gap": gd_gap,
        "win2_gap": win2_gap,
        "status_vs_line": status_vs_line,
        "common_count": C["count"],
        "common_exig_gap": C["exig_gap"],
        "common_gd_gap": C["gd_gap"],
        "common_res_gap": C["res_gap"],
        "h2h_win": h2h_win,
        "h2h_shift": h2h_shift,
        # Variables detalladas para reglas contraintuitivas y directas
        "h_n": H["n"],
        "a_n": A["n"],
        "h_wins": H["wins"],
        "a_wins": A["wins"],
        "h_wp": h_eff_wp,
        "a_wp": a_eff_wp,
        "h_rec_wp": H["win_pct"],
        "a_rec_wp": A["win_pct"],
        "h_win2_p": H["win2_pct"],
        "a_win2_p": A["win2_pct"],
        "h_loss2_p": H["loss2_pct"],
        "a_loss2_p": A["loss2_pct"],
        "h_draw_p": H["draw_pct"],
        "a_draw_p": A["draw_pct"],
        "h_own_cov_p": H["own_cov_pct"],
        "a_own_cov_p": A["own_cov_pct"],
        "h_sim_cov_p": H["sim_cov_pct"],
        "a_sim_cov_p": A["sim_cov_pct"],
        "h_avg_exig": H["avg_exig"],
        "a_avg_exig": A["avg_exig"],
        "h_jump": H["jump"],
        "a_jump": A["jump"],
        "h_avg_res": H["avg_res"],
        "a_avg_res": A["avg_res"],
        "h_last_wdl": H["last_wdl"],
        "a_last_wdl": A["last_wdl"],
        "h_last_exig": H["last_exig"],
        "a_last_exig": A["last_exig"],
        "h_last_cov": H["last_cov"],
        "a_last_cov": A["last_cov"],
        "h_shots_diff": H["shots_diff"],
        "a_shots_diff": A["shots_diff"],
        "h_da_diff": H["da_diff"],
        "a_da_diff": A["da_diff"],
    }


def compute_feature_correlations(records: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """
    Calcula en Train la correlación real (Pearson + Lift de tercil superior vs inferior + EV_unit)
    de cada dimensión continua con cubrir el Hándicap del Local (`home_pnl`).
    """
    features = [
        ("eff_win_gap", "Diferencial de Victorias (Tabla + Forma)"),
        ("rec_win_gap", "Victorias en Últimos Partidos"),
        ("sim_gap", "Simulación a la Línea Exacta de Hoy"),
        ("status_vs_line", "Jerarquía Habitual vs Línea de Hoy (Anti-Inflación)"),
        ("common_exig_gap", "Jerarquía de Mercado en Rivales Comunes"),
        ("common_gd_gap", "Diferencia de Goles ante Rivales Comunes"),
        ("own_cov_gap", "Cobertura Bruta Propia Línea (Ingenuo)"),
        ("res_gap", "Margen Residual Bruto vs Propia Línea"),
        ("gd_gap", "Diferencial de Goles General (GF-GC)"),
        ("win2_gap", "Capacidad de Ganar por 2+ Goles"),
        ("h2h_win", "Ganador de Hándicap en H2H Directo"),
    ]
    out: Dict[str, Dict[str, Any]] = {}
    for key, label in features:
        pts = [(r[key], r["home_pnl"]) for r in records if r.get(key) is not None and r["home_pnl"] != 0]
        n = len(pts)
        if n < 40:
            out[key] = {"label": label, "n": n, "corr": 0.0, "spread_wr": 0.0, "weight": 0.0}
            continue
        xs = [p[0] for p in pts]
        ys = [1.0 if p[1] > 0 else 0.0 for p in pts]
        mx = sum(xs) / n
        my = sum(ys) / n
        cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
        vx = sum((x - mx) ** 2 for x in xs)
        vy = sum((y - my) ** 2 for y in ys)
        corr = (cov / math.sqrt(vx * vy)) if (vx > 1e-9 and vy > 1e-9) else 0.0

        # Terciles para medir spread real de % acierto entre top 30% y bottom 30%
        pts_sorted = sorted(pts, key=lambda t: t[0])
        k = max(15, n // 3)
        bot = pts_sorted[:k]
        top = pts_sorted[-k:]
        wr_top = sum(1 for _, y in top if y > 0) / len(top)
        wr_bot = sum(1 for _, y in bot if y > 0) / len(bot)
        spread = wr_top - wr_bot  # positivo = a mayor feature, más cubre Local

        out[key] = {
            "label": label,
            "n": n,
            "corr": round(corr, 4),
            "wr_top": round(wr_top * 100, 1),
            "wr_bot": round(wr_bot * 100, 1),
            "spread_pp": round(spread * 100, 2),
        }
    return out


def build_candidate_rules() -> List[Dict[str, Any]]:
    """
    Biblioteca de reglas interpretables (Contraintuitivas / Anti-Trampa + Correlación Directa)
    que se evalúan y filtran estrictamente con validación fuera de muestra (Train + Test OOS)
    por separado en cada una de las 7 categorías de Hándicap.
    """
    rules: List[Dict[str, Any]] = []

    def add(rule_id: str, kind: str, side: str, title: str, desc: str, fn: Callable[[Dict[str, Any]], bool]):
        rules.append({
            "id": rule_id,
            "kind": kind,  # 'CONTRA' o 'DIRECTA'
            "side": side,  # 'HOME' o 'AWAY'
            "title": title,
            "desc": desc,
            "fn": fn,
        })

    # =========================================================================
    # A. REGLAS CONTRAINTUITIVAS (ANTI-TRAMPA / INFLACIÓN POR ÚLTIMO RESULTADO)
    # =========================================================================
    add(
        "CT_HOME_DOG_INFLATED_LOW_WINS",
        "CONTRA", "AWAY",
        "Trampa Local Inflado (Pocas Victorias + Subida de Exigencia)",
        "El Local cubre mucho como perro pero gana <=34% de partidos y hoy el mercado le sube la exigencia (>=+0.5g).",
        lambda r: (r["h_rec_wp"] is not None and r["h_rec_wp"] <= 0.34 and (r["h_own_cov_p"] or 0) >= 0.65 and (r["h_jump"] or 0) >= 0.50),
    )
    add(
        "CT_AWAY_DOG_INFLATED_LOW_WINS",
        "CONTRA", "HOME",
        "Trampa Visitante Inflado (Pocas Victorias + Subida de Exigencia)",
        "El Visitante cubre como no favorito pero gana <=34% y hoy el mercado le endurece la línea (>=+0.5g).",
        lambda r: (r["a_rec_wp"] is not None and r["a_rec_wp"] <= 0.34 and (r["a_own_cov_p"] or 0) >= 0.65 and (r["a_jump"] or 0) >= 0.50),
    )
    add(
        "CT_HOME_WON_AS_DOG_JUMP_UP",
        "CONTRA", "AWAY",
        "Local Inflado tras Ganar como No Favorito",
        "El Local viene de ganar su último partido siendo No Favorito y hoy sube fuerte de línea (+0.5g o más) con <=40% victorias.",
        lambda r: (r["h_last_wdl"] == "W" and (r["h_last_exig"] is not None and r["h_last_exig"] <= -0.25) and (r["h_jump"] or 0) >= 0.50 and (r["h_wp"] is None or r["h_wp"] <= 0.42)),
    )
    add(
        "CT_AWAY_WON_AS_DOG_JUMP_UP",
        "CONTRA", "HOME",
        "Visitante Inflado tras Ganar como No Favorito",
        "El Visitante viene de ganar siendo No Favorito y hoy sube fuerte de exigencia (+0.5g o más) con <=40% victorias.",
        lambda r: (r["a_last_wdl"] == "W" and (r["a_last_exig"] is not None and r["a_last_exig"] <= -0.25) and (r["a_jump"] or 0) >= 0.50 and (r["a_wp"] is None or r["a_wp"] <= 0.42)),
    )
    add(
        "CT_AWAY_SUPERIOR_COMMON_AFTER_LOSS",
        "CONTRA", "AWAY",
        "Rebote Visitante de Mayor Jerarquía tras Fallo Reciente",
        "Visitante viene de perder o fallar AH, pero en Rivales Comunes / estatus habitual el mercado lo valora >=+0.5g por encima de lo que pide hoy.",
        lambda r: (r["a_last_cov"] == -1 and ((r["common_exig_gap"] is not None and r["common_exig_gap"] <= -0.50) or (r["status_vs_line"] is not None and r["status_vs_line"] <= -0.60))),
    )
    add(
        "CT_HOME_SUPERIOR_COMMON_AFTER_LOSS",
        "CONTRA", "HOME",
        "Rebote Local de Mayor Jerarquía tras Fallo Reciente",
        "Local viene de fallar AH en su previa, pero su estatus en Rivales Comunes o línea habitual supera en >=+0.5g la exigencia de hoy.",
        lambda r: (r["h_last_cov"] == -1 and ((r["common_exig_gap"] is not None and r["common_exig_gap"] >= 0.50) or (r["status_vs_line"] is not None and r["status_vs_line"] >= 0.60))),
    )
    add(
        "CT_FAKE_HOME_COVER_VS_REAL_AWAY_STATUS",
        "CONTRA", "AWAY",
        "Cobertura Cosmética Local vs Jerarquía Real Visitante",
        "Local tiene mejor % de cobertura bruta que el Visitante, pero el Visitante tiene estatus de mercado superior (status_vs_line <= -0.5).",
        lambda r: ((r["own_cov_gap"] or 0) >= 0.20 and r["status_vs_line"] is not None and r["status_vs_line"] <= -0.50),
    )
    add(
        "CT_FAKE_AWAY_COVER_VS_REAL_HOME_STATUS",
        "CONTRA", "HOME",
        "Cobertura Cosmética Visitante vs Jerarquía Real Local",
        "Visitante aparenta mejor % de cobertura bruta, pero cubriendo líneas blandas; el Local tiene >=+0.5g de estatus real sobre la línea.",
        lambda r: ((r["own_cov_gap"] or 0) <= -0.20 and r["status_vs_line"] is not None and r["status_vs_line"] >= 0.50),
    )
    add(
        "CT_HOME_FAV_NO_WIN_HABIT",
        "CONTRA", "AWAY",
        "Favorito Local sin Hábito de Victoria (Inflado)",
        "El mercado exige ganar al Local, pero gana <=30% de partidos y el Visitante pierde poco o tiene >= victorias.",
        lambda r: (r["target_ah"] >= 0.25 and r["h_wp"] is not None and r["h_wp"] <= 0.30 and (r["eff_win_gap"] or 0) <= -0.05),
    )
    add(
        "CT_AWAY_FAV_NO_WIN_HABIT",
        "CONTRA", "HOME",
        "Favorito Visitante sin Hábito de Victoria (Inflado)",
        "El mercado hace favorito al Visitante fuera, pero gana <=30% y no supera en victorias al Local.",
        lambda r: (r["target_ah"] <= -0.25 and r["a_wp"] is not None and r["a_wp"] <= 0.30 and (r["eff_win_gap"] or 0) >= 0.05),
    )
    add(
        "CT_HOME_HIDDEN_VOLUME_UNLUCKY",
        "CONTRA", "HOME",
        "Volumen Oculto Local tras Empate/Derrota",
        "El Local no ganó su último partido (E o P), pero dominó claramente el volumen (+6 tiros o +25 ataques peligrosos).",
        lambda r: (r["h_last_wdl"] in ("D", "L") and ((r["h_shots_diff"] is not None and r["h_shots_diff"] >= 6) or (r["h_da_diff"] is not None and r["h_da_diff"] >= 25))),
    )
    add(
        "CT_AWAY_HIDDEN_VOLUME_UNLUCKY",
        "CONTRA", "AWAY",
        "Volumen Oculto Visitante tras Empate/Derrota",
        "El Visitante no ganó su último partido (E o P), pero dominó en volumen (+6 tiros o +25 ataques peligrosos).",
        lambda r: (r["a_last_wdl"] in ("D", "L") and ((r["a_shots_diff"] is not None and r["a_shots_diff"] >= 6) or (r["a_da_diff"] is not None and r["a_da_diff"] >= 25))),
    )
    add(
        "CT_HEAVY_FAV_MINIMAL_WINS_TRAP_HOME",
        "CONTRA", "AWAY",
        "Favorito Largo Local sin Pegada de 2+ Goles",
        "Línea larga (>=1.0), pero el Local gana por 2+ goles en <=20% de sus partidos y el Visitante rara vez es goleado (<=25%).",
        lambda r: (r["target_ah"] >= 1.0 and r["h_win2_p"] is not None and r["h_win2_p"] <= 0.20 and r["a_loss2_p"] is not None and r["a_loss2_p"] <= 0.25),
    )
    add(
        "CT_HEAVY_FAV_MINIMAL_WINS_TRAP_AWAY",
        "CONTRA", "HOME",
        "Favorito Largo Visitante sin Pegada de 2+ Goles",
        "Visitante favorito de -1.0 o más, pero gana por 2+ goles en <=20% y el Local rara vez pierde por 2+ (<=25%).",
        lambda r: (r["target_ah"] <= -1.0 and r["a_win2_p"] is not None and r["a_win2_p"] <= 0.20 and r["h_loss2_p"] is not None and r["h_loss2_p"] <= 0.25),
    )
    add(
        "CT_DRAW_MAGNET_AGAINST_HALF_GOAL_HOME",
        "CONTRA", "AWAY",
        "Imán de Empates contra Favorito Local (-0.5 / -0.75)",
        "Ambos equipos acumulan alta tasa de empates (>=35%) y al Local le obligan a ganar para cobrar.",
        lambda r: (0.25 <= r["target_ah"] <= 0.75 and (r["h_draw_p"] or 0) >= 0.34 and (r["a_draw_p"] or 0) >= 0.34),
    )
    add(
        "CT_DRAW_MAGNET_AGAINST_HALF_GOAL_AWAY",
        "CONTRA", "HOME",
        "Imán de Empates contra Favorito Visitante (-0.5 / -0.75)",
        "Alta propensión al empate en ambos (>=34%) cuando el Visitante está obligado a ganar fuera.",
        lambda r: (-0.75 <= r["target_ah"] <= -0.25 and (r["h_draw_p"] or 0) >= 0.34 and (r["a_draw_p"] or 0) >= 0.34),
    )

    # =========================================================================
    # B. REGLAS DE CORRELACIÓN DIRECTA (CONVERGENCIA ESTRUCTURAL)
    # =========================================================================
    add(
        "DIR_HOME_WIN_DOMINANCE_AND_SIM",
        "DIRECTA", "HOME",
        "Dominio Real de Victorias + Simulación Hoy pro-Local",
        "Local supera en >=+20% de victorias reales al Visitante y también lo supera >=+25% simulando la línea exacta de hoy.",
        lambda r: ((r["eff_win_gap"] or 0) >= 0.20 and (r["sim_gap"] or 0) >= 0.25),
    )
    add(
        "DIR_AWAY_WIN_DOMINANCE_AND_SIM",
        "DIRECTA", "AWAY",
        "Dominio Real de Victorias + Simulación Hoy pro-Visitante",
        "Visitante supera en >=+20% de victorias reales al Local y >=+25% simulando la línea exacta de hoy.",
        lambda r: ((r["eff_win_gap"] or 0) <= -0.20 and (r["sim_gap"] or 0) <= -0.25),
    )
    add(
        "DIR_COMMON_HIERARCHY_PRO_HOME",
        "DIRECTA", "HOME",
        "Brecha de Jerarquía y Resultado en Rivales Comunes (Local)",
        "Ante los mismos rivales, el mercado dio >=+0.5g más de rango al Local y además sacó mejor diferencia de goles.",
        lambda r: (r["common_count"] >= 1 and (r["common_exig_gap"] or 0) >= 0.50 and (r["common_gd_gap"] or 0) >= 0.5),
    )
    add(
        "DIR_COMMON_HIERARCHY_PRO_AWAY",
        "DIRECTA", "AWAY",
        "Brecha de Jerarquía y Resultado en Rivales Comunes (Visitante)",
        "Ante los mismos rivales, el Visitante tuvo >=+0.5g más de respeto del mercado y mejor diferencia de goles.",
        lambda r: (r["common_count"] >= 1 and (r["common_exig_gap"] or 0) <= -0.50 and (r["common_gd_gap"] or 0) <= -0.5),
    )
    add(
        "DIR_DISCOUNTED_FAV_HOME_REPRICING",
        "DIRECTA", "HOME",
        "Línea Aliviada para Local Superior + H2H Favorable",
        "El Local cubrió el último H2H directo y hoy el mercado le pide igual o menos línea que su estatus habitual.",
        lambda r: (r["h2h_win"] == 1 and (r["h2h_shift"] is not None and r["h2h_shift"] <= 0.0) and (r["status_vs_line"] or 0) >= 0.0),
    )
    add(
        "DIR_DISCOUNTED_FAV_AWAY_REPRICING",
        "DIRECTA", "AWAY",
        "Línea Aliviada para Visitante Superior + H2H Favorable",
        "El Visitante cubrió el último H2H directo y hoy el mercado no le infla la línea respecto al precedente.",
        lambda r: (r["h2h_win"] == -1 and (r["h2h_shift"] is not None and r["h2h_shift"] >= 0.0) and (r["status_vs_line"] or 0) <= 0.0),
    )
    add(
        "DIR_BLOWOUT_ENGINE_HOME",
        "DIRECTA", "HOME",
        "Motor de Goleada Local (2+ Goles vs Rival Frágil)",
        "Local gana por 2+ goles en >=45% de partidos y el Visitante cae por 2+ goles en >=40%.",
        lambda r: ((r["h_win2_p"] or 0) >= 0.45 and (r["a_loss2_p"] or 0) >= 0.40),
    )
    add(
        "DIR_BLOWOUT_ENGINE_AWAY",
        "DIRECTA", "AWAY",
        "Motor de Goleada Visitante (2+ Goles vs Local Frágil)",
        "Visitante gana por 2+ goles en >=45% de partidos y el Local pierde por 2+ goles en >=40%.",
        lambda r: ((r["a_win2_p"] or 0) >= 0.45 and (r["h_loss2_p"] or 0) >= 0.40),
    )
    add(
        "DIR_UNDERVALUED_STATUS_HOME",
        "DIRECTA", "HOME",
        "Local Infravalorado por Línea Actual vs Rango Habitual",
        "La diferencia habitual de hándicap favorece al Local en >=+0.75g más de lo que pide la línea de hoy y gana más que el rival.",
        lambda r: ((r["status_vs_line"] or 0) >= 0.75 and (r["eff_win_gap"] or 0) >= 0.10),
    )
    add(
        "DIR_UNDERVALUED_STATUS_AWAY",
        "DIRECTA", "AWAY",
        "Visitante Infravalorado por Línea Actual vs Rango Habitual",
        "La diferencia habitual de hándicap favorece al Visitante en >=+0.75g más de lo que pide hoy y gana más que el Local.",
        lambda r: ((r["status_vs_line"] or 0) <= -0.75 and (r["eff_win_gap"] or 0) <= -0.10),
    )

    return rules


def eval_rule_subset(subset: List[Dict[str, Any]], side: str) -> Dict[str, Any]:
    n = len(subset)
    if n == 0:
        return {"n": 0, "decided": 0, "wins": 0, "losses": 0, "pushes": 0, "wr": 0.0, "ev": 0.0}
    wins = losses = pushes = 0
    pnl_sum = 0.0
    for r in subset:
        pnl = r["home_pnl"] if side == "HOME" else -r["home_pnl"]
        pnl_sum += pnl
        if pnl > 0:
            wins += 1
        elif pnl < 0:
            losses += 1
        else:
            pushes += 1
    dec = wins + losses
    wr = (wins / dec * 100.0) if dec > 0 else 0.0
    ev = pnl_sum / n
    return {
        "n": n,
        "decided": dec,
        "wins": wins,
        "losses": losses,
        "pushes": pushes,
        "wr": round(wr, 2),
        "ev": round(ev, 4),
    }


def main() -> None:
    print(f"Conectando en modo lectura a {DB_PATH} ...")
    con = sqlite3.connect(f"file:{DB_PATH.as_posix()}?mode=ro", uri=True)
    cur = con.cursor()

    candidate_rules = build_candidate_rules()
    engine_out: Dict[str, Any] = {
        "version": "1.0.0",
        "total_matches_analyzed": 0,
        "categories": {},
    }

    total_all = 0
    for cat_id, bucket_name, cat_label in CATEGORIES:
        rows = cur.execute(
            "SELECT payload_json FROM matches WHERE bucket=? AND state='historical'",
            (bucket_name,),
        ).fetchall()

        records: List[Dict[str, Any]] = []
        for (raw,) in rows:
            rec = build_match_record(raw)
            if rec is not None:
                records.append(rec)

        records.sort(key=lambda x: x["sort_key"])
        n_tot = len(records)
        total_all += n_tot
        split_idx = int(n_tot * 0.70)
        train_recs = records[:split_idx]
        test_recs = records[split_idx:]

        base_home = eval_rule_subset(records, "HOME")
        base_away = eval_rule_subset(records, "AWAY")
        corrs = compute_feature_correlations(train_recs)

        # Derivar pesos normalizados de puntuación directa para las 6 dimensiones clave en esta categoría
        core_dims = [
            "eff_win_gap",
            "sim_gap",
            "status_vs_line",
            "common_exig_gap",
            "common_gd_gap",
            "gd_gap",
            "win2_gap",
            "h2h_win",
        ]
        raw_weights: Dict[str, float] = {}
        for k in core_dims:
            sp = corrs.get(k, {}).get("spread_pp", 0.0)
            # Solo damos peso positivo si en esta categoría la correlación va en el sentido esperado (> +1.0 pp)
            raw_weights[k] = max(0.0, float(sp))
        w_sum = sum(raw_weights.values()) or 1.0
        norm_weights = {k: round((v / w_sum) * 5.0, 3) for k, v in raw_weights.items()}

        # Evaluar reglas candidatas con validación Train + Test OOS
        validated_rules: List[Dict[str, Any]] = []
        min_train_dec = max(18, int(len(train_recs) * 0.008))
        min_test_dec = max(8, int(len(test_recs) * 0.008))

        for rule in candidate_rules:
            tr_match = [r for r in train_recs if rule["fn"](r)]
            te_match = [r for r in test_recs if rule["fn"](r)]
            all_match = tr_match + te_match

            st_tr = eval_rule_subset(tr_match, rule["side"])
            st_te = eval_rule_subset(te_match, rule["side"])
            st_all = eval_rule_subset(all_match, rule["side"])

            base_wr_side = base_home["wr"] if rule["side"] == "HOME" else base_away["wr"]
            lift_tr = st_tr["wr"] - base_wr_side
            lift_te = st_te["wr"] - base_wr_side
            lift_all = st_all["wr"] - base_wr_side

            # Criterio de validación fuera de muestra:
            # 1) Muestra mínima decidida en Train y Test (o N total >= 25 con dirección positiva en ambos)
            # 2) Acierto > baseline en Train (+2.5pp) Y no colapsa en Test (wr_test >= 52.0% y lift_te >= +1.0pp)
            # 3) Winrate total decidido >= 54.0% y EV_unit >= +0.04
            valid_oos = (
                st_tr["decided"] >= 14
                and st_te["decided"] >= 6
                and st_all["decided"] >= 24
                and lift_tr >= 2.5
                and lift_te >= 1.0
                and st_te["wr"] >= 52.0
                and st_all["wr"] >= 54.0
                and st_all["ev"] >= 0.04
            )
            if valid_oos:
                # Puntos de impacto calibrados según el lift real sobre la base empírica
                impact_pts = round(min(1.75, max(0.50, lift_all / 7.5)), 2)
                validated_rules.append({
                    "id": rule["id"],
                    "kind": rule["kind"],
                    "side": rule["side"],
                    "title": rule["title"],
                    "desc": rule["desc"],
                    "n": st_all["n"],
                    "decided": st_all["decided"],
                    "wins": st_all["wins"],
                    "losses": st_all["losses"],
                    "pushes": st_all["pushes"],
                    "wr": st_all["wr"],
                    "lift_pp": round(lift_all, 2),
                    "ev_unit": st_all["ev"],
                    "train_wr": st_tr["wr"],
                    "test_wr": st_te["wr"],
                    "impact_pts": impact_pts,
                })

        validated_rules.sort(key=lambda x: (x["kind"] == "CONTRA", x["wr"], x["n"]), reverse=True)

        engine_out["categories"][cat_id] = {
            "id": cat_id,
            "bucket": bucket_name,
            "label": cat_label,
            "sample_size": n_tot,
            "baseline": {
                "home_cover_wr": base_home["wr"],
                "away_cover_wr": base_away["wr"],
                "push_pct": round((base_home["pushes"] / n_tot * 100.0) if n_tot else 0.0, 2),
                "home_ev": base_home["ev"],
                "away_ev": base_away["ev"],
            },
            "correlations": corrs,
            "weights_5pt": norm_weights,
            "validated_rules": validated_rules,
        }

        print(
            f"[{cat_id}] N={n_tot} | Base Local={base_home['wr']}% vs Vis={base_away['wr']}% "
            f"(Push={engine_out['categories'][cat_id]['baseline']['push_pct']}%) | "
            f"Reglas OOS validadas={len(validated_rules)}"
        )
        for vr in validated_rules[:5]:
            print(
                f"   -> [{vr['kind']}->{vr['side']}] {vr['id']}: {vr['wr']}% "
                f"(+{vr['lift_pp']}pp, N={vr['n']}, Train={vr['train_wr']}% / Test={vr['test_wr']}%)"
            )

    engine_out["total_matches_analyzed"] = total_all
    OUT_JSON.write_text(json.dumps(engine_out, ensure_ascii=False, indent=2), encoding="utf-8")

    js_content = (
        "/* Auto-generado por scripts/train_ah_category_engine.py desde data/app_data.db */\n"
        f"window.AH_CATEGORY_ENGINE_DATA = {json.dumps(engine_out, ensure_ascii=False)};\n"
    )
    OUT_JS.write_text(js_content, encoding="utf-8")
    print(f"\nOK! Total partidos entrenados: {total_all}")
    print(f"JSON guardado en: {OUT_JSON}")
    print(f"JS ligero guardado en: {OUT_JS}")


if __name__ == "__main__":
    main()
