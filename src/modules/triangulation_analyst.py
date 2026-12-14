"""Saved-data analyst view (50/50 + dynamic anchor selector + 4-pillar causal engine).
Only an explicit refresh may consult NowGoal."""
from __future__ import annotations

import copy
import statistics
import threading
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

from . import explorer_archive, nowgoal_table_provider as ntp, team_recent_history as trh
from . import triangulacion as t

_LOCK = threading.Lock()
_CACHE: Dict[Tuple[str, bool], Tuple[float, Any]] = {}
_TRH_IDX_LOCK = threading.Lock()
_TRH_IDX_KEY: Tuple[int, int] = (0, -1)
_TRH_IDX_DATA: Dict[str, List[Dict[str, Any]]] = {}

RANK = {'COVER': 2, 'HALF_WIN': 1, 'PUSH': 0, 'HALF_LOSS': -1, 'NO_COVER': -2}
_VENUE_STRENGTH_ADJ = 0.50


def _row_key(row: Dict[str, Any]) -> str:
    mid = str(row.get('match_id') or '').strip()
    if mid:
        return f'id:{mid}'
    return f"{row.get('date_iso', '')}|{row.get('home_team', '')}|{row.get('away_team', '')}|{row.get('score', '')}"


def _lookup_by_team_norm(index: Dict[str, List[Dict[str, Any]]], team_name: str) -> List[Dict[str, Any]]:
    norm = t.ps2._norm_team(team_name)
    if not norm:
        return []
    direct = index.get(norm)
    if direct is not None:
        return list(direct)
    out: List[Dict[str, Any]] = []
    if len(norm) >= 4:
        for key, rows in index.items():
            if len(key) >= 4 and (norm in key or key in norm):
                out.extend(rows)
    return out


def _get_trh_rows_by_team() -> Dict[str, List[Dict[str, Any]]]:
    """Indexa en memoria team_recent_history_cache una sola vez por identidad/tamaño."""
    global _TRH_IDX_KEY, _TRH_IDX_DATA
    cache_obj = trh._read_cache()
    if not isinstance(cache_obj, dict):
        return {}
    sig = (id(cache_obj), len(cache_obj))
    with _TRH_IDX_LOCK:
        if sig == _TRH_IDX_KEY:
            return _TRH_IDX_DATA
    idx: Dict[str, List[Dict[str, Any]]] = {}
    for entry in cache_obj.values():
        if not isinstance(entry, dict):
            continue
        data = entry.get('data') or {}
        if not isinstance(data, dict):
            continue
        tname = data.get('team_name') or ''
        norm = t.ps2._norm_team(tname)
        matches = data.get('matches') or []
        if norm and matches:
            idx.setdefault(norm, []).extend(matches)
    with _TRH_IDX_LOCK:
        _TRH_IDX_KEY = sig
        _TRH_IDX_DATA = idx
    return idx


def _index_saved_payloads(saved: Dict[str, Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """Pre-extrae todos los partidos espejo guardados una única vez indexados por equipo."""
    idx: Dict[str, List[Dict[str, Any]]] = {}
    for entry in (saved or {}).values():
        if not isinstance(entry, dict):
            continue
        home = entry.get('home_name') or entry.get('home_team') or entry.get('home') or ''
        away = entry.get('away_name') or entry.get('away_team') or entry.get('away') or ''
        extracted = t.ficha_completa._extract_raw_rows_from_payload(entry)
        h_norm = t.ps2._norm_team(home)
        a_norm = t.ps2._norm_team(away)
        if h_norm and extracted.get('home_all'):
            idx.setdefault(h_norm, []).extend(extracted['home_all'])
        if a_norm and extracted.get('away_all'):
            idx.setdefault(a_norm, []).extend(extracted['away_all'])
    return idx


# ---------------------------------------------------------------------------
# 1. Normalización matemática estricta de líneas y cobertura (AH)
# ---------------------------------------------------------------------------

def eval_team_cover(gf: Optional[int], gc: Optional[int], match_ah: Any, is_home: bool) -> Dict[str, Any]:
    """Evalúa cobertura AH exacta para cualquier equipo E sin inventar cuotas faltantes."""
    if match_ah in (None, '', '-', 's/d', 'N/A', '?', 'null'):
        return {
            'has_valid_ah': False,
            'code': 'SIN_CUOTA_AH',
            'short': '-',
            'weight': None,
            'line_e': None,
            'goal_diff_e': None,
            'net_cover': None,
        }
    ah_val = float(match_ah) if isinstance(match_ah, (int, float)) else t.ps2._parse_ah(match_ah)
    if ah_val is None or gf is None or gc is None:
        return {
            'has_valid_ah': False,
            'code': 'SIN_CUOTA_AH',
            'short': '-',
            'weight': None,
            'line_e': None,
            'goal_diff_e': None,
            'net_cover': None,
        }
    line_e = round(float(ah_val) if is_home else -float(ah_val), 2)
    goal_diff_e = int(gf - gc) if is_home else int(gc - gf)
    net_cover = round(goal_diff_e - line_e, 2)

    if net_cover > 0.25 + 1e-6:
        code, short, weight = 'COVER', '✓', 2
    elif abs(net_cover - 0.25) <= 1e-6:
        code, short, weight = 'HALF_WIN', '½✓', 1
    elif abs(net_cover) < 0.25 - 1e-6:
        code, short, weight = 'PUSH', '=', 0
    elif abs(net_cover + 0.25) <= 1e-6:
        code, short, weight = 'HALF_LOSS', '½✗', -1
    else:
        code, short, weight = 'NO_COVER', '✗', -2

    return {
        'has_valid_ah': True,
        'code': code,
        'short': short,
        'weight': weight,
        'line_e': line_e,
        'goal_diff_e': goal_diff_e,
        'net_cover': net_cover,
    }


def _row_has_valid_ah(row: Optional[Dict[str, Any]]) -> bool:
    if not isinstance(row, dict):
        return False
    if row.get('ah_num') is None or row.get('team_exig') is None:
        return False
    code = (row.get('ah_eval') or {}).get('code')
    return code in RANK


def pair_reading(ref: Dict[str, Any], actual: Dict[str, Any]) -> Tuple[str, str, Optional[float]]:
    a = RANK.get((actual.get('ah_eval') or {}).get('code'))
    b = RANK.get((ref.get('ah_eval') or {}).get('code'))
    if a is None or b is None or any(m.get(k) is None for m in (ref, actual) for k in ('ah_num', 'team_exig')):
        return 'SIN_AH', 'Sin cuota AH', None
    delta = t._ah_ajustado(actual['team_exig'], actual['venue']) - t._ah_ajustado(ref['team_exig'], ref['venue'])
    delta_r = round(delta, 2)
    if a > b:
        return 'MEJORA', '▲ Mejora', delta_r
    if a < b:
        return 'EMPEORA', '▼ Empeora', delta_r
    return 'IGUALA', '● Iguala', delta_r


def _direct_pair_reading(
    home_m: Dict[str, Any],
    away_m: Dict[str, Any],
    home_name: str,
    away_name: str,
) -> Tuple[str, str, Optional[float]]:
    """Lectura ordinal por cobertura real para Lente 3 (Local vs Visitante) excluyendo sin AH."""
    h_rank = RANK.get((home_m.get('ah_eval') or {}).get('code'))
    a_rank = RANK.get((away_m.get('ah_eval') or {}).get('code'))
    if h_rank is None or a_rank is None or any(
        m.get(k) is None for m in (home_m, away_m) for k in ('ah_num', 'team_exig')
    ):
        return 'SIN_AH', 'Sin cuota AH', None
    delta = round(
        t._ah_ajustado(home_m['team_exig'], home_m['venue']) - t._ah_ajustado(away_m['team_exig'], away_m['venue']),
        2,
    )
    if h_rank > a_rank:
        return 'MEJORA', f'▲ +{home_name}', delta
    if h_rank < a_rank:
        return 'EMPEORA', f'▼ +{away_name}', delta
    return 'IGUALA', '● Iguala', delta


# ---------------------------------------------------------------------------
# 2. Jerarquía de triangulación "Al día" de R frente a DOG + clasificación causal
# ---------------------------------------------------------------------------

def _classify_rival_tier(delta_nivel: Optional[float]) -> Tuple[str, str]:
    if delta_nivel is None:
        return 'SIN_REFERENCIA', 'Sin referencia'
    if delta_nivel >= 0.50:
        return 'RIVAL_MAS_FUERTE', 'Rival más fuerte'
    if delta_nivel <= -0.25:
        return 'RIVAL_MAS_DEBIL', 'Rival más débil'
    return 'RIVAL_SIMILAR', 'Nivel similar'


def estimate_rival_strength_vs_dog(
    rival_name: str,
    rival_rows: List[Dict[str, Any]],
    dog_name: str,
    dog_rows: List[Dict[str, Any]],
    standings_index: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Estima deltaNivel_R_vs_DOG siguiendo Prioridad A (Directo) -> B (Comunes) -> C (Fallback)."""
    # Prioridad A: Cruce directo reciente R vs DOG
    direct_match: Optional[Dict[str, Any]] = None
    direct_from_dog = False
    for r in rival_rows or []:
        if dog_name and t.ps2._same_team(r.get('rival', ''), dog_name) and _row_has_valid_ah(r):
            direct_match = r
            break
    if direct_match is None:
        for d in dog_rows or []:
            if rival_name and t.ps2._same_team(d.get('rival', ''), rival_name) and _row_has_valid_ah(d):
                direct_match = d
                direct_from_dog = True
                break

    if direct_match is not None:
        if not direct_from_dog:
            line_r = float(direct_match['team_exig'])
            goal_diff_r = int(direct_match['gf']) - int(direct_match['ga'])
            r_venue = direct_match.get('venue', 'home')
        else:
            line_r = -float(direct_match['team_exig'])
            goal_diff_r = int(direct_match['ga']) - int(direct_match['gf'])
            r_venue = 'away' if direct_match.get('venue') == 'home' else 'home'
        raw_implied = line_r + (goal_diff_r - line_r) * 0.35
        adjusted = raw_implied - _VENUE_STRENGTH_ADJ if r_venue == 'home' else raw_implied + _VENUE_STRENGTH_ADJ
        delta_nivel = round(adjusted, 2)
        rival_class, rival_label = _classify_rival_tier(delta_nivel)
        return {
            'source': 'DIRECT',
            'source_label': 'Cruce directo reciente',
            'delta_nivel': delta_nivel,
            'rival_class': rival_class,
            'rival_label': rival_label,
            'direct_match': direct_match,
            'venue_rel': 'H≠V',
            'common_count': 0,
            'excluded_no_ah': 0,
            'common_pairs': [],
        }

    # Prioridad B: Rivales comunes T_k entre R y DOG (descartando filas sin cuota AH)
    by_r = t._index_by_rival(rival_rows or [])
    by_d = t._index_by_rival(dog_rows or [])
    r_norm = t.ps2._norm_team(rival_name)
    d_norm = t.ps2._norm_team(dog_name)
    common_keys = sorted(
        k for k in (set(by_r.keys()) & set(by_d.keys()))
        if k not in (r_norm, d_norm)
    )

    diffs: List[float] = []
    common_pairs: List[Dict[str, Any]] = []
    excluded_no_ah = 0

    for tk in common_keys:
        dm = next((c for c in by_d[tk] if _row_has_valid_ah(c)), by_d[tk][0])
        # Preferir misma localía cuando haya múltiples cruces contra T_k
        r_candidates = [c for c in by_r[tk] if c.get('venue') == dm.get('venue') and _row_has_valid_ah(c)]
        if r_candidates:
            rm = r_candidates[0]
        else:
            rm = next((c for c in by_r[tk] if _row_has_valid_ah(c)), by_r[tk][0])

        r_valid = _row_has_valid_ah(rm)
        d_valid = _row_has_valid_ah(dm)
        rv = 'H' if rm.get('venue') == 'home' else 'V'
        dv = 'H' if dm.get('venue') == 'home' else 'V'
        same_v = rm.get('venue') == dm.get('venue')
        venue_rel = f'{rv}={dv}' if same_v else f'{rv}≠{dv}'

        if not (r_valid and d_valid):
            excluded_no_ah += 1
            common_pairs.append({
                'rival': dm.get('rival') or rm.get('rival') or tk,
                'ref_match': rm,
                'eval_match': dm,
                'venue_rel': venue_rel,
                'same_venue': same_v,
                'diff': None,
                'has_valid_ah': False,
            })
            continue

        line_rt = float(rm['team_exig'])
        line_dt = float(dm['team_exig'])
        if same_v:
            diff = line_rt - line_dt
        elif rm.get('venue') == 'home' and dm.get('venue') == 'away':
            diff = line_rt - (line_dt + _VENUE_STRENGTH_ADJ)
        else:
            diff = (line_rt + _VENUE_STRENGTH_ADJ) - line_dt
        diff_r = round(diff, 2)
        diffs.append(diff_r)
        common_pairs.append({
            'rival': dm.get('rival') or rm.get('rival') or tk,
            'ref_match': rm,
            'eval_match': dm,
            'venue_rel': venue_rel,
            'same_venue': same_v,
            'diff': diff_r,
            'has_valid_ah': True,
        })

    common_pairs.sort(key=lambda p: p['eval_match'].get('date_iso') or '', reverse=True)
    common_pairs.sort(key=lambda p: (0 if p['has_valid_ah'] else 1, 0 if p['same_venue'] else 1))

    if diffs:
        delta_nivel = round(float(statistics.median(diffs)), 2)
        rival_class, rival_label = _classify_rival_tier(delta_nivel)
        return {
            'source': 'COMMON',
            'source_label': f'Mediana {len(diffs)} comunes',
            'delta_nivel': delta_nivel,
            'rival_class': rival_class,
            'rival_label': rival_label,
            'direct_match': None,
            'venue_rel': 'H=H' if all(p['same_venue'] for p in common_pairs if p['has_valid_ah']) else 'MIX',
            'common_count': len(diffs),
            'excluded_no_ah': excluded_no_ah,
            'common_pairs': common_pairs,
        }

    # Prioridad C: Fallback por línea media de mercado + PPG en tabla
    r_exigs = [float(r['team_exig']) for r in (rival_rows or []) if _row_has_valid_ah(r)]
    d_exigs = [float(r['team_exig']) for r in (dog_rows or []) if _row_has_valid_ah(r)]
    mkt_diff = (sum(r_exigs) / len(r_exigs) - sum(d_exigs) / len(d_exigs)) if (r_exigs and d_exigs) else None

    ppg_diff: Optional[float] = None
    if standings_index:
        st_r = _lookup_standings_entry(standings_index, rival_name)
        st_d = _lookup_standings_entry(standings_index, dog_name)
        if st_r and st_d and st_r.get('ppg') is not None and st_d.get('ppg') is not None:
            ppg_diff = (float(st_r['ppg']) - float(st_d['ppg'])) * 0.80

    parts = [x for x in (mkt_diff, ppg_diff) if x is not None]
    if parts:
        delta_nivel = round(sum(parts) / len(parts), 2)
        rival_class, rival_label = _classify_rival_tier(delta_nivel)
        return {
            'source': 'FALLBACK',
            'source_label': 'Perfil de liga/tabla',
            'delta_nivel': delta_nivel,
            'rival_class': rival_class,
            'rival_label': rival_label,
            'direct_match': None,
            'venue_rel': '',
            'common_count': 0,
            'excluded_no_ah': excluded_no_ah,
            'common_pairs': common_pairs,
        }

    return {
        'source': 'NONE',
        'source_label': 'Sin datos previos',
        'delta_nivel': None,
        'rival_class': 'SIN_REFERENCIA',
        'rival_label': 'Sin referencia',
        'direct_match': None,
        'venue_rel': '',
        'common_count': 0,
        'excluded_no_ah': excluded_no_ah,
        'common_pairs': common_pairs,
    }


def classify_causal_match(
    match_row: Dict[str, Any],
    rival_class: str,
    fav_today_line: Optional[float],
) -> Dict[str, Any]:
    """Clasifica causalmente cada partido de FAV según cobertura AH, fuerza del rival y cambio de rol."""
    if not _row_has_valid_ah(match_row):
        return {
            'code': 'SIN_CUOTA_AH',
            'label': 'Sin cuota AH',
            'score': 0,
            'role_change': False,
            'tone': 'neutral',
        }

    is_home = bool(match_row.get('is_home', match_row.get('venue') == 'home'))
    hg = match_row.get('hg')
    ag = match_row.get('ag')
    if hg is None or ag is None:
        gf = match_row.get('gf')
        ga = match_row.get('ga')
        if gf is not None and ga is not None:
            hg, ag = (gf, ga) if is_home else (ga, gf)
    cov = eval_team_cover(hg, ag, match_row.get('ah_num'), is_home)
    if not cov['has_valid_ah']:
        return {
            'code': 'SIN_CUOTA_AH',
            'label': 'Sin cuota AH',
            'score': 0,
            'role_change': False,
            'tone': 'neutral',
        }

    match_line = float(match_row['team_exig'])
    role_change = bool(fav_today_line is not None and fav_today_line >= 0.25 and match_line <= -0.50)
    cov_code = cov['code']

    if cov_code in ('COVER', 'HALF_WIN'):
        if rival_class == 'RIVAL_MAS_DEBIL':
            return {
                'code': 'CUMPLIMIENTO_ESPERADO',
                'label': 'Cumplimiento esperado',
                'score': 1,
                'role_change': role_change,
                'tone': 'soft-up',
            }
        return {
            'code': 'PRUEBA_DE_FUERZA',
            'label': 'Prueba de fuerza',
            'score': 1 if role_change else 2,
            'role_change': role_change,
            'tone': 'up',
        }

    if cov_code in ('NO_COVER', 'HALF_LOSS'):
        if rival_class == 'RIVAL_MAS_FUERTE':
            return {
                'code': 'TROPIEZO_JUSTIFICADO',
                'label': 'Tropiezo justificado',
                'score': 0,
                'role_change': role_change,
                'tone': 'info',
            }
        return {
            'code': 'ALARMA_REAL',
            'label': 'Alarma real',
            'score': -2,
            'role_change': role_change,
            'tone': 'down',
        }

    return {
        'code': 'NEUTRO_PUSH',
        'label': 'Nulo (=)',
        'score': 0,
        'role_change': role_change,
        'tone': 'neutral',
    }


# ---------------------------------------------------------------------------
# 3. Clasificación / Tabla local (0 peticiones de red) + 4 Pilares
# ---------------------------------------------------------------------------

def _safe_int(val: Any) -> Optional[int]:
    if val in (None, '', '-'):
        return None
    try:
        return int(float(str(val).strip()))
    except (TypeError, ValueError):
        return None


def _lookup_standings_entry(index: Dict[str, Dict[str, Any]], team_name: str) -> Optional[Dict[str, Any]]:
    norm = t.ps2._norm_team(team_name)
    if not norm or not index:
        return None
    if norm in index:
        return index[norm]
    if len(norm) >= 4:
        for k, val in index.items():
            if len(k) >= 4 and (norm in k or k in norm):
                return val
    return None


def _load_local_standings_index(league_id: str) -> Tuple[Dict[str, Dict[str, Any]], int]:
    """Lee únicamente la tabla cacheada en disco (0 red). Devuelve (index_por_equipo, total_equipos)."""
    lid = str(league_id or '').strip()
    if not lid:
        return {}, 0
    try:
        loaded = ntp._load_local_league_table(lid)
    except Exception:
        return {}, 0
    if not loaded:
        return {}, 0
    _, payload_raw = loaded
    if not isinstance(payload_raw, dict):
        return {}, 0

    rows: List[Dict[str, Any]] = []
    if '_pre_normalized' in payload_raw:
        rows = list((payload_raw['_pre_normalized'].get('views') or {}).get('total') or [])
    else:
        teams: Dict[str, Dict[str, str]] = {}
        for src_key in ('TeamInfo', 'TeamList'):
            for item in payload_raw.get(src_key) or []:
                if isinstance(item, list) and len(item) > 1:
                    tid = str(item[0])
                    tname = str(item[1] or '').strip()
                    sname = str(item[2] or '').strip() if len(item) > 2 and item[2] else tname
                    if tid and tname:
                        teams[tid] = {'name': tname, 'short_name': sname or tname}
        sub_names: Dict[str, str] = {}
        for sub in payload_raw.get('SubLeagueInfo') or []:
            if isinstance(sub, list) and len(sub) > 1:
                sub_names[f'sub_{sub[0]}'] = str(sub[1])
        total_data = payload_raw.get('TotalScore') if payload_raw.get('TotalScore') is not None else payload_raw.get('TotalScoreList')
        if total_data is not None:
            rows = ntp._parse_nowgoal_score_list(total_data, sub_names, teams, payload_raw.get('ColorList') or [], is_total=True)
        elif payload_raw.get('Standings') is not None:
            rows = ntp._parse_nowgoal_cup_standings(payload_raw.get('Standings'), payload_raw.get('CupKindList'), teams)

    idx: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        pj = _safe_int(r.get('matches')) or 0
        pts = _safe_int(r.get('points'))
        pos = _safe_int(r.get('position'))
        ppg = round(pts / pj, 2) if (pts is not None and pj > 0) else None
        entry = {
            'position': pos,
            'pj': pj,
            'points': pts,
            'ppg': ppg,
            'team': r.get('team') or '',
        }
        for nm in (r.get('team'), r.get('short_name')):
            norm = t.ps2._norm_team(nm)
            if norm and norm not in idx:
                idx[norm] = entry
    return idx, len(rows)


def _extract_team_standing_stats(
    raw_standings: Any,
    team_name: str,
    standings_index: Dict[str, Dict[str, Any]],
    fallback_rank: Any = None,
) -> Dict[str, Any]:
    st = raw_standings if isinstance(raw_standings, dict) else {}
    local_entry = _lookup_standings_entry(standings_index, team_name) or {}

    pos = _safe_int(st.get('ranking') or st.get('rank') or fallback_rank or local_entry.get('position'))
    pj = _safe_int(st.get('total_pj')) or local_entry.get('pj')
    v = _safe_int(st.get('total_v'))
    e = _safe_int(st.get('total_e'))
    pts = (v * 3 + e) if (v is not None and e is not None) else local_entry.get('points')
    ppg = round(pts / pj, 2) if (pts is not None and pj and pj > 0) else local_entry.get('ppg')

    spec_pj = _safe_int(st.get('specific_pj'))
    spec_v = _safe_int(st.get('specific_v'))
    spec_e = _safe_int(st.get('specific_e'))
    spec_pts = (spec_v * 3 + spec_e) if (spec_v is not None and spec_e is not None) else None
    spec_ppg = round(spec_pts / spec_pj, 2) if (spec_pts is not None and spec_pj and spec_pj > 0) else None

    return {
        'team': team_name,
        'pos': pos,
        'pj': pj,
        'points': pts,
        'ppg': ppg,
        'spec_pj': spec_pj,
        'spec_ppg': spec_ppg,
    }


def _compute_dog_profile(
    dog_venue_rows: List[Dict[str, Any]],
    dog_today_line: Optional[float],
) -> Dict[str, Any]:
    n = len(dog_venue_rows)
    wins = sum(1 for r in dog_venue_rows if r.get('wdl') == 'W')
    draws = sum(1 for r in dog_venue_rows if r.get('wdl') == 'D')
    losses = sum(1 for r in dog_venue_rows if r.get('wdl') == 'L')
    gf_vals = [r['gf'] for r in dog_venue_rows if isinstance(r.get('gf'), int)]
    ga_vals = [r['ga'] for r in dog_venue_rows if isinstance(r.get('ga'), int)]
    gf_avg = round(sum(gf_vals) / len(gf_vals), 2) if gf_vals else None
    ga_avg = round(sum(ga_vals) / len(ga_vals), 2) if ga_vals else None

    # En nuestra convención team_exig <= -1.0 significa que el equipo recibió AH >= +1.00
    ah_received_vals = [
        round(-float(r['team_exig']), 2)
        for r in dog_venue_rows
        if r.get('team_exig') is not None
    ]
    avg_ah_received = round(sum(ah_received_vals) / len(ah_received_vals), 2) if ah_received_vals else None

    high_ah_rows = [r for r in dog_venue_rows if r.get('team_exig') is not None and float(r['team_exig']) <= -1.0]
    high_ah_count = len(high_ah_rows)
    high_ah_ratio = round(high_ah_count / n, 2) if n > 0 else 0.0
    high_cov = sum(1 for r in high_ah_rows if (r.get('ah_eval') or {}).get('collapsed') == 'COVER')
    high_dec = sum(1 for r in high_ah_rows if (r.get('ah_eval') or {}).get('collapsed') in ('COVER', 'NO_COVER'))
    high_ah_cover_pct = round(high_cov * 100.0 / high_dec, 1) if high_dec > 0 else None

    ven_cov = sum(1 for r in dog_venue_rows if (r.get('ah_eval') or {}).get('collapsed') == 'COVER')
    ven_dec = sum(1 for r in dog_venue_rows if (r.get('ah_eval') or {}).get('collapsed') in ('COVER', 'NO_COVER'))
    venue_cover_pct = round(ven_cov * 100.0 / ven_dec, 1) if ven_dec > 0 else None

    similar_ah_cover_pct: Optional[float] = None
    if dog_today_line is not None:
        sim_rows = [
            r for r in dog_venue_rows
            if r.get('team_exig') is not None and abs(float(r['team_exig']) - dog_today_line) <= 0.25
        ]
        sim_cov = sum(1 for r in sim_rows if (r.get('ah_eval') or {}).get('collapsed') == 'COVER')
        sim_dec = sum(1 for r in sim_rows if (r.get('ah_eval') or {}).get('collapsed') in ('COVER', 'NO_COVER'))
        similar_ah_cover_pct = round(sim_cov * 100.0 / sim_dec, 1) if sim_dec > 0 else None

    coladero_ah_alto = bool(
        (high_ah_count >= 2 or (n >= 3 and high_ah_ratio >= 0.40))
        and ((ga_avg or 0.0) >= 1.8 or (high_ah_cover_pct is not None and high_ah_cover_pct <= 40.0))
    )
    sequia_ofensiva = bool(n >= 3 and gf_avg is not None and gf_avg <= 0.50)
    solido_en_condicion = bool(
        n >= 3
        and (
            (venue_cover_pct is not None and venue_cover_pct >= 60.0)
            or (similar_ah_cover_pct is not None and similar_ah_cover_pct >= 60.0)
        )
    )

    badges: List[str] = []
    if coladero_ah_alto:
        badges.append('COLADERO AH ALTO')
    if sequia_ofensiva:
        badges.append('SEQUÍA OFENSIVA')
    if solido_en_condicion:
        badges.append('SÓLIDO EN CONDICIÓN')

    return {
        'n': n,
        'ved_str': f'{wins}-{draws}-{losses}',
        'gf_avg': gf_avg,
        'ga_avg': ga_avg,
        'avg_ah_received': avg_ah_received,
        'high_ah_count': high_ah_count,
        'high_ah_ratio': high_ah_ratio,
        'high_ah_cover_pct': high_ah_cover_pct,
        'venue_cover_pct': venue_cover_pct,
        'similar_ah_cover_pct': similar_ah_cover_pct,
        'coladero_ah_alto': coladero_ah_alto,
        'sequia_ofensiva': sequia_ofensiva,
        'solido_en_condicion': solido_en_condicion,
        'badges': badges,
    }


def _eval_ou_quarter_strict(total_goals: Optional[int], ou_hoy: Optional[float]) -> str:
    """Evalúa cuartos de gol: en 3.25, 3 goles tiene diff=-0.25 -> UNDER (medio Under, nunca Over)."""
    if total_goals is None or ou_hoy is None:
        return 'SIN_DATO'
    diff = round(float(total_goals) - float(ou_hoy), 2)
    if diff >= 0.25 - 1e-6:
        return 'OVER'
    if diff <= -0.25 + 1e-6:
        return 'UNDER'
    return 'PUSH'


def _compute_real_venue_ou(
    target: Dict[str, Any],
    home_venue_rows: List[Dict[str, Any]],
    away_venue_rows: List[Dict[str, Any]],
    home_total_rows: List[Dict[str, Any]],
    away_total_rows: List[Dict[str, Any]],
    lenses: Dict[str, Any],
) -> Dict[str, Any]:
    """Motor O/U en condición real (solo Local Casa + Visitante Fuera) sin mezclar localías."""
    ou_hoy = target.get('ou_num')
    ou_disp = target.get('ou') or '-'
    home_name = target.get('home', 'Local')
    away_name = target.get('away', 'Visitante')

    def _stats_for(rows_a: List[Dict[str, Any]], rows_b: List[Dict[str, Any]]) -> Dict[str, Any]:
        ov = un = pu = 0
        goals_a = [int(r['total_goals']) for r in rows_a if isinstance(r.get('total_goals'), int)]
        goals_b = [int(r['total_goals']) for r in rows_b if isinstance(r.get('total_goals'), int)]
        all_g = goals_a + goals_b
        if ou_hoy is not None:
            for r in rows_a + rows_b:
                res = _eval_ou_quarter_strict(r.get('total_goals'), ou_hoy)
                if res == 'OVER':
                    ov += 1
                elif res == 'UNDER':
                    un += 1
                elif res == 'PUSH':
                    pu += 1
        dec = ov + un
        mean_a = round(sum(goals_a) / len(goals_a), 2) if goals_a else None
        mean_b = round(sum(goals_b) / len(goals_b), 2) if goals_b else None
        if mean_a is not None and mean_b is not None:
            combined_mean = round((mean_a + mean_b) / 2.0, 2)
        elif all_g:
            combined_mean = round(sum(all_g) / len(all_g), 2)
        else:
            combined_mean = None
        mean_all = round(sum(all_g) / len(all_g), 2) if all_g else None
        med_all = round(float(statistics.median(all_g)), 2) if all_g else None
        return {
            'over': ov,
            'under': un,
            'push': pu,
            'decided': dec,
            'total': dec + pu,
            'over_pct': round(ov / dec, 4) if dec > 0 else None,
            'under_pct': round(un / dec, 4) if dec > 0 else None,
            'pct': round(ov * 100.0 / dec, 1) if dec > 0 else None,
            'mean': mean_all,
            'combined_mean': combined_mean,
            'median': med_all,
            'str': f"{ov}/{dec}" + (f" ({pu} nulo)" if pu else '') if dec > 0 else '0/0',
            'under_str': f"{un}/{dec}" + (f" ({pu} nulo)" if pu else '') if dec > 0 else '0/0',
        }

    real_stats = _stats_for(home_venue_rows, away_venue_rows)
    total_stats = _stats_for(home_total_rows, away_total_rows)

    home_gf = [r['gf'] for r in home_venue_rows if isinstance(r.get('gf'), int)]
    away_gf = [r['gf'] for r in away_venue_rows if isinstance(r.get('gf'), int)]
    home_drought = bool(len(home_venue_rows) >= 3 and home_gf and (sum(home_gf) / len(home_gf)) <= 0.50)
    away_drought = bool(len(away_venue_rows) >= 3 and away_gf and (sum(away_gf) / len(away_gf)) <= 0.50)
    any_drought = home_drought or away_drought

    drought_note = ''
    if home_drought and away_drought:
        drought_note = f'Sequía ofensiva en {home_name} (casa) y {away_name} (fuera).'
    elif home_drought:
        drought_note = f'Sequía ofensiva: {home_name} promedia ≤0.50 GF en casa.'
    elif away_drought:
        drought_note = f'Sequía ofensiva: {away_name} promedia ≤0.50 GF fuera.'

    goal_gap = (
        round(real_stats['combined_mean'] - float(ou_hoy), 2)
        if (real_stats['combined_mean'] is not None and ou_hoy is not None)
        else None
    )

    home_m_ven = t._compute_team_layer_metrics({'rows': home_venue_rows}, None, ou_hoy)
    away_m_ven = t._compute_team_layer_metrics({'rows': away_venue_rows}, None, ou_hoy)
    outlier_filtered = bool(home_m_ven.get('outlier_filtered') or away_m_ven.get('outlier_filtered'))

    veto_reasons: List[str] = []
    veto_under = False
    for label, layer in ((home_name, home_m_ven), (away_name, away_m_ven)):
        er = layer.get('exp_to_real_delta')
        gc = layer.get('ga_avg')
        if er is not None and gc is not None and er >= 0.70 and gc >= 2.0 and layer.get('n', 0) >= 2:
            veto_under = True
            veto_reasons.append(f'{label}: Exp→Real +{er:.2f}g y GC {gc:.2f}')

    home_synth = lenses['home']['synthesis']
    away_synth = lenses['away']['synthesis']
    anchor_priority = bool(home_synth.get('anchor_priority') or away_synth.get('anchor_priority'))

    dec = real_stats['decided']
    u_pct = real_stats['under_pct']
    o_pct = real_stats['over_pct']

    verdict_label = 'O/U NEUTRO'
    tone = 'neutral'
    confidence = 'BAJA'
    reasons: List[str] = []

    if ou_hoy is None or dec < 4 or u_pct is None or o_pct is None:
        verdict_label = 'O/U NEUTRO'
        tone = 'neutral'
        confidence = 'BAJA'
        reasons = [f'Muestra limitada en condición real ({dec} decididos).']
    elif (
        (u_pct >= 0.70 and goal_gap is not None and goal_gap <= -0.30)
        or (u_pct >= 0.65 and any_drought)
        or (anchor_priority and not veto_under and u_pct >= 0.55)
    ):
        verdict_label = f'SEÑAL UNDER {ou_disp}'
        tone = 'under'
        confidence = 'ALTA' if (u_pct >= 0.75 or (u_pct >= 0.65 and any_drought)) else 'MEDIA'
        reasons = [f"Condición real Under {real_stats['under_str']} ({u_pct * 100:.0f}%) · media comb. {real_stats['combined_mean']} vs {ou_disp} (gap {goal_gap:+.2f})."]
        if drought_note:
            reasons.append(drought_note)
    elif o_pct >= 0.70 and goal_gap is not None and goal_gap >= 0.30 and not any_drought and not anchor_priority and not outlier_filtered:
        verdict_label = f'SEÑAL OVER {ou_disp}'
        tone = 'over'
        confidence = 'ALTA' if o_pct >= 0.75 else 'MEDIA'
        reasons = [f"Condición real Over {real_stats['str']} ({o_pct * 100:.0f}%) · media comb. {real_stats['combined_mean']} vs {ou_disp} (gap {goal_gap:+.2f})."]
    else:
        verdict_label = 'O/U NEUTRO'
        tone = 'neutral'
        confidence = 'BAJA'
        if anchor_priority:
            reasons = ['Señal Over bloqueada por prioridad del Partido Ancla (Under en ≥ línea hoy).']
        elif any_drought and o_pct >= 0.60:
            reasons = [f'Over frenado por sequía ofensiva en condición real. {drought_note}']
        else:
            cm_txt = real_stats['combined_mean'] if real_stats['combined_mean'] is not None else '-'
            reasons = [f"Condición real equilibrada ({real_stats['str']} Over · media comb. {cm_txt})."]

    totals_note = (
        f"Nota Totales (localía mixta): {total_stats['str']} Over · media {total_stats['mean'] if total_stats['mean'] is not None else '-'}"
    )

    return {
        'verdict_label': verdict_label,
        'tone': tone,
        'confidence': confidence,
        'eff_pct': real_stats['pct'],
        'venue': real_stats,
        'scope_stats': real_stats,
        'totals_ref': total_stats,
        'totals_note': totals_note,
        'combined_mean': real_stats['combined_mean'],
        'goal_gap': goal_gap,
        'home_drought': home_drought,
        'away_drought': away_drought,
        'any_drought': any_drought,
        'drought_note': drought_note,
        'outlier_filtered': outlier_filtered,
        'veto_under': veto_under,
        'veto_reasons': veto_reasons,
        'anchor_priority': anchor_priority,
        'reasons': reasons,
    }


def _build_causal_pillars(
    target: Dict[str, Any],
    target_match: Dict[str, Any],
    raw: Dict[str, List[Dict[str, Any]]],
    home_venue_rows: List[Dict[str, Any]],
    away_venue_rows: List[Dict[str, Any]],
    home_active_rows: List[Dict[str, Any]],
    away_active_rows: List[Dict[str, Any]],
    standings_index: Dict[str, Dict[str, Any]],
    total_league_teams: int,
    lenses: Dict[str, Any],
    ou_real: Dict[str, Any],
) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Any]]:
    ah_hoy = target.get('ah_num')
    if ah_hoy is None or abs(ah_hoy) < 1e-6:
        mode = 'PICKEM'
        fav_side: Optional[str] = None
        left_side, right_side = 'home', 'away'
        fav_today_line = 0.0
        dog_today_line = 0.0
    elif ah_hoy > 0:
        mode = 'FAV_HOME'
        fav_side = 'home'
        left_side, right_side = 'home', 'away'
        fav_today_line = float(ah_hoy)
        dog_today_line = -float(ah_hoy)
    else:
        mode = 'FAV_AWAY'
        fav_side = 'away'
        left_side, right_side = 'away', 'home'
        fav_today_line = abs(float(ah_hoy))
        dog_today_line = -abs(float(ah_hoy))

    left_name = target[left_side]
    right_name = target[right_side]
    left_venue_rows = home_venue_rows if left_side == 'home' else away_venue_rows
    right_venue_rows = away_venue_rows if right_side == 'away' else home_venue_rows
    left_active_rows = home_active_rows if left_side == 'home' else away_active_rows
    right_active_rows = away_active_rows if right_side == 'away' else home_active_rows

    # Pilar 1: Auditoría de FAV + Favorito Virgen (siempre medido en su localía real)
    fav_times_as_fav = sum(
        1 for r in left_venue_rows
        if r.get('team_exig') is not None and float(r['team_exig']) >= 0.25
    )
    fav_virgin = bool(fav_side is not None and len(left_venue_rows) >= 1 and fav_times_as_fav == 0)

    dog_common_set = {r.get('rival_norm') for r in right_active_rows if r.get('rival_norm')}

    def _audit_list(rows_to_audit: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        audited: List[Dict[str, Any]] = []
        for idx, r in enumerate(rows_to_audit):
            rname = r.get('rival', '')
            r_hist = raw.get(rname, [])
            strength = estimate_rival_strength_vs_dog(
                rname,
                r_hist,
                right_name,
                right_venue_rows if right_venue_rows else raw.get(right_side, []),
                standings_index=standings_index,
            )
            causal = classify_causal_match(r, strength['rival_class'], fav_today_line)
            same_ah = bool(r.get('team_exig') is not None and abs(float(r['team_exig']) - fav_today_line) <= 0.25)
            is_common_dog = bool(r.get('rival_norm') and r['rival_norm'] in dog_common_set)
            audited.append({
                **r,
                'audit': {
                    'order_num': idx + 1,
                    'same_ah_tag': same_ah,
                    'is_common_with_dog': is_common_dog,
                    'rival_class': strength['rival_class'],
                    'rival_label': strength['rival_label'],
                    'delta_nivel': strength['delta_nivel'],
                    'source': strength['source'],
                    'source_label': strength['source_label'],
                    'causal_code': causal['code'],
                    'causal_label': causal['label'],
                    'causal_score': causal['score'],
                    'causal_tone': causal['tone'],
                    'role_change': causal['role_change'],
                    'triangulation_detail': strength,
                },
            })
        return audited

    audited_active = _audit_list(left_active_rows)
    audited_venue = audited_active if left_active_rows is left_venue_rows else _audit_list(left_venue_rows)
    net_causal_score = sum(r['audit']['causal_score'] for r in audited_venue)
    causal_counts = {
        code: sum(1 for r in audited_venue if r['audit']['causal_code'] == code)
        for code in ('PRUEBA_DE_FUERZA', 'CUMPLIMIENTO_ESPERADO', 'TROPIEZO_JUSTIFICADO', 'ALARMA_REAL', 'SIN_CUOTA_AH')
    }
    role_changes_count = sum(1 for r in audited_venue if r['audit']['role_change'])

    # Pilar 2: Perfil de Hándicaps y Suelo del No Favorito (DOG) en condición real
    dog_profile = _compute_dog_profile(right_venue_rows, dog_today_line)
    dog_rows_tagged = [
        {**r, 'is_common_with_fav': bool(r.get('rival_norm') and r['rival_norm'] in {x.get('rival_norm') for x in left_active_rows if x.get('rival_norm')})}
        for r in right_active_rows
    ]

    # Pilar 3: Vinculación con tabla de clasificación y PPG
    home_st = _extract_team_standing_stats(
        target_match.get('home_standings'),
        target['home'],
        standings_index,
        target.get('home_rank'),
    )
    away_st = _extract_team_standing_stats(
        target_match.get('away_standings'),
        target['away'],
        standings_index,
        target.get('away_rank'),
    )
    fav_st = home_st if left_side == 'home' else away_st
    dog_st = away_st if right_side == 'away' else home_st

    anomalia_tabla = False
    trampa_zona_baja = False
    brecha_tabla = False
    standings_badges: List[str] = []

    if fav_side is not None and fav_st.get('pos') is not None and dog_st.get('pos') is not None:
        pos_fav = int(fav_st['pos'])
        pos_dog = int(dog_st['pos'])
        half_pos = max(8, int((total_league_teams or 18) * 0.45))
        if pos_fav >= pos_dog + 4:
            anomalia_tabla = True
            standings_badges.append('ANOMALÍA DE TABLA')
        if pos_fav >= half_pos and pos_dog >= half_pos and abs(pos_fav - pos_dog) <= 3 and fav_virgin and abs(float(ah_hoy or 0)) >= 0.50:
            trampa_zona_baja = True
            standings_badges.append('TRAMPA ZONA BAJA')
        if pos_dog >= pos_fav + 4:
            ppg_ok = (
                (fav_st.get('ppg') is not None and dog_st.get('ppg') is not None and fav_st['ppg'] > dog_st['ppg'])
                or (fav_st.get('spec_ppg') is not None and dog_st.get('spec_ppg') is not None and fav_st['spec_ppg'] > dog_st['spec_ppg'])
                or (fav_st.get('ppg') is None and dog_st.get('ppg') is None)
            )
            if ppg_ok:
                brecha_tabla = True
                standings_badges.append('BRECHA DE TABLA')

    standings_context = {
        'home': home_st,
        'away': away_st,
        'fav': fav_st,
        'dog': dog_st,
        'total_teams': total_league_teams,
        'anomalia_tabla': anomalia_tabla,
        'trampa_zona_baja': trampa_zona_baja,
        'brecha_tabla': brecha_tabla,
        'badges': standings_badges,
    }

    pillars = {
        'mode': mode,
        'fav_side': fav_side,
        'left_side': left_side,
        'right_side': right_side,
        'left_name': left_name,
        'right_name': right_name,
        'fav_virgin': fav_virgin,
        'fav_times_as_fav': fav_times_as_fav,
        'net_causal_score': net_causal_score,
        'causal_counts': causal_counts,
        'role_changes_count': role_changes_count,
        'dog_profile': dog_profile,
        'standings_context': standings_context,
    }

    # Bloque de Predicción Estructurada
    s_home = lenses['home']['synthesis']
    s_away = lenses['away']['synthesis']

    if mode == 'PICKEM':
        # Prohibido usar FAVORITO o NO FAVORITO cuando AH Hoy == 0
        pickem_score = net_causal_score
        if dog_profile['solido_en_condicion']:
            pickem_score -= 1
        if dog_profile['sequia_ofensiva']:
            pickem_score += 1
        if s_home.get('signal_side') and s_home.get('signal_side') == s_away.get('signal_side'):
            pickem_score += 2 if s_home['signal_side'] == 'home' else -2

        if pickem_score >= 2:
            h_label = f"SEÑAL LOCAL · {target['home']} (AH 0)"
            h_tone = 'local'
            h_conf = 'MEDIA' if pickem_score < 4 else 'ALTA'
        elif pickem_score <= -2:
            h_label = f"SEÑAL VISITANTE · {target['away']} (AH 0)"
            h_tone = 'away'
            h_conf = 'MEDIA' if pickem_score > -4 else 'ALTA'
        else:
            h_label = 'LÍNEA AJUSTADA · NO BET'
            h_tone = 'neutral'
            h_conf = 'BAJA'
    else:
        total_score = net_causal_score
        if fav_virgin:
            total_score -= 2
        if dog_profile['coladero_ah_alto']:
            total_score += 2
        if dog_profile['sequia_ofensiva']:
            total_score += 1
        if dog_profile['solido_en_condicion']:
            total_score -= 2
        if anomalia_tabla or brecha_tabla:
            total_score += 1
        if trampa_zona_baja:
            total_score -= 2

        fav_exig_disp = t._fmt_team_hcp(fav_today_line)
        dog_exig_disp = t._fmt_team_hcp(dog_today_line)
        if trampa_zona_baja and total_score <= 1:
            h_label = 'LÍNEA AJUSTADA · NO BET'
            h_tone = 'neutral'
            h_conf = 'BAJA'
        elif total_score >= 2:
            h_label = f"SEÑAL FAVORITO · {left_name} ({fav_exig_disp})"
            h_tone = 'fav'
            h_conf = 'ALTA' if total_score >= 4 else 'MEDIA'
        elif total_score <= -2:
            h_label = f"SEÑAL NO FAVORITO · {right_name} ({dog_exig_disp})"
            h_tone = 'dog'
            h_conf = 'ALTA' if total_score <= -4 else 'MEDIA'
        else:
            h_label = 'LÍNEA AJUSTADA · NO BET'
            h_tone = 'neutral'
            h_conf = 'BAJA'
        pickem_score = total_score

    factors = [
        {
            'pillar': 'Rol y Auditoría',
            'text': (
                f"{causal_counts['PRUEBA_DE_FUERZA']} fuerza · {causal_counts['TROPIEZO_JUSTIFICADO']} trop. justif. · {causal_counts['ALARMA_REAL']} alarma(s)"
                + (' · ⚠️ Favorito virgen (0 veces fav)' if fav_virgin else '')
                + (f' · ⚠️ {role_changes_count} cambio de rol' if role_changes_count else '')
            ),
        },
        {
            'pillar': f'Perfil {right_name}',
            'text': (
                f"{dog_profile['ved_str']} · GF/GC {dog_profile['gf_avg'] if dog_profile['gf_avg'] is not None else '-'}/{dog_profile['ga_avg'] if dog_profile['ga_avg'] is not None else '-'}"
                + (f" · {', '.join(dog_profile['badges'])}" if dog_profile['badges'] else ' · Perfil neutro en su sede')
            ),
        },
        {
            'pillar': 'Triangulación Al Día',
            'text': f"Ancla Local: {s_home.get('ah_label', 'SIN DATOS')} | Ancla Vis.: {s_away.get('ah_label', 'SIN DATOS')}",
        },
        {
            'pillar': 'Tabla y PPG',
            'text': (
                f"{target['home']} #{home_st['pos'] or '—'} (PPG {home_st['ppg'] if home_st['ppg'] is not None else '—'}) vs "
                f"{target['away']} #{away_st['pos'] or '—'} (PPG {away_st['ppg'] if away_st['ppg'] is not None else '—'})"
                + (f" · {', '.join(standings_badges)}" if standings_badges else '')
            ),
        },
    ]

    # Riesgo / escenario a evitar
    risks: List[str] = []
    if trampa_zona_baja:
        risks.append('Trampa de zona baja + favorito virgen en hándicap exigente.')
    elif fav_virgin and not dog_profile['coladero_ah_alto']:
        risks.append(f'{left_name} nunca actuó como favorito en esta sede (favorito virgen).')
    if role_changes_count > 0:
        risks.append('Cambio de rol reciente (viene de cubrir como underdog, hoy le toca proponer).')
    if causal_counts['ALARMA_REAL'] > 0:
        risks.append(f"{causal_counts['ALARMA_REAL']} alarma(s) real(es) ante rivales de nivel similar o inferior.")
    if dog_profile['solido_en_condicion']:
        risks.append(f"{right_name} cubre ≥60% en su condición real.")
    if ou_real['any_drought'] and target.get('ou_num') and target['ou_num'] >= 2.75:
        risks.append(ou_real['drought_note'])
    if not risks:
        risks.append('Varianza por muestra corta o ausencia de cuotas históricas en parte de los cruces.')

    structured_prediction = {
        'handicap': {
            'label': h_label,
            'confidence': h_conf,
            'tone': h_tone,
            'score': pickem_score,
            'factors': factors,
        },
        'goals': {
            'label': ou_real['verdict_label'],
            'confidence': ou_real['confidence'],
            'tone': ou_real['tone'],
            'real_freq_str': ou_real['venue']['str'],
            'real_under_str': ou_real['venue']['under_str'],
            'under_pct': ou_real['venue']['under_pct'],
            'over_pct': ou_real['venue']['over_pct'],
            'combined_mean': ou_real['combined_mean'],
            'goal_gap': ou_real['goal_gap'],
            'drought_note': ou_real['drought_note'],
            'totals_note': ou_real['totals_note'],
        },
        'risk': ' '.join(risks),
    }

    causal_audit = {
        'mode': mode,
        'left_side': left_side,
        'right_side': right_side,
        'left_name': left_name,
        'right_name': right_name,
        'left_rows': audited_active,
        'right_rows': dog_rows_tagged,
        'fav_virgin': fav_virgin,
        'net_causal_score': net_causal_score,
        'causal_counts': causal_counts,
        'dog_profile': dog_profile,
        'standings_context': standings_context,
    }
    return causal_audit, pillars, structured_prediction


# ---------------------------------------------------------------------------
# 4. Síntesis de lentes ancla (conservando contrato existente)
# ---------------------------------------------------------------------------

def _ah_signal_from_edge(
    edge: Optional[float],
    today: Optional[float],
    side: str,
    target: Dict[str, Any],
) -> Tuple[Optional[str], str, str]:
    """Traduce (edge, today, side) a (signal_side, label, tone) respetando Pick'em (AH 0)."""
    if edge is None or today is None:
        return None, 'SIN DATOS AH', 'neutral'
    if abs(edge) < 0.25:
        return None, 'LÍNEA AJUSTADA · NO BET', 'neutral'
    signal_side = ('away' if side == 'home' else 'home') if edge > 0 else side
    is_zero = abs(today) < 1e-6
    if is_zero:
        role = 'LOCAL' if signal_side == 'home' else 'VISITANTE'
        tone = 'local' if signal_side == 'home' else 'away'
        label = f"SEÑAL {role} · {target[signal_side]} (AH 0)"
        return signal_side, label, tone
    fav_side = 'home' if today > 0 else 'away'
    is_fav = signal_side == fav_side
    role = 'FAVORITO' if is_fav else 'NO FAVORITO'
    tone = 'fav' if is_fav else 'dog'
    exig = today if signal_side == 'home' else -today
    label = f"SEÑAL {role} · {target[signal_side]} ({t._fmt_team_hcp(exig)})"
    return signal_side, label, tone


def synthesize(
    anchor: Optional[Dict[str, Any]],
    pairs: List[Dict[str, Any]],
    target: Dict[str, Any],
    side: str,
    actual_metrics: Dict[str, Any],
) -> Dict[str, Any]:
    valid = [p for p in pairs if p.get('delta_ah_adj') is not None]
    delta = sum(p['delta_ah_adj'] for p in valid) / len(valid) if valid else None
    today = target.get('ah_num')
    today_side = today if side == 'home' else (-today if today is not None else None)

    anchor_venue = (anchor or {}).get('venue')
    anchor_venue_adjusted = bool(anchor and anchor_venue in ('home', 'away') and anchor_venue != side)
    anchor_exig = (anchor or {}).get('team_exig')
    anchor_exig_eff: Optional[float] = None
    if anchor_exig is not None:
        if anchor_venue_adjusted:
            venue_bonus = t._LOCALIA_FACTOR if side == 'home' else -t._LOCALIA_FACTOR
            anchor_exig_eff = round(t._ah_ajustado(anchor_exig, anchor_venue) + venue_bonus, 2)
        else:
            anchor_exig_eff = round(float(anchor_exig), 2)

    theoretical = round(anchor_exig_eff - delta, 2) if (anchor_exig_eff is not None and delta is not None) else None
    edge = round(today_side - theoretical, 2) if (today_side is not None and theoretical is not None) else None
    signal_side, label, signal_tone = _ah_signal_from_edge(edge, today, side, target)

    ou_rows = [m for p in pairs for m in (p['ref_match'], p['eval_match'])]
    known = [r for r in ou_rows if r.get('ou_res') in ('OVER', 'UNDER', 'PUSH')]
    under = sum(r['ou_res'] == 'UNDER' for r in known)
    over = sum(r['ou_res'] == 'OVER' for r in known)
    total = len(known)

    anchor_ou_res = (anchor or {}).get('ou_res')
    anchor_under = bool(anchor_ou_res == 'UNDER')
    anchor_over = bool(anchor_ou_res == 'OVER')
    under_trend = actual_metrics.get('ou_under_today', 0) > actual_metrics.get('ou_over_today', 0)
    anchor_priority = bool(
        anchor_under
        and anchor is not None
        and anchor.get('ou_num') is not None
        and target.get('ou_num') is not None
        and anchor['ou_num'] >= target['ou_num']
        and under_trend
    )
    veto = bool((actual_metrics.get('exp_to_real_delta') or 0) >= 0.7 and (actual_metrics.get('ga_avg') or 0) >= 2.0)
    under_signal = bool((anchor_priority or (anchor_under and total > 0 and under / total >= 0.65)) and not veto)
    over_signal = bool(not anchor_priority and not anchor_under and anchor_over and total > 0 and over / total >= 0.65)

    ou_disp = target.get('ou', '')
    if under_signal:
        ou_label = f"SEÑAL UNDER {ou_disp}".strip()
        ou_tone = 'under'
    elif over_signal:
        ou_label = f"SEÑAL OVER {ou_disp}".strip()
        ou_tone = 'over'
    else:
        ou_label = 'O/U NEUTRO'
        ou_tone = 'neutral'

    return dict(
        delta_medio=round(delta, 2) if delta is not None else None,
        ah_teorico=theoretical,
        ah_teorico_hcp=t._fmt_team_hcp(theoretical),
        today_exig=round(today_side, 2) if today_side is not None else None,
        today_hcp=t._fmt_team_hcp(today_side),
        anchor_venue_adjusted=anchor_venue_adjusted,
        edge=edge,
        ah_label=label,
        signal_side=signal_side,
        signal_tone=signal_tone,
        excluded=len(pairs) - len(valid),
        counts={code: sum(p['perf'] == code for p in pairs) for code in ('MEJORA', 'IGUALA', 'EMPEORA')},
        ou_label=ou_label,
        ou_tone=ou_tone,
        under_count=under,
        over_count=over,
        under_total=total,
        anchor_priority=anchor_priority,
        veto_under=veto,
    )


def _compute_scope_ou_verdict(
    target: Dict[str, Any],
    home_m: Dict[str, Any],
    away_m: Dict[str, Any],
    lenses: Dict[str, Any],
) -> Dict[str, Any]:
    """Wrapper compatible con tests unitarios para evaluar O/U sobre capas ya calculadas."""
    return _compute_real_venue_ou(
        target,
        home_m.get('rows') or [],
        away_m.get('rows') or [],
        home_m.get('rows') or [],
        away_m.get('rows') or [],
        lenses,
    )


def _saved_team(
    name: str,
    target: Dict[str, Any],
    cutoff: Any,
    seeds: Optional[List[Dict[str, Any]]],
    saved_by_team: Dict[str, List[Dict[str, Any]]],
    trh_by_team: Dict[str, List[Dict[str, Any]]],
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = list(seeds or [])
    if saved_by_team:
        rows.extend(_lookup_by_team_norm(saved_by_team, name))
    if trh_by_team:
        rows.extend(_lookup_by_team_norm(trh_by_team, name))
    if len(rows) < 10:
        loader = getattr(explorer_archive, 'load_team_recent_matches', None)
        if loader:
            rows.extend(loader(name, before_date=cutoff.isoformat(), limit=100))
    rows = [{**r, 'ah': str(r['ah'])} if r.get('ah') == 0 else r for r in rows if isinstance(r, dict)]
    normalized = [
        t._normalize_history_row(
            r,
            name,
            cutoff,
            target['match_id'],
            target.get('league_id', ''),
            target.get('league_name', ''),
        )
        for r in rows
    ]
    return t._dedup_and_sort_rows([r for r in normalized if r])


def build_payload(
    target_match: Dict[str, Any],
    match_id: str,
    *,
    al_dia: bool = True,
    same_league: bool = True,
    scope: str = 'venue',
    window_6m: bool = True,
    anchor_home_match_id: str = '',
    anchor_away_match_id: str = '',
    force_refresh: bool = False,
) -> Dict[str, Any]:
    scope = 'total' if scope == 'total' else 'venue'
    key = (str(match_id), bool(al_dia))

    with _LOCK:
        cached = _CACHE.get(key)

    trh_by_team: Optional[Dict[str, List[Dict[str, Any]]]] = None
    saved_by_team: Dict[str, List[Dict[str, Any]]] = {}

    if cached and (time.time() - cached[0]) < 300 and not force_refresh:
        target, raw, h2h, cutoff, standings_index, total_league_teams = copy.deepcopy(cached[1])
    else:
        ficha = t.ficha_completa.build_ficha_completa_payload(target_match, match_id, allow_live_fetch=False)
        target = dict(ficha['target'])
        target['match_id'] = str(match_id)
        ah = target.get('ah_num')
        target.update(home_target_ah=ah, away_target_ah=-ah if ah is not None else None)
        today = datetime.now(ZoneInfo('Europe/Madrid')).date()
        cutoff = today if al_dia else t._parse_date_obj(target.get('date')) or today
        tables = ficha.get('tables') or {}
        trh_by_team = _get_trh_rows_by_team()

        raw: Dict[str, List[Dict[str, Any]]] = {}
        for side in ('home', 'away'):
            raw[side] = _saved_team(target[side], target, cutoff, tables.get(side + '_all'), {}, trh_by_team)
            if force_refresh:
                raw[side], _ = t._fetch_team_bundle_live(
                    target[side],
                    target.get(side + '_id', ''),
                    target.get('league_id', ''),
                    str(match_id),
                    target['away' if side == 'home' else 'home'],
                    raw[side],
                    True,
                    True,
                    cutoff,
                    target.get('league_name', ''),
                )

        mirror_refs = tuple(
            {'match_id': r.get('match_id')}
            for side in ('home', 'away')
            for r in raw[side][:25]
            if r.get('match_id')
        )
        saved = t._saved_mirror_matches(mirror_refs) if mirror_refs else {}
        saved_by_team = _index_saved_payloads(saved)

        for row in [r for side in ('home', 'away') for r in raw[side][:25]]:
            rival_name = row.get('rival')
            if rival_name and rival_name not in raw:
                raw[rival_name] = _saved_team(rival_name, target, cutoff, [], saved_by_team, trh_by_team)

        h2h = ficha.get('h2h_history') or []
        standings_index, total_league_teams = _load_local_standings_index(target.get('league_id', ''))
        with _LOCK:
            if len(_CACHE) >= 12:
                _CACHE.pop(next(iter(_CACHE)))
            _CACHE[key] = (time.time(), copy.deepcopy((target, raw, h2h, cutoff, standings_index, total_league_teams)))

    target['home_rank'] = target.get('home_rank') or (target_match.get('home_standings') or {}).get('ranking', '')
    target['away_rank'] = target.get('away_rank') or (target_match.get('away_standings') or {}).get('ranking', '')
    ah, ou = target.get('ah_num'), target.get('ou_num')

    # Capas de condición real (siempre disponibles para Pilares y Motor O/U) + capas del scope activo
    venue_layers = {
        'home': t._filter_layer_rows(raw['home'], 'home', same_league, not window_6m),
        'away': t._filter_layer_rows(raw['away'], 'away', same_league, not window_6m),
    }
    total_layers = {
        'home': t._filter_layer_rows(raw['home'], None, same_league, not window_6m),
        'away': t._filter_layer_rows(raw['away'], None, same_league, not window_6m),
    }
    active_layers = venue_layers if scope == 'venue' else total_layers

    metrics: Dict[str, Dict[str, Any]] = {}
    for side in ('home', 'away'):
        metrics[side] = t._compute_team_layer_metrics(
            active_layers[side],
            ah if side == 'home' else (-ah if ah is not None else None),
            ou,
        )

    lenses: Dict[str, Dict[str, Any]] = {}
    cache_mutated = False
    for side, selected in (('home', anchor_home_match_id), ('away', anchor_away_match_id)):
        current_side = 'away' if side == 'home' else 'home'
        current = metrics[current_side]
        current_by_rival = t._index_by_rival(current['rows'])
        current_rival_keys = set(current_by_rival.keys())
        candidates = metrics[side]['rows'][:10]
        chosen = next(
            (r for r in candidates if selected and str(r.get('match_id')) == str(selected)),
            candidates[0] if candidates else {},
        )

        options: List[Dict[str, Any]] = []
        for candidate in candidates:
            rname = candidate.get('rival', '')
            if rname and rname not in raw:
                if trh_by_team is None:
                    trh_by_team = _get_trh_rows_by_team()
                extra_saved = t._saved_mirror_matches(({'match_id': candidate.get('match_id')},)) if candidate.get('match_id') else {}
                extra_idx = _index_saved_payloads(extra_saved) if extra_saved else {}
                raw[rname] = _saved_team(rname, target, cutoff, [], extra_idx, trh_by_team)
                cache_mutated = True
            ref_layer = t._filter_layer_rows(
                raw.get(rname, []),
                current_side if scope == 'venue' else None,
                same_league,
                not window_6m,
            )
            common_cnt = len(set(t._index_by_rival(ref_layer['rows']).keys()) & current_rival_keys)
            options.append({**candidate, 'common_count': common_cnt})

        chosen_name = chosen.get('rival', '')
        ref_rows = raw.get(chosen_name, [])
        live = False
        if force_refresh and chosen_name:
            ref_rows, live = t._fetch_team_bundle_live(
                chosen_name,
                chosen.get('rival_id', ''),
                target.get('league_id', ''),
                str(match_id),
                target[current_side],
                ref_rows,
                True,
                True,
                cutoff,
                target.get('league_name', ''),
                chosen.get('match_id', ''),
            )
            raw[chosen_name] = ref_rows
            cache_mutated = True

        ref_layer = t._filter_layer_rows(
            ref_rows,
            current_side if scope == 'venue' else None,
            same_league,
            not window_6m,
        )
        ref_metrics = t._compute_team_layer_metrics(ref_layer, None, ou)
        by_ref = t._index_by_rival(ref_metrics['rows'])
        pairs: List[Dict[str, Any]] = []
        for rival in sorted(set(by_ref.keys()) & current_rival_keys):
            b = current_by_rival[rival][0]
            a = next((cand for cand in by_ref[rival] if cand.get('venue') == b.get('venue')), by_ref[rival][0])
            perf, label, delta = pair_reading(a, b)
            same_v = a['venue'] == b['venue']
            v_left = 'H' if a['venue'] == 'home' else 'V'
            v_right = 'H' if b['venue'] == 'home' else 'V'
            pairs.append(
                dict(
                    rival=b.get('rival') or a.get('rival'),
                    ref_match=a,
                    eval_match=b,
                    perf=perf,
                    label=label,
                    delta_ah_adj=delta,
                    same_venue=same_v,
                    venue_rel=f"{v_left}={v_right}" if same_v else f"{v_left}≠{v_right}",
                )
            )
        pairs.sort(key=lambda p: p['eval_match'].get('date_iso') or '', reverse=True)
        pairs.sort(key=lambda p: 0 if p['same_venue'] else 1)

        used_ref = {_row_key(p['ref_match']) for p in pairs}
        used_current = {_row_key(p['eval_match']) for p in pairs}
        synthesis = synthesize(chosen, pairs, target, side, current)
        lenses[side] = dict(
            anchor=chosen,
            options=options,
            left_name=chosen_name or 'Sin ancla',
            right_name=target[current_side],
            condition='Condición Fuera (V=V)' if side == 'home' else 'Condición Casa (H=H)',
            left_metrics=ref_metrics,
            right_metrics=current,
            pairs=pairs,
            synthesis=synthesis,
            left_rest=[r for r in ref_metrics['rows'] if _row_key(r) not in used_ref],
            right_rest=[r for r in current['rows'] if _row_key(r) not in used_current],
            live_updated=live,
        )

    if cache_mutated:
        with _LOCK:
            _CACHE[key] = (time.time(), copy.deepcopy((target, raw, h2h, cutoff, standings_index, total_league_teams)))

    by_home = t._index_by_rival(metrics['home']['rows'])
    by_away = t._index_by_rival(metrics['away']['rows'])
    direct_pairs: List[Dict[str, Any]] = []
    for rival in sorted(set(by_home.keys()) & set(by_away.keys())):
        a = by_home[rival][0]
        b = next((cand for cand in by_away[rival] if cand.get('venue') == a.get('venue')), by_away[rival][0])
        perf, label, delta = _direct_pair_reading(a, b, target['home'], target['away'])
        same_v = a['venue'] == b['venue']
        v_left = 'H' if a['venue'] == 'home' else 'V'
        v_right = 'H' if b['venue'] == 'home' else 'V'
        direct_pairs.append(
            dict(
                rival=a.get('rival') or b.get('rival'),
                ref_match=a,
                eval_match=b,
                perf=perf,
                label=label,
                delta_ah_adj=delta,
                same_venue=same_v,
                venue_rel=f"{v_left}={v_right}" if same_v else f"{v_left}≠{v_right}",
            )
        )
    direct_pairs.sort(key=lambda p: p['ref_match'].get('date_iso') or '', reverse=True)
    direct_pairs.sort(key=lambda p: 0 if p['same_venue'] else 1)

    used_dh = {_row_key(p['ref_match']) for p in direct_pairs}
    used_da = {_row_key(p['eval_match']) for p in direct_pairs}
    valid_direct = [p for p in direct_pairs if p['delta_ah_adj'] is not None]
    direct_delta = round(sum(p['delta_ah_adj'] for p in valid_direct) / len(valid_direct), 2) if valid_direct else None

    s_home = lenses['home']['synthesis']
    s_away = lenses['away']['synthesis']
    consensus_agree = bool(s_home.get('signal_side') and s_home.get('signal_side') == s_away.get('signal_side'))
    if consensus_agree:
        consensus_label = s_home['ah_label']
        consensus_tone = s_home.get('signal_tone', 'neutral')
    elif s_home.get('signal_side') and not s_away.get('signal_side'):
        consensus_label = s_home['ah_label']
        consensus_tone = s_home.get('signal_tone', 'neutral')
    elif s_away.get('signal_side') and not s_home.get('signal_side'):
        consensus_label = s_away['ah_label']
        consensus_tone = s_away.get('signal_tone', 'neutral')
    else:
        consensus_label = 'LÍNEA AJUSTADA · NO BET'
        consensus_tone = 'neutral'

    lenses['direct'] = dict(
        left_name=target['home'],
        right_name=target['away'],
        condition='Condición Real (Casa vs Fuera)' if scope == 'venue' else 'Últimos 10 Totales',
        pairs=direct_pairs,
        left_rest=[r for r in metrics['home']['rows'] if _row_key(r) not in used_dh],
        right_rest=[r for r in metrics['away']['rows'] if _row_key(r) not in used_da],
        left_metrics=metrics['home'],
        right_metrics=metrics['away'],
        synthesis=dict(
            ah_label=consensus_label,
            signal_tone=consensus_tone,
            consensus_agree=consensus_agree,
            delta_medio=direct_delta,
            excluded=len(direct_pairs) - len(valid_direct),
            counts={
                'MEJORA': sum(p['perf'] == 'MEJORA' for p in direct_pairs),
                'IGUALA': sum(p['perf'] == 'IGUALA' for p in direct_pairs),
                'EMPEORA': sum(p['perf'] == 'EMPEORA' for p in direct_pairs),
            },
        ),
    )

    # Motor O/U estrictamente sobre Condición Real (Local Casa + Visitante Fuera)
    ou_real = _compute_real_venue_ou(
        target=target,
        home_venue_rows=venue_layers['home']['rows'],
        away_venue_rows=venue_layers['away']['rows'],
        home_total_rows=total_layers['home']['rows'],
        away_total_rows=total_layers['away']['rows'],
        lenses=lenses,
    )

    causal_audit, pillars, structured_prediction = _build_causal_pillars(
        target=target,
        target_match=target_match,
        raw=raw,
        home_venue_rows=venue_layers['home']['rows'],
        away_venue_rows=venue_layers['away']['rows'],
        home_active_rows=active_layers['home']['rows'],
        away_active_rows=active_layers['away']['rows'],
        standings_index=standings_index,
        total_league_teams=total_league_teams,
        lenses=lenses,
        ou_real=ou_real,
    )

    return dict(
        status='ok',
        version='analyst-5050-v3-causal',
        target=target,
        metrics=metrics,
        lenses=lenses,
        verdict_ou=ou_real,
        ou_real=ou_real,
        causal_audit=causal_audit,
        pillars=pillars,
        structured_prediction=structured_prediction,
        filters=dict(
            al_dia=al_dia,
            scope=scope,
            same_league=same_league,
            window_6m=window_6m,
            cutoff_date=cutoff.isoformat(),
        ),
        refresh_requested=force_refresh,
        stats_lazy=True,
    )
