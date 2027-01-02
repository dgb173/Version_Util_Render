# src/modules/estudio_scraper.py

import time
import logging
import copy
import os
import requests
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
import re
import json
import math
import threading
import html
import unicodedata
from contextlib import contextmanager
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import pandas as pd
from pathlib import Path
from . import sql_store
from .red_cards import extract_red_card_count_from_cell, normalize_red_card_stats_payload
LOGGER = logging.getLogger(__name__)
# Selenium imports removed
SELENIUM_AVAILABLE = False

# Playwright support for dynamic content
try:
    from playwright.sync_api import sync_playwright
    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    PLAYWRIGHT_AVAILABLE = False


# --- CONFIGURACIÓN GLOBAL ---
REGIONAL = os.getenv("GITHUB_ACTIONS") == "true"
if REGIONAL:
    from .fixture_names import teams, leagues

BASE_URL_OF = os.getenv("NOWGOAL_BASE_URL", "https://live.nowgoal.life" if REGIONAL else "https://www.nowgoal.net").rstrip("/")
SELENIUM_TIMEOUT_SECONDS_OF = 10
PLACEHOLDER_NODATA = "*(No disponible)*"
REQUEST_TIMEOUT_SECONDS = 10
REQUEST_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Connection": "keep-alive",
    "Referer": BASE_URL_OF,
}
_THAI_SCRIPT_RE = re.compile(r"[\u0E00-\u0E7F]")
_THAI_WOMEN_RE = re.compile(r"\(\s*ญ\s*\)")
_THAI_U_AGE_RE = re.compile(r"ยู\s*(\d{2})")


def _has_thai_script_of(value) -> bool:
    return bool(value and _THAI_SCRIPT_RE.search(str(value)))


def _normalize_thai_markers_of(value) -> str:
    if value is None:
        return ""
    text = str(value)
    text = _THAI_WOMEN_RE.sub("(W)", text)
    text = _THAI_U_AGE_RE.sub(r"U\1", text)
    return re.sub(r"\s+", " ", text).strip()


def _set_english_cookie_of(session, host_or_url: str) -> None:
    if not host_or_url:
        return
    from urllib.parse import urlparse
    raw = str(host_or_url).strip()
    hostname = urlparse(raw if "://" in raw else f"https://{raw}").hostname
    if not hostname:
        return
    targets = [hostname]
    parts = hostname.split(".")
    if len(parts) >= 2:
        root_domain = "." + ".".join(parts[-2:])
        if root_domain not in targets:
            targets.append(root_domain)
    for dom in targets:
        session.cookies.set("localUICulture", "1", domain=dom, path="/")
SOUP_CACHE_TTL_SECONDS = 45
STATS_CACHE_TTL_SECONDS = 300
ANALYSIS_CACHE_TTL_SECONDS = 120
STATS_CACHE_MAX_ENTRIES = max(4, int(os.getenv("STATS_CACHE_MAX_ENTRIES", "48")))
ANALYSIS_CACHE_MAX_ENTRIES = max(1, int(os.getenv("ANALYSIS_CACHE_MAX_ENTRIES", "8")))
ANALYSIS_MAX_CONCURRENCY = max(1, int(os.getenv("ANALYSIS_MAX_CONCURRENCY", "1")))
PLAYWRIGHT_MAX_CONCURRENCY = max(1, int(os.getenv("PLAYWRIGHT_MAX_CONCURRENCY", "1")))

_requests_session = None
_requests_session_lock = threading.Lock()
_soup_cache = {}
_soup_cache_lock = threading.Lock()
_stats_cache = {}
_stats_cache_lock = threading.Lock()
_analysis_cache = {}
_analysis_cache_lock = threading.Lock()
_analysis_semaphore = threading.BoundedSemaphore(ANALYSIS_MAX_CONCURRENCY)
_playwright_semaphore = threading.BoundedSemaphore(PLAYWRIGHT_MAX_CONCURRENCY)
_STATS_NOT_FOUND = object()


def _cache_policy(cache_dict):
    if cache_dict is _analysis_cache:
        return ANALYSIS_CACHE_TTL_SECONDS, ANALYSIS_CACHE_MAX_ENTRIES
    if cache_dict is _stats_cache:
        return STATS_CACHE_TTL_SECONDS, STATS_CACHE_MAX_ENTRIES
    return SOUP_CACHE_TTL_SECONDS, 24


def _prune_cache_locked(cache_dict, now, ttl_seconds, max_entries):
    expired = [
        cache_key
        for cache_key, entry in cache_dict.items()
        if not isinstance(entry, tuple)
        or len(entry) != 2
        or (now - entry[0]) > ttl_seconds
    ]
    for cache_key in expired:
        cache_dict.pop(cache_key, None)

    overflow = len(cache_dict) - max(0, int(max_entries))
    if overflow > 0:
        oldest = sorted(cache_dict, key=lambda cache_key: cache_dict[cache_key][0])
        for cache_key in oldest[:overflow]:
            cache_dict.pop(cache_key, None)


def _read_cache(cache_dict, key, ttl_seconds, lock):
    with lock:
        cache_ttl, max_entries = _cache_policy(cache_dict)
        _prune_cache_locked(cache_dict, time.time(), cache_ttl, max_entries)
        entry = cache_dict.get(key)
        if not entry:
            return None
        ts, value = entry
        if (time.time() - ts) > ttl_seconds:
            cache_dict.pop(key, None)
            return None
        return value

def _write_cache(cache_dict, key, value, lock):
    with lock:
        now = time.time()
        ttl_seconds, max_entries = _cache_policy(cache_dict)
        _prune_cache_locked(cache_dict, now, ttl_seconds, max_entries - 1)
        cache_dict[key] = (now, value)


def _get_cached_analysis(match_id: str):
    cached = _read_cache(_analysis_cache, match_id, ANALYSIS_CACHE_TTL_SECONDS, _analysis_cache_lock)
    if cached is None:
        return None
    return copy.deepcopy(cached)


def _set_cached_analysis(match_id: str, payload: dict):
    _write_cache(_analysis_cache, match_id, copy.deepcopy(payload), _analysis_cache_lock)

# --- FUNCIONES HELPER PARA PARSEO Y FORMATEO ---
def parse_ah_to_number_of(ah_line_str: str):
    if not isinstance(ah_line_str, str): return None
    s = ah_line_str.strip().replace(' ', '')
    if not s or s in ['-', '?']: return None
    original_starts_with_minus = ah_line_str.strip().startswith('-')
    try:
        if '/' in s:
            parts = s.split('/')
            if len(parts) != 2: return None
            p1_str, p2_str = parts[0], parts[1]
            val1 = float(p1_str)
            val2 = float(p2_str)
            if val1 < 0 and not p2_str.startswith('-') and val2 > 0:
                 val2 = -abs(val2)
            elif original_starts_with_minus and val1 == 0.0 and \
                 (p1_str == "0" or p1_str == "-0") and \
                 not p2_str.startswith('-') and val2 > 0:
                val2 = -abs(val2)
            return (val1 + val2) / 2.0
        else:
            return float(s)
    except (ValueError, IndexError):
        return None

def format_ah_as_decimal_string_of(ah_line_str: str, for_sheets=False, absolute=False):
    if not isinstance(ah_line_str, str) or not ah_line_str.strip() or ah_line_str.strip() in ['-', '?']:
        return ah_line_str.strip() if isinstance(ah_line_str, str) and ah_line_str.strip() in ['-','?'] else '-'
    numeric_value = parse_ah_to_number_of(ah_line_str)
    if numeric_value is None:
        return ah_line_str.strip() if ah_line_str.strip() in ['-','?'] else '-'
    if numeric_value == 0.0: return "0"
    sign = -1 if numeric_value < 0 else 1
    abs_num = abs(numeric_value)
    mod_val = abs_num % 1
    if mod_val == 0.0: abs_rounded = abs_num
    elif mod_val == 0.25: abs_rounded = math.floor(abs_num) + 0.25
    elif mod_val == 0.5: abs_rounded = abs_num
    elif mod_val == 0.75: abs_rounded = math.floor(abs_num) + 0.75
    else:
        if mod_val < 0.25: abs_rounded = math.floor(abs_num)
        elif mod_val < 0.75: abs_rounded = math.floor(abs_num) + 0.5
        else: abs_rounded = math.ceil(abs_num)
    final_value_signed = sign * abs_rounded
    
    if absolute:
        final_value_signed = abs(final_value_signed)

    if final_value_signed == 0.0: output_str = "0"
    elif abs(final_value_signed - round(final_value_signed, 0)) < 1e-9 : output_str = str(int(round(final_value_signed, 0)))
    elif abs(final_value_signed - (math.floor(final_value_signed) + 0.5)) < 1e-9: output_str = f"{final_value_signed:.1f}"
    elif abs(final_value_signed - (math.floor(final_value_signed) + 0.25)) < 1e-9 or \
         abs(final_value_signed - (math.floor(final_value_signed) + 0.75)) < 1e-9: output_str = f"{final_value_signed:.2f}".replace(".25", ".25").replace(".75", ".75")
    else: output_str = f"{final_value_signed:.2f}"
    if for_sheets:
        return "'" + output_str.replace('.', ',') if output_str not in ['-','?'] else output_str
    return output_str

def _df_to_rows(df):
    rows = []
    if df is None or df.empty:
        return rows
    for idx, row in df.iterrows():
        raw = str(idx)
        label = raw\
            .replace('Shots on Goal', 'Tiros a Puerta')\
            .replace('Shots', 'Tiros')\
            .replace('Dangerous Attacks', 'Ataques Peligrosos')\
            .replace('Attacks', 'Ataques')\
            .replace('Corner Kicks', 'Córners')\
            .replace('Corners', 'Córners')\
            .replace('Red Cards', 'Tarjetas Rojas')\
            .replace('Yellow Cards', 'Tarjetas Amarillas')\
            .replace('Ball Possession', 'Posesión')\
            .replace('Possession', 'Posesión')
        rows.append({
            'name': label,
            'label': label,
            'home': str(row.get('Casa', '')),
            'away': str(row.get('Fuera', ''))
        })
    return rows

# --- SISTEMA DE ANÁLISIS DE MERCADO ---
def check_handicap_cover(resultado_raw: str, ah_line_num: float, favorite_team_name: str, home_team_in_h2h: str, away_team_in_h2h: str, main_home_team_name: str):
    try:
        goles_h, goles_a = map(int, resultado_raw.split('-'))
        if ah_line_num == 0.0:
            if _history_team_key(main_home_team_name) == _history_team_key(home_team_in_h2h):
                if goles_h > goles_a: return ("CUBIERTO", True)
                elif goles_a > goles_h: return ("NO CUBIERTO", False)
                else: return ("PUSH", None)
            else:
                if goles_a > goles_h: return ("CUBIERTO", True)
                elif goles_h > goles_a: return ("NO CUBIERTO", False)
                else: return ("PUSH", None)
        
        if _history_team_key(favorite_team_name) == _history_team_key(home_team_in_h2h):
            favorite_margin = goles_h - goles_a
        elif _history_team_key(favorite_team_name) == _history_team_key(away_team_in_h2h):
            favorite_margin = goles_a - goles_h
        else:
            return ("indeterminado", None)
        
        if favorite_margin - abs(ah_line_num) > 0.05:
            return ("CUBIERTO", True)
        elif favorite_margin - abs(ah_line_num) < -0.05:
            return ("NO CUBIERTO", False)
        else:
            return ("PUSH", None)
    except (ValueError, TypeError, AttributeError):
        return ("indeterminado", None)

def check_goal_line_cover(resultado_raw: str, goal_line_num: float):
    try:
        goles_h, goles_a = map(int, resultado_raw.split('-'))
        total_goles = goles_h + goles_a
        if total_goles > goal_line_num:
            return ("SUPERADA (Over)", True)
        elif total_goles < goal_line_num:
            return (f"NO SUPERADA (UNDER)", False)
        else:
            return ("PUSH (Igual)", None)
    except (ValueError, TypeError):
        return ("indeterminado", None)

def _analizar_precedente_handicap(precedente_data, ah_actual_num, favorito_actual_name, main_home_team_name):
    res_raw = precedente_data.get('res_raw')
    ah_raw = precedente_data.get('ah_raw')
    home_team_precedente = precedente_data.get('home')
    away_team_precedente = precedente_data.get('away')

    if not res_raw or res_raw == '?-?':
        return {"html": "<li><span class='ah-value'>Hándicap:</span> No hay datos suficientes en este precedente.</li>", "movement": "N/A", "result": "N/A", "evaluation": "N/A", "is_covered": None}

    ah_historico_num = parse_ah_to_number_of(ah_raw)
    comparativa_texto = ""

    if ah_historico_num is not None and ah_actual_num is not None:
        formatted_ah_historico = format_ah_as_decimal_string_of(ah_raw)
        formatted_ah_actual = format_ah_as_decimal_string_of(str(ah_actual_num))
        line_movement_str = f"{formatted_ah_historico} → {formatted_ah_actual}"
        
        favorito_historico_name = None
        if ah_historico_num > 0:
            favorito_historico_name = home_team_precedente
        elif ah_historico_num < 0:
            favorito_historico_name = away_team_precedente
        
        if _history_team_key(favorito_actual_name) == _history_team_key(favorito_historico_name):
            if abs(ah_actual_num) > abs(ah_historico_num):
                comparativa_texto = f"El mercado considera a este equipo <strong>más favorito</strong> que en el precedente (movimiento: <strong style='color: green; font-size:1.2em;'>{line_movement_str}</strong>). "
            elif abs(ah_actual_num) < abs(ah_historico_num):
                comparativa_texto = f"El mercado considera a este equipo <strong>menos favorito</strong> que en el precedente (movimiento: <strong style='color: orange; font-size:1.2em;'>{line_movement_str}</strong>). "
            else:
                comparativa_texto = f"El mercado mantiene una línea de <strong>magnitud idéntica</strong> a la del precedente (<strong>{formatted_ah_historico}</strong>). "
        else:
            if favorito_historico_name and favorito_actual_name != "Ninguno (línea en 0)":
                comparativa_texto = f"Ha habido un <strong>cambio total de favoritismo</strong>. En el precedente el favorito era '{favorito_historico_name}' (movimiento: <strong style='color: red; font-size:1.2em;'>{line_movement_str}</strong>). "
            elif not favorito_historico_name:
                comparativa_texto = f"El mercado establece un favorito claro, considerándolo <strong>mucho más favorito</strong> que en el precedente (movimiento: <strong style='color: green; font-size:1.2em;'>{line_movement_str}</strong>). "
            else:
                comparativa_texto = f"El mercado <strong>ha eliminado al favorito</strong> ('{favorito_historico_name}') que existía en el precedente (movimiento: <strong style='color: orange; font-size:1.2em;'>{line_movement_str}</strong>). "
    else:
        comparativa_texto = "La cuota histórica no estaba disponible; se evalúa el marcador frente a la línea actual. "

    resultado_cover, cubierto = check_handicap_cover(res_raw, ah_actual_num, favorito_actual_name, home_team_precedente, away_team_precedente, main_home_team_name)
    
    if cubierto is True:
        cover_html = f"<span style='color: green; font-weight: bold;'>CUBIERTO ✅</span>"
    elif cubierto is False:
        cover_html = f"<span style='color: red; font-weight: bold;'>NO CUBIERTO ❌</span>"
    else:
        cover_html = f"<span style='color: #6c757d; font-weight: bold;'>{resultado_cover.upper()} 🤔</span>"

    
    # Formateo mejorado en dos filas
    score_fmt = res_raw.replace('-', ':')
    
    # Fila 1: Resultado y Equipos
    row1_html = (
        f"<div style='margin-bottom: 2px;'>"
        f"  <span style='color: #2563eb; font-weight: bold;'>{home_team_precedente}</span> "
        f"  <span style='font-weight: bold; padding: 0 4px;'>{score_fmt}</span> "
        f"  <span style='color: #f97316; font-weight: bold;'>{away_team_precedente}</span>"
        f"</div>"
    )

    # Fila 2: Análisis de cuota
    row2_html = (
        f"<div>"
        f"  <span class='ah-value'>Hándicap:</span> {comparativa_texto} "
        f"  La línea actual habría sido {cover_html}."
        f"</div>"
    )

    return {
        "html": f"<li style='margin-bottom: 8px;'>{row1_html}{row2_html}</li>",
        "movement": line_movement_str if 'line_movement_str' in locals() else "N/A",
        "result": score_fmt,
        "evaluation": resultado_cover,
        "is_covered": cubierto
    }

def _analizar_precedente_goles(precedente_data, goles_actual_num):
    res_raw = precedente_data.get('res_raw')
    if not res_raw or res_raw == '?-?':
        return "<li><span class='score-value'>Goles:</span> No hay datos suficientes en este precedente.</li>"
    try:
        total_goles = sum(map(int, res_raw.split('-')))
        resultado_cover, _ = check_goal_line_cover(res_raw, goles_actual_num)
        if 'SUPERADA' in resultado_cover:
            cover_html = f"<span style='color: green; font-weight: bold;'>{resultado_cover}</span>"
        elif 'NO SUPERADA' in resultado_cover:
            cover_html = f"<span style='color: red; font-weight: bold;'>{resultado_cover}</span>"
        else:
            cover_html = f"<span style='color: #6c757d; font-weight: bold;'>{resultado_cover}</span>"
        
        return f"<li><span class='score-value'>Goles:</span> El partido tuvo <strong>{total_goles} goles</strong>, por lo que la línea actual habría resultado {cover_html}.</li>"
    except (ValueError, TypeError):
        return "<li><span class='score-value'>Goles:</span> No se pudo procesar el resultado del precedente.</li>"

def identificar_boss_bot_h2h_col3(h2h_col3_data):
    """
    Identifica qué equipo es BOSS (fuerte) y cuál es BOT (débil) según el resultado del H2H Col3.
    
    Args:
        h2h_col3_data: Diccionario con datos del H2H Col3 (goles_home, goles_away, h2h_home_team_name, h2h_away_team_name)
    
    Returns:
        dict: {"boss_name": str, "bot_name": str, "tipo": "clara"|"empate"}
    """
    if not h2h_col3_data or h2h_col3_data.get('status') != 'found':
        return {"boss_name": None, "bot_name": None, "tipo": "sin_datos"}
    
    try:
        goles_h = int(h2h_col3_data.get('goles_home', 0))
        goles_a = int(h2h_col3_data.get('goles_away', 0))
        home_name = h2h_col3_data.get('h2h_home_team_name', '')
        away_name = h2h_col3_data.get('h2h_away_team_name', '')
        
        if goles_h > goles_a:
            return {"boss_name": home_name, "bot_name": away_name, "tipo": "clara"}
        elif goles_a > goles_h:
            return {"boss_name": away_name, "bot_name": home_name, "tipo": "clara"}
        else:
            return {"boss_name": None, "bot_name": None, "tipo": "empate"}
    except (ValueError, TypeError):
        return {"boss_name": None, "bot_name": None, "tipo": "error"}

def check_cobertura_ah(partido_data, equipo_analizado_name, main_home_name):
    """
    Verifica si un equipo CUBRIÓ o FALLÓ el handicap en un partido específico.
    
    Args:
        partido_data: Diccionario con datos del partido (score, handicap_line_raw, home_team, away_team)
        equipo_analizado_name: Nombre del equipo que estamos analizando
        main_home_name: Nombre del equipo local del partido principal (para determinar favorito)
    
    Returns:
        bool|None: True si CUBRIÓ, False si FALLÓ, None si PUSH o sin datos
    """
    if not partido_data:
        return None
    
    score = partido_data.get('score', '')
    ah_raw = partido_data.get('handicap_line_raw', '')
    home_team = partido_data.get('home_team', '')
    away_team = partido_data.get('away_team', '')
    
    if not score or not ah_raw or ah_raw in ['N/A', '-', '']:
        return None
    
    # Parsear el score (formato puede ser "1:2" o "1-2")
    score_clean = score.replace(':', '-')
    
    # Parsear el AH
    ah_num = parse_ah_to_number_of(ah_raw)
    if ah_num is None:
        return None
    
    # Determinar quién es favorito según el AH
    # AH positivo = Local favorito, AH negativo = Visitante favorito
    if ah_num > 0:
        favorito_name = home_team
    elif ah_num < 0:
        favorito_name = away_team
    else:
        favorito_name = home_team  # Si AH=0, consideramos empate, pero usamos local como referencia
    
    # Usar la función existente check_handicap_cover
    result_text, is_covered = check_handicap_cover(
        resultado_raw=score_clean,
        ah_line_num=abs(ah_num),
        favorite_team_name=favorito_name,
        home_team_in_h2h=home_team,
        away_team_in_h2h=away_team,
        main_home_team_name=main_home_name
    )
    
    return is_covered

def analizar_triangulacion(h2h_col3_data, prev_home_data, prev_away_data, main_home_name, main_away_name, current_ah):
    """
    Analiza la triangulación completa según la matriz de 13 casos de ANTIGRAVITY V3.0.
    
    Args:
        h2h_col3_data: Datos del H2H Col3
        prev_home_data: Datos del partido previo del local
        prev_away_data: Datos del partido previo del visitante
        main_home_name: Nombre del equipo local actual
        main_away_name: Nombre del equipo visitante actual
        current_ah: Handicap actual del partido
    
    Returns:
        dict: Diagnóstico completo con caso, señal, prioridad, recomendación
    """
    # Si no hay datos de H2H Col3, retornar N/A
    if not h2h_col3_data or h2h_col3_data.get('status') != 'found':
        return {
            "caso": None,
            "diagnostico": "Sin datos H2H Col3",
            "senal": "-",
            "prioridad": "N/A",
            "recomendacion_ah": "-",
            "explicacion": "No hay datos suficientes para análisis de triangulación",
            "etiqueta_inversa": False
        }
    
    # Identificar BOSS y BOT
    boss_bot = identificar_boss_bot_h2h_col3(h2h_col3_data)
    
    # Si fue empate, aplicar lógica de Tabla 3 (contexto INVERSA)
    if boss_bot['tipo'] == 'empate':
        return _analizar_caso_inversa(h2h_col3_data, prev_home_data, prev_away_data, main_home_name, main_away_name)
    
    # Determinar quién es favorito y underdog en el partido actual
    ah_num = parse_ah_to_number_of(current_ah) if current_ah else 0
    if ah_num is None:
        ah_num = 0
    
    if ah_num > 0:
        favorito_actual = main_home_name
        underdog_actual = main_away_name
    elif ah_num < 0:
        favorito_actual = main_away_name
        underdog_actual = main_home_name
    else:
        favorito_actual = main_home_name  # Empate técnico, usamos local
        underdog_actual = main_away_name
    
    # Determinar quién jugó contra quién en los partidos previos
    # Necesitamos saber si el favorito jugó contra BOSS o BOT, y lo mismo para el underdog
    
    # Para el favorito: verificar si jugó contra BOSS o BOT
    fav_prev_data = prev_home_data if favorito_actual == main_home_name else prev_away_data
    dog_prev_data = prev_away_data if underdog_actual == main_away_name else prev_home_data
    
    if not fav_prev_data or not dog_prev_data:
        return {
            "caso": None,
            "diagnostico": "Datos incompletos",
            "senal": "-",
            "prioridad": "N/A",
            "recomendacion_ah": "-",
            "explicacion": "No hay datos de partidos previos",
            "etiqueta_inversa": False
        }
    
    # Identificar contra quién jugó cada uno
    fav_rival = fav_prev_data.get('away_team') if favorito_actual == main_home_name else fav_prev_data.get('home_team')
    dog_rival = dog_prev_data.get('away_team') if underdog_actual == main_away_name else dog_prev_data.get('home_team')
    
    # Verificar si jugaron contra el mismo rival (Cruce Simétrico) o diferentes (Cruce Asimétrico)
    mismo_rival = fav_rival and dog_rival and fav_rival.lower() == dog_rival.lower()
    
    # Verificar cobertura de cada uno
    fav_cubrio = check_cobertura_ah(fav_prev_data, favorito_actual, main_home_name)
    dog_cubrio = check_cobertura_ah(dog_prev_data, underdog_actual, main_home_name)
    
    if mismo_rival:
        # TABLA 2: Cruce Simétrico
        return _analizar_caso_simetrico(fav_cubrio, dog_cubrio, fav_rival, boss_bot, current_ah, favorito_actual)
    else:
        # TABLA 1: Cruce Asimétrico
        return _analizar_caso_asimetrico(fav_cubrio, dog_cubrio, fav_rival, dog_rival, boss_bot, current_ah, favorito_actual)

def _analizar_caso_asimetrico(fav_cubrio, dog_cubrio, fav_rival, dog_rival, boss_bot, current_ah, favorito_actual):
    """Analiza casos de la Tabla 1: Cruce Asimétrico"""
    boss = boss_bot.get('boss_name', '').lower()
    bot = boss_bot.get('bot_name', '').lower()
    
    fav_rival_lower = fav_rival.lower() if fav_rival else ''
    dog_rival_lower = dog_rival.lower() if dog_rival else ''
    
    fav_jugo_vs_boss = boss in fav_rival_lower
    dog_jugo_vs_boss = boss in dog_rival_lower
    fav_jugo_vs_bot = bot in fav_rival_lower
    dog_jugo_vs_bot = bot in dog_rival_lower
    
    # Caso #1: LA APLANADORA - Fav vs BOSS CUBRIÓ + Dog vs BOT FALLÓ
    if fav_jugo_vs_boss and dog_jugo_vs_bot and fav_cubrio == True and dog_cubrio == False:
        return {
            "caso": 1,
            "diagnostico": "LA APLANADORA",
            "senal": "🚀",
            "prioridad": "MAXIMA",
            "recomendacion_ah": f"Favorito -1.5",
            "explicacion": "El Favorito resistió al Jefe; el Dog no pudo con el Empleado. Diferencia abismal.",
            "etiqueta_inversa": False
        }
    
    # Caso #2: VALOR OCULTO - Fav vs BOSS FALLÓ (poco) + Dog vs BOT FALLÓ
    if fav_jugo_vs_boss and dog_jugo_vs_bot and fav_cubrio == False and dog_cubrio == False:
        return {
            "caso": 2,
            "diagnostico": "VALOR OCULTO",
            "senal": "🛡️",
            "prioridad": "MEDIA",
            "recomendacion_ah": f"Favorito -0.5",
            "explicacion": "El Fav perdió con la élite. El Dog es mediocre. El mercado castiga al Fav injustamente.",
            "etiqueta_inversa": False
        }
    
    # Caso #3: LA TRAMPA MORTAL - Fav vs BOT FALLÓ + Dog vs BOSS CUBRIÓ
    if fav_jugo_vs_bot and dog_jugo_vs_boss and fav_cubrio == False and dog_cubrio == True:
        return {
            "caso": 3,
            "diagnostico": "LA TRAMPA MORTAL",
            "senal": "💣",
            "prioridad": "MAXIMA",
            "recomendacion_ah": f"Lay Fav / Gana Dog",
            "explicacion": "El Fav falló la prueba fácil. El Dog pasó la difícil. El Fav es mentira.",
            "etiqueta_inversa": False
        }
    
    # Caso #4: LÓGICA ESTÁNDAR - Fav vs BOT CUBRIÓ + Dog vs BOSS FALLÓ
    if fav_jugo_vs_bot and dog_jugo_vs_boss and fav_cubrio == True and dog_cubrio == False:
        return {
            "caso": 4,
            "diagnostico": "LÓGICA ESTÁNDAR",
            "senal": "⚖️",
            "prioridad": "BAJA",
            "recomendacion_ah": f"Pass / Fav -0.25",
            "explicacion": "El Fav cumplió, el Dog falló. No hay mucho valor, cuota justa.",
            "etiqueta_inversa": False
        }
    
    # Caso #5: CHOQUE DE TRENES - Ambos CUBRIERON contra rivales de diferente nivel
    if fav_cubrio == True and dog_cubrio == True:
        return {
            "caso": 5,
            "diagnostico": "CHOQUE DE TRENES",
            "senal": "✅",
            "prioridad": "MEDIA",
            "recomendacion_ah": f"Favorito Win",
            "explicacion": "Ambos vienen en buena dinámica relativa. El Fav es mejor por calidad de rival.",
            "etiqueta_inversa": False
        }
    
    # Caso #6: CHOQUE DE COJOS - Ambos FALLARON
    if fav_cubrio == False and dog_cubrio == False:
        return {
            "caso": 6,
            "diagnostico": "CHOQUE DE COJOS",
            "senal": "🗑️",
            "prioridad": "SKIP",
            "recomendacion_ah": "SKIP (NO BET)",
            "explicacion": "Ambos lo hicieron mal. Partido de azar puro.",
            "etiqueta_inversa": False
        }
    
    # Caso por defecto
    return {
        "caso": None,
        "diagnostico": "Sin clasificar",
        "senal": "-",
        "prioridad": "N/A",
        "recomendacion_ah": "-",
        "explicacion": "Combinación no catalogada en matriz asimétrica",
        "etiqueta_inversa": False
    }

def _analizar_caso_simetrico(fav_cubrio, dog_cubrio, rival_comun, boss_bot, current_ah, favorito_actual):
    """Analiza casos de la Tabla 2: Cruce Simétrico"""
    boss = boss_bot.get('boss_name', '').lower()
    rival_lower = rival_comun.lower() if rival_comun else ''
    
    jugaron_vs_boss = boss in rival_lower
    
    # Caso #7: JERARQUÍA CLARA - Ambos vs BOSS, Fav CUBRIÓ, Dog FALLÓ
    if jugaron_vs_boss and fav_cubrio == True and dog_cubrio == False:
        return {
            "caso": 7,
            "diagnostico": "JERARQUÍA CLARA",
            "senal": "✅",
            "prioridad": "ALTA",
            "recomendacion_ah": f"Favorito -0.75",
            "explicacion": "Ante la máxima exigencia, solo el Fav respondió.",
            "etiqueta_inversa": False
        }
    
    # Caso #8: FALSO FAVORITO - Ambos vs BOSS, Fav FALLÓ, Dog CUBRIÓ
    if jugaron_vs_boss and fav_cubrio == False and dog_cubrio == True:
        return {
            "caso": 8,
            "diagnostico": "FALSO FAVORITO",
            "senal": "💎",
            "prioridad": "MAXIMA",
            "recomendacion_ah": f"Gana Dog (+AH)",
            "explicacion": "El Dog jugó mejor contra el equipo fuerte.",
            "etiqueta_inversa": False
        }
    
    # Caso #9: CUMPLIMIENTO - Ambos vs BOT, Fav CUBRIÓ, Dog FALLÓ
    if not jugaron_vs_boss and fav_cubrio == True and dog_cubrio == False:
        return {
            "caso": 9,
            "diagnostico": "CUMPLIMIENTO",
            "senal": "🚀",
            "prioridad": "ALTA",
            "recomendacion_ah": f"Favorito -1.0",
            "explicacion": "El Fav gana a los malos, el Dog sufre con los malos.",
            "etiqueta_inversa": False
        }
    
    # Caso #10: INCOMPETENCIA - Ambos vs BOT, Fav FALLÓ, Dog CUBRIÓ
    if not jugaron_vs_boss and fav_cubrio == False and dog_cubrio == True:
        return {
            "caso": 10,
            "diagnostico": "INCOMPETENCIA",
            "senal": "💣",
            "prioridad": "MAXIMA",
            "recomendacion_ah": f"Lay Fav",
            "explicacion": "El Fav no gana ni a los malos. El Dog sí.",
            "etiqueta_inversa": False
        }
    
    # Caso por defecto
    return {
        "caso": None,
        "diagnostico": "Sin clasificar",
        "senal": "-",
        "prioridad": "N/A",
        "recomendacion_ah": "-",
        "explicacion": "Combinación no catalogada en matriz simétrica",
        "etiqueta_inversa": False
    }

def _analizar_caso_inversa(h2h_col3_data, prev_home_data, prev_away_data, main_home_name, main_away_name):
    """Analiza casos de la Tabla 3: Contexto INVERSA (cuando H2H Col3 fue empate)"""
    # Verificar si ambos empataron
    try:
        ph_score = prev_home_data.get('score', '').replace(':', '-')
        pa_score = prev_away_data.get('score', '').replace(':', '-')
        
        ph_goles = ph_score.split('-') if '-' in ph_score else []
        pa_goles = pa_score.split('-') if '-' in pa_score else []
        
        ambos_empataron = False
        if len(ph_goles) == 2 and len(pa_goles) == 2:
            ph_h, ph_a = int(ph_goles[0]), int(ph_goles[1])
            pa_h, pa_a = int(pa_goles[0]), int(pa_goles[1])
            ambos_empataron = (ph_h == ph_a) and (pa_h == pa_a)
        
        # Caso #11: BLOQUEO DEFENSIVO - Ambos empataron
        if ambos_empataron:
            return {
                "caso": 11,
                "diagnostico": "BLOQUEO DEFENSIVO",
                "senal": "🧊",
                "prioridad": "MEDIA",
                "recomendacion_ah": "UNDER 2.5",
                "explicacion": "Nadie tiene ventaja real. El mercado espera pocos goles.",
                "etiqueta_inversa": True
            }
    except (ValueError, TypeError, AttributeError):
        pass
    
    # Para casos #12 y #13 necesitaría más contexto sobre quién ganó/perdió y si jugaron local/fuera
    # Por ahora retornamos un caso genérico de INVERSA
    return {
        "caso": None,
        "diagnostico": "INVERSA (Empate H2H)",
        "senal": "⚖️",
        "prioridad": "BAJA",
        "recomendacion_ah": "-",
        "explicacion": "El H2H Col3 fue empate. Análisis de patrón inverso requiere más datos.",
        "etiqueta_inversa": True
    }

def generar_analisis_completo_mercado(main_odds, h2h_data, home_name, away_name, prev_home_data=None, prev_away_data=None):
    ah_actual_str = format_ah_as_decimal_string_of(main_odds.get('ah_linea_raw', '-'))
    ah_actual_num = parse_ah_to_number_of(ah_actual_str)
    goles_actual_num = parse_ah_to_number_of(main_odds.get('goals_linea_raw', '-'))

    favorito_name, favorito_html = "Ninguno (línea en 0)", "Ninguno (línea en 0)"
    if ah_actual_num is not None:
        if ah_actual_num < 0:
            # AH Negativo significa que el VISITANTE es favorito (según lógica Nowgoal/Feedback)
            favorito_name, favorito_html = away_name, f"<span class='away-color'>{away_name}</span>"
        elif ah_actual_num > 0:
            # AH Positivo significa que el LOCAL es favorito
            favorito_name, favorito_html = home_name, f"<span class='home-color'>{home_name}</span>"
    
    titulo_html = f"<p style='margin-bottom: 12px;'><strong>📊 Análisis de Mercado vs. Histórico H2H</strong><br><span style='font-style: italic; font-size: 0.9em;'>Líneas actuales: AH {ah_actual_str} / Goles {main_odds.get('goals_linea_raw', '-')} | Favorito: {favorito_html}</span></p>"

    precedente_estadio = {
        'res_raw': h2h_data.get('res1_raw'), 'ah_raw': h2h_data.get('ah1'),
        'home': home_name, 'away': away_name, 'match_id': h2h_data.get('match1_id')
    }
    sintesis_ah_estadio_data = _analizar_precedente_handicap(precedente_estadio, ah_actual_num, favorito_name, home_name)
    sintesis_ah_estadio = sintesis_ah_estadio_data["html"]
    sintesis_goles_estadio = _analizar_precedente_goles(precedente_estadio, goles_actual_num)
    
    analisis_estadio_html = (
        f"<div style='margin-bottom: 10px;'>"
        f"  <strong style='font-size: 1.05em;'>🏟️ Análisis del Precedente en Este Estadio</strong>"
        f"  <ul style='margin: 5px 0 0 20px; padding-left: 0;'>{sintesis_ah_estadio}{sintesis_goles_estadio}</ul>"
        f"</div>"
    )

    precedente_general_id = h2h_data.get('match6_id')
    
    if precedente_estadio['match_id'] and precedente_general_id and precedente_estadio['match_id'] == precedente_general_id:
        analisis_general_html = (
            "<div style='margin-top: 10px;'>"
            "  <strong>✈️ Análisis del H2H General Más Reciente</strong>"
            "  <p style='margin: 5px 0 0 20px; font-style: italic; font-size: 0.9em;'>"
            "    El precedente es el mismo partido analizado arriba."
            "  </p>"
            "</div>"
        )
    else:
        precedente_general = {
            'res_raw': h2h_data.get('res6_raw'),
            'ah_raw': h2h_data.get('ah6'),
            'home': h2h_data.get('h2h_gen_home'),
            'away': h2h_data.get('h2h_gen_away'),
            'match_id': precedente_general_id
        }
        sintesis_ah_general_data = _analizar_precedente_handicap(precedente_general, ah_actual_num, favorito_name, home_name)
        sintesis_ah_general = sintesis_ah_general_data["html"]
        sintesis_goles_general = _analizar_precedente_goles(precedente_general, goles_actual_num)
        
        analisis_general_html = (
            f"<div>"
            f"  <strong style='font-size: 1.05em;'>✈️ Análisis del H2H General Más Reciente</strong>"
            f"  <ul style='margin: 5px 0 0 20px; padding-left: 0;'>{sintesis_ah_general}{sintesis_goles_general}</ul>"
            f"</div>"
        )
    
    # Extraer datos del H2H Col3
    h2h_col3_data = h2h_data.get('col3_data', {})
    
    # Analizar triangulación si hay datos disponibles
    triangulacion_data = analizar_triangulacion(
        h2h_col3_data=h2h_col3_data,
        prev_home_data=prev_home_data,
        prev_away_data=prev_away_data,
        main_home_name=home_name,
        main_away_name=away_name,
        current_ah=main_odds.get('ah_linea_raw', '')
    )
        
    html_output = f"""
    <div style="border-left: 4px solid #1E90FF; padding: 12px 15px; margin-top: 15px; background-color: #f0f2f6; border-radius: 5px; font-size: 0.95em;">
        {titulo_html}
        {analisis_estadio_html}
        {analisis_general_html}
    </div>
    """
    
    structured_data = {
        "stadium": {
            "match_id": h2h_data.get('match1_id'),
            "movement": sintesis_ah_estadio_data.get("movement"),
            "result": sintesis_ah_estadio_data.get("result"),
            "evaluation": sintesis_ah_estadio_data.get("evaluation"),
            "is_covered": sintesis_ah_estadio_data.get("is_covered"),
            "date": h2h_data.get('date1'),
            "home": home_name,
            "away": away_name,
            "home_red": h2h_data.get('home_red_stadium'),
            "away_red": h2h_data.get('away_red_stadium'),
        },
        "general": {
            "match_id": precedente_general_id if 'sintesis_ah_general_data' in locals() else (precedente_estadio['match_id'] if precedente_estadio['match_id'] == precedente_general_id else None),
            "movement": sintesis_ah_general_data.get("movement") if 'sintesis_ah_general_data' in locals() else (sintesis_ah_estadio_data.get("movement") if precedente_estadio['match_id'] == precedente_general_id else "N/A"),
            "result": sintesis_ah_general_data.get("result") if 'sintesis_ah_general_data' in locals() else (sintesis_ah_estadio_data.get("result") if precedente_estadio['match_id'] == precedente_general_id else "N/A"),
            "evaluation": sintesis_ah_general_data.get("evaluation") if 'sintesis_ah_general_data' in locals() else (sintesis_ah_estadio_data.get("evaluation") if precedente_estadio['match_id'] == precedente_general_id else "N/A"),
            "is_covered": sintesis_ah_general_data.get("is_covered") if 'sintesis_ah_general_data' in locals() else (sintesis_ah_estadio_data.get("is_covered") if precedente_estadio['match_id'] == precedente_general_id else None),
            "date": h2h_data.get('date6') if 'sintesis_ah_general_data' in locals() else (h2h_data.get('date1') if precedente_estadio['match_id'] == precedente_general_id else "N/A"),
            "home": h2h_data.get('h2h_gen_home') if 'sintesis_ah_general_data' in locals() else (home_name if precedente_estadio['match_id'] == precedente_general_id else None),
            "away": h2h_data.get('h2h_gen_away') if 'sintesis_ah_general_data' in locals() else (away_name if precedente_estadio['match_id'] == precedente_general_id else None),
            "home_red": h2h_data.get('home_red_gen') if 'sintesis_ah_general_data' in locals() else (h2h_data.get('home_red_stadium') if precedente_estadio['match_id'] == precedente_general_id else None),
            "away_red": h2h_data.get('away_red_gen') if 'sintesis_ah_general_data' in locals() else (h2h_data.get('away_red_stadium') if precedente_estadio['match_id'] == precedente_general_id else None),
        },
        "triangulacion": triangulacion_data
    }
    
    return html_output, structured_data


def _build_historical_matches_list_html(home_matches, away_matches, home_team_name, away_team_name):
    if not home_matches and not away_matches:
        return ""

    html = "<div class='historical-matches-container'><div class='row'>"

    def build_table(matches, title, team_name, is_home_context):
        if not matches: return ""
        
        table_html = f"""
        <div class="col-lg-6">
            <div class="card mb-3">
                <div class="card-header bg-light">
                    <h6 class="mb-0"><strong>{title}</strong> <small class="text-muted">({team_name})</small></h6>
                </div>
                <div class="table-responsive">
                    <table class="table table-sm table-hover mb-0" style="font-size: 0.85rem;">
                        <thead class="table-light">
                            <tr>
                                <th>Liga</th>
                                <th>Fecha</th>
                                <th class="text-end">Local</th>
                                <th class="text-center">Res</th>
                                <th>Visitante</th>
                                <th class="text-center">AH</th>
                                <th class="text-center">O/U</th>
                            </tr>
                        </thead>
                        <tbody>
        """
        
        for m in matches:
            date = m.get('date', '-')
            league = m.get('league_id_hist', '-')
            home = m.get('home', '-')
            away = m.get('away', '-')
            score = m.get('score', '-')
            ah = m.get('ahLine', '-')
            ou = m.get('ouLine', '-')
            
            # Highlight logic
            home_class = "fw-bold text-primary" if team_name.lower() in home.lower() else ""
            away_class = "fw-bold text-primary" if team_name.lower() in away.lower() else ""
            
            # Score coloring (simple win/loss logic if possible, otherwise just bold)
            score_style = "font-weight:bold;"
            
            table_html += f"""
                        <tr>
                            <td>{league}</td>
                            <td>{date}</td>
                            <td class="text-end {home_class}">{home}</td>
                            <td class="text-center" style="{score_style}">{score}</td>
                            <td class="{away_class}">{away}</td>
                            <td class="text-center"><span class="badge bg-light text-dark border">{ah}</span></td>
                            <td class="text-center"><span class="badge bg-light text-dark border">{ou}</span></td>
                        </tr>
            """
        
        table_html += """
                        </tbody>
                    </table>
                </div>
            </div>
        </div>
        """
        return table_html

    if home_matches:
        html += build_table(home_matches, "Partidos en Casa", home_team_name, True)
    
    if away_matches:
        html += build_table(away_matches, "Partidos Fuera", away_team_name, False)

    html += "</div></div>"
    return html

def _calculate_stats_for_matches(matches, team_name):
    stats = {'W': 0, 'D': 0, 'L': 0, 'O': 0, 'U': 0, 'Push': 0, 'HasOU': False}
    for m in matches:
        score_raw = m.get('score_raw', '')
        if not score_raw or '-' not in score_raw: continue
        try:
            parts = score_raw.split('-')
            h_s = int(parts[0])
            a_s = int(parts[1])
        except:
            continue
            
        is_home_team = _history_team_key(team_name) == _history_team_key(m.get('home'))
        
        # W/D/L
        if is_home_team:
            if h_s > a_s: stats['W'] += 1
            elif h_s == a_s: stats['D'] += 1
            else: stats['L'] += 1
        else:
            if a_s > h_s: stats['W'] += 1
            elif a_s == h_s: stats['D'] += 1
            else: stats['L'] += 1
            
        # O/U - Requires ouLine to be present and numeric
        ou_line_str = m.get('ouLine', 'N/A')
        if ou_line_str and ou_line_str not in ['-', 'N/A', '?']:
            try:
                line = float(ou_line_str)
                total = h_s + a_s
                stats['HasOU'] = True
                if total > line: stats['O'] += 1
                elif total < line: stats['U'] += 1
                else: stats['Push'] += 1
            except:
                pass
                
    return stats

def _build_historical_matches_list_html(home_matches, away_matches, home_team_name, away_team_name):
    if not home_matches and not away_matches:
        return ""

    html = "<div class='historical-matches-container'><div class='row'>"

    def build_table(matches, title, team_name, is_home_context):
        if not matches: return ""
        
        stats = _calculate_stats_for_matches(matches, team_name)
        
        table_html = f"""
        <div class="col-lg-6">
            <div class="card mb-3">
                <div class="card-header bg-light">
                    <h6 class="mb-0"><strong>{title}</strong> <small class="text-muted">({team_name})</small></h6>
                </div>
                <div class="table-responsive">
                    <table class="table table-sm table-hover mb-0" style="font-size: 0.85rem;">
                        <thead class="table-light">
                            <tr>
                                <th>Liga</th>
                                <th>Fecha</th>
                                <th class="text-end">Local</th>
                                <th class="text-center">Res</th>
                                <th>Visitante</th>
                                <th class="text-center">AH</th>

                            </tr>
                        </thead>
                        <tbody>
        """
        
        for m in matches:
            date = m.get('date', '-')
            league = m.get('league_id_hist', '-')
            home = m.get('home', '-')
            away = m.get('away', '-')
            score = m.get('score', '-')
            ah = m.get('ahLine', '-')
            ou = m.get('ouLine', '-')
            
            # Highlight logic
            home_class = "fw-bold text-primary" if team_name.lower() in home.lower() else ""
            away_class = "fw-bold text-primary" if team_name.lower() in away.lower() else ""
            
            # Score coloring
            score_style = "font-weight:bold;"
            
            table_html += f"""
                        <tr>
                            <td>{league}</td>
                            <td>{date}</td>
                            <td class="text-end {home_class}">{home}</td>
                            <td class="text-center" style="{score_style}">{score}</td>
                            <td class="{away_class}">{away}</td>
                            <td class="text-center"><span class="badge bg-light text-dark border">{ah}</span></td>

                        </tr>
            """
        
        table_html += """
                        </tbody>
                    </table>
                </div>
                <div class="card-footer bg-white">
                    <div class="d-flex justify-content-around text-center" style="font-size: 0.9rem;">
        """
        
        # Add Stats
        table_html += f"""
                        <div>
                            <span class="text-success fw-bold">V: {stats['W']}</span> | 
                            <span class="text-muted fw-bold">E: {stats['D']}</span> | 
                            <span class="text-danger fw-bold">D: {stats['L']}</span>
                        </div>
        """
        

            
        table_html += """
                    </div>
                </div>
            </div>
        </div>
        """
        return table_html

    if home_matches:
        html += build_table(home_matches, "Partidos en Casa", home_team_name, True)
    
    if away_matches:
        html += build_table(away_matches, "Partidos Fuera", away_team_name, False)

    html += "</div></div>"
    return html

# --- FUNCIONES DE EXTRACCIÓN DE DATOS ---
def extract_vs_market_odds(soup):
    """Extrae AH y O/U históricos, priorizando Bet365 (8) y Crown (3)."""
    odds_map = {}
    if not soup:
        return odds_map
    
    script_content = None
    for script in soup.find_all('script'):
        if script.string and 'var Vs_hOdds' in script.string:
            script_content = script.string
            break
            
    if not script_content:
        return odds_map
    
    try:
        # Extraer el array Vs_hOdds = [[...]];
        match = re.search(r'var Vs_hOdds\s*=\s*(\[\[.*?\]\]);', script_content, re.DOTALL)
        if match:
            raw_data = match.group(1)
            # Limpiar para JSON
            raw_data = raw_data.replace("'", '"')
            # Manejar posibles trailing commas o ,,
            while ',,' in raw_data:
                raw_data = raw_data.replace(',,', ',null,')
            
            data = json.loads(raw_data)
            
            # Formato de NowGoal (FT):
            # [ID, casa, AH home, AH inicial, AH away, AH home final,
            #  AH final, AH away final, O/U inicial, O/U final, ...]
            temp_map = {}
            for row in data:
                if len(row) < 10:
                    continue
                mid = str(row[0])
                bookie = row[1]
                
                ah_init = str(row[3]) if row[3] not in (None, "", "null") else "N/A"
                ah_fin = str(row[6]) if row[6] not in (None, "", "null") else "N/A"
                ou_init = str(row[8]) if row[8] not in (None, "", "null") else "N/A"
                ou_fin = str(row[9]) if row[9] not in (None, "", "null") else "N/A"

                if ah_init in ("N/A", "", "-") and ah_fin not in ("N/A", "", "-"):
                    ah_init = ah_fin
                if ou_init in ("N/A", "", "-") and ou_fin not in ("N/A", "", "-"):
                    ou_init = ou_fin

                temp_map.setdefault(mid, {})[bookie] = {
                    "bookmaker_id": bookie,
                    "ah_initial": ah_init,
                    "ah_final": ah_fin,
                    "ou_initial": ou_init,
                    "ou_final": ou_fin,
                }

            for mid, bookies in temp_map.items():
                selected = bookies.get(8) or bookies.get("8") or bookies.get(3) or bookies.get("3")
                if selected is None and bookies:
                    selected = next(iter(bookies.values()))
                if selected:
                    odds_map[mid] = selected
                    clean_m = "".join(filter(str.isdigit, str(mid)))
                    if clean_m and clean_m != mid:
                        odds_map[clean_m] = selected
                    
    except Exception as e:
        print(f"Error parsing Vs_hOdds: {e}")
        
    return odds_map


def extract_vs_odds(soup):
    """Compatibilidad: retorna únicamente el AH inicial por partido."""
    return {
        match_id: market.get("ah_initial", "N/A")
        for match_id, market in extract_vs_market_odds(soup).items()
    }

def get_match_details_from_row_of(row_element, score_class_selector='score', source_table_type='h2h', odds_map=None):
    try:
        cells = row_element.find_all('td')
        home_idx, score_idx, away_idx, ah_idx = 2, 3, 4, 11
        if len(cells) <= away_idx:
            return None
        date_span = cells[1].find('span', attrs={'name': 'timeData'})
        # Priorizar data-t si existe (formato YYYY-MM-DD HH:MM:SS)
        if date_span and date_span.get('data-t'):
             date_txt = date_span.get('data-t', '').split(' ')[0]
        elif cells[1].get('data-t'):
             date_txt = cells[1].get('data-t', '').split(' ')[0]
        else:
             date_txt = date_span.get_text(strip=True) if date_span else ''
        
        def get_cell_txt(idx):
            a = cells[idx].find('a')
            return a.get_text(strip=True) if a else cells[idx].get_text(strip=True)
        
        home, away = get_cell_txt(home_idx), get_cell_txt(away_idx)
        home_red = extract_red_card_count_from_cell(cells[home_idx])
        away_red = extract_red_card_count_from_cell(cells[away_idx])
        links = row_element.find_all("a", onclick=True)
        team_ids = []
        for link in links[:2]:
            id_match = re.search(r"team\((\d+)\)", link.get("onclick", ""))
            team_ids.append(id_match.group(1) if id_match else None)
        home_id = team_ids[0] if len(team_ids) > 0 else None
        away_id = team_ids[1] if len(team_ids) > 1 else None

        if not home or not away: return None
        score_cell = cells[score_idx]
        score_span = score_cell.find('span', class_=lambda c: isinstance(c, str) and score_class_selector in c)
        score_raw_text = (score_span.get_text(strip=True) if score_span else score_cell.get_text(strip=True)) or ''
        m = re.search(r'(\d+)\s*-\s*(\d+)', score_raw_text)
        score_raw, score_fmt = (f"{m.group(1)}-{m.group(2)}", f"{m.group(1)}:{m.group(2)}") if m else ('?-?', '?:?')
        ah_line_raw = 'N/A'
        if len(cells) > ah_idx:
            ah_cell = cells[ah_idx]
            ah_line_raw = (ah_cell.get('data-o') or ah_cell.text).strip() or 'N/A'

        match_index = row_element.get('index') or row_element.get('data-id') or row_element.get('id')
        if not match_index:
            for cell_item in [score_cell] + list(cells):
                if not cell_item:
                    continue
                onclick_attr = cell_item.get('onclick', '')
                if onclick_attr:
                    m_idx = re.search(r'(?:soccerInPage\.detail|detail|analysis)\s*\(\s*(\d+)', onclick_attr)
                    if not m_idx:
                        m_idx = re.search(r'(\d{5,10})', onclick_attr)
                    if m_idx:
                        match_index = m_idx.group(1)
                        break
                for ch in cell_item.find_all(True):
                    ch_onclick = ch.get('onclick', '')
                    if ch_onclick:
                        m_idx = re.search(r'(?:soccerInPage\.detail|detail|analysis)\s*\(\s*(\d+)', ch_onclick) or re.search(r'(\d{5,10})', ch_onclick)
                        if m_idx:
                            match_index = m_idx.group(1)
                            break
                    ch_href = ch.get('href', '')
                    if ch_href:
                        m_idx = re.search(r'/(?:analysis|live-)(\d+)', ch_href)
                        if m_idx:
                            match_index = m_idx.group(1)
                            break
                if match_index:
                    break
        clean_match_index = "".join(filter(str.isdigit, str(match_index or '')))
        market_odds = (
            (odds_map or {}).get(match_index)
            or (odds_map or {}).get(clean_match_index)
            or {}
        )
        mapped_ah = (
            market_odds.get('ah_initial')
            if isinstance(market_odds, dict)
            else market_odds
        )
        if mapped_ah in (None, '', '-', 'N/A') and isinstance(market_odds, dict):
            mapped_ah = market_odds.get('ah_final')
        
        # Fallback usando odds_map si está disponible y el dato está vacío
        if ah_line_raw in {'', '-', 'N/A', '?'} and mapped_ah not in (None, '', '-', 'N/A', '?'):
            ah_line_raw = str(mapped_ah)

        ah_line_fmt = (
            format_ah_as_decimal_string_of(ah_line_raw)
            if ah_line_raw not in ['', '-', 'N/A', '?']
            else '-'
        )

        final_ah_line = ah_line_fmt if ah_line_fmt not in ('', 'N/A') else (ah_line_raw if ah_line_raw not in ('', 'N/A') else '-')

        ou_line_raw = (
            str(market_odds.get('ou_initial'))
            if isinstance(market_odds, dict)
            and market_odds.get('ou_initial') not in (None, '', '-', 'N/A')
            else (
                str(market_odds.get('ou_final'))
                if isinstance(market_odds, dict)
                and market_odds.get('ou_final') not in (None, '', '-', 'N/A')
                else 'N/A'
            )
        )
        ou_result = 'N/A'
        ou_line_number = parse_ah_to_number_of(ou_line_raw)
        if m and ou_line_number is not None:
            total_goals = int(m.group(1)) + int(m.group(2))
            if total_goals > ou_line_number:
                ou_result = 'OVER'
            elif total_goals < ou_line_number:
                ou_result = 'UNDER'
            else:
                ou_result = 'PUSH'

        return {
            'date': date_txt, 'home': home, 'away': away, 'score': score_fmt,
            'score_raw': score_raw, 'ahLine': final_ah_line, 'ahLine_raw': ah_line_raw or '-',
            'ouLine': ou_line_raw if ou_line_raw not in ('', 'N/A') else '-',
            'ou_result': ou_result,
            'matchIndex': clean_match_index or match_index, 'vs': row_element.get('vs'),
            'league_id_hist': row_element.get('title') or row_element.get('name'), # Usar title como nombre de liga si existe
            'home_id': home_id, 'away_id': away_id,
            'home_red': home_red, 'away_red': away_red
        }
    except Exception:
        return None

def get_requests_session_of():
    global _requests_session
    with _requests_session_lock:
        if _requests_session is None:
            session = requests.Session()
            retries = Retry(total=2, connect=2, read=False, status=2, backoff_factor=0.3, status_forcelist=[500, 502, 503, 504], raise_on_status=False)
            adapter = HTTPAdapter(max_retries=retries, pool_connections=32, pool_maxsize=32)
            session.mount("https://", adapter)
            session.mount("http://", adapter)
            session.headers.update(REQUEST_HEADERS)
            for default_host in ("live.nowgoal.life", "www.nowgoal.net"):
                _set_english_cookie_of(session, default_host)
            _requests_session = session
        return _requests_session

def get_match_progression_stats_data(match_id: str):
    hosts = [
        BASE_URL_OF,
        "https://live.nowgoal.life",
        "https://www.nowgoal.net",
        "https://live14.goaloo28.com",
    ]
    for host in dict.fromkeys(h.rstrip("/") for h in hosts if h):
        frame = _get_match_progression_stats_from_source(match_id, host)
        if frame is not None and not frame.empty:
            return frame
    return None


def _get_match_progression_stats_from_source(match_id: str, stats_base: str) -> pd.DataFrame | None:
    if not match_id or not str(match_id).isdigit():
        return None
    match_id = str(match_id)
    cached_value = _read_cache(_stats_cache, match_id, STATS_CACHE_TTL_SECONDS, _stats_cache_lock)
    if cached_value is not None:
        if cached_value is _STATS_NOT_FOUND:
            return None
        return cached_value.copy(deep=True)

    session = get_requests_session_of()
    wanted_order = [
        "Shots",
        "Shots on Goal",
        "Attacks",
        "Dangerous Attacks",
        "Red Cards",
        "Corner Kicks",
        "Possession"
    ]
    collected = {}

    # 1. Consulta AJAX directa a NowGoal (type=15 sirve tT_f)
    try:
        ajax_url = f"{stats_base}/Ajax/SoccerAjax?type=15&id={match_id}"
        resp_ajax = session.get(ajax_url, timeout=(3.0, 4.0), verify=False)
        if resp_ajax.status_code == 200:
            dj = resp_ajax.json() if resp_ajax.text.startswith("{") else {}
            raw_text = dj.get("Data", "") if isinstance(dj, dict) else resp_ajax.text
            m = re.search(rf'tT_f\[{match_id}\]\s*=\s*(\[.*?\]);', raw_text) or re.search(r'tT_f\[\d+\]\s*=\s*(\[.*?\]);', raw_text)
            if m:
                clean_arr = m.group(1).replace("'", '"')
                stat_rows = json.loads(clean_arr)
                KIND_MAP = {
                    0: "Corner Kicks",
                    2: "Yellow Cards",
                    3: "Red Cards",
                    4: "Shots",
                    5: "Shots on Goal",
                    6: "Attacks",
                    7: "Dangerous Attacks",
                    8: "Shots off Goal",
                    11: "Possession",
                }
                for r in stat_rows:
                    if isinstance(r, list) and len(r) >= 3:
                        k_name = KIND_MAP.get(r[0])
                        if k_name:
                            collected[k_name] = {"Home": str(r[1]).strip(), "Away": str(r[2]).strip()}
    except Exception as exc:
        LOGGER.debug("Error consultando type=15 en match_progression_stats: %s", exc)

    # 2. Fallback: Página HTML live si AJAX no devolvió stats
    if not collected:
        url = f"{stats_base}/match/live-{match_id}"
        try:
            response = session.get(url, timeout=(5.0, 18.0), verify=False)
            if response.status_code == 200:
                soup = BeautifulSoup(response.text, 'lxml')
                team_tech_div = soup.find('div', id='teamTechDiv_detail')
                if team_tech_div and (stat_list := team_tech_div.find('ul', class_='stat')):
                    for li in stat_list.find_all('li'):
                        if (title_span := li.find('span', class_='stat-title')):
                            raw_title = title_span.get_text(strip=True)
                            raw_title = {'จำน่วนเตะมุม': 'Corner Kicks', 'จำนวนเตะมุม': 'Corner Kicks', 'จำนวน่เตะมุม': 'Corner Kicks', 'จำนวนใบแดง': 'Red Cards', 'จำนวนการยิง': 'Shots', 'จำนวนยิงเข้ากรอบ': 'Shots on Goal', 'บุก': 'Attacks', 'บุกอันตราย': 'Dangerous Attacks', 'อัตราครองบอล': 'Possession'}.get(raw_title, raw_title)
                            values = [v.get_text(strip=True) for v in li.find_all('span', class_='stat-c')]
                            if len(values) == 2:
                                collected.setdefault(raw_title, {"Home": values[0], "Away": values[1]})
        except requests.RequestException:
            pass

    table_rows = []
    for name in wanted_order:
        if name in collected:
            vals = collected[name]
            table_rows.append({"Estadistica_EN": name, "Casa": vals.get('Home', '-'), "Fuera": vals.get('Away', '-')})

    df = pd.DataFrame(table_rows)
    df = df.set_index("Estadistica_EN") if not df.empty else df
    if df is not None and not df.empty:
        _write_cache(_stats_cache, match_id, df.copy(deep=True), _stats_cache_lock)
        return df
    return None

def get_rival_a_for_original_h2h_of(soup, league_id=None):
    if not soup or not (table := soup.find("table", id="table_v1")): return None, None, None, False
    
    rival_diff_league = None
    
    for row in table.find_all("tr", id=re.compile(r"tr1_\d+")):
        if row.get("vs") == "1" and (key_id := row.get("index")):
            onclicks = row.find_all("a", onclick=True)
            if len(onclicks) > 1 and (rival_tag := onclicks[1]) and (rival_id_match := re.search(r"team\((\d+)\)", rival_tag.get("onclick", ""))):
                res = (key_id, rival_id_match.group(1), rival_tag.text.strip())
                
                # Si coincide la liga o no se especificó liga, es el ideal
                if not league_id or row.get("name") == str(league_id):
                    return res[0], res[1], res[2], False
                else:
                    # Guardamos el primero de otra liga como fallback
                    if not rival_diff_league:
                        rival_diff_league = res
                        
    if rival_diff_league:
        return rival_diff_league[0], rival_diff_league[1], rival_diff_league[2], True
    return None, None, None, False

def get_rival_b_for_original_h2h_of(soup, league_id=None):
    if not soup or not (table := soup.find("table", id="table_v2")): return None, None, None, False
    
    rival_diff_league = None
    
    for row in table.find_all("tr", id=re.compile(r"tr2_\d+")):
        if row.get("vs") == "1" and (key_id := row.get("index")):
            onclicks = row.find_all("a", onclick=True)
            if len(onclicks) > 0 and (rival_tag := onclicks[0]) and (rival_id_match := re.search(r"team\((\d+)\)", rival_tag.get("onclick", ""))):
                res = (key_id, rival_id_match.group(1), rival_tag.text.strip())
                
                if not league_id or row.get("name") == str(league_id):
                    return res[0], res[1], res[2], False
                else:
                    if not rival_diff_league:
                        rival_diff_league = res
                        
    if rival_diff_league:
        return rival_diff_league[0], rival_diff_league[1], rival_diff_league[2], True
    return None, None, None, False

def get_h2h_details_for_original_logic_of(key_match_id, rival_a_id, rival_b_id, rival_a_name="Rival A", rival_b_name="Rival B"):
    if not all([key_match_id, rival_a_id, rival_b_id]):
        return {"status": "error", "resultado": "N/A (Datos incompletos para H2H)"}

    candidate_hosts = list(dict.fromkeys([
        BASE_URL_OF.rstrip("/"),
        "https://live.nowgoal.life",
        "https://www.nowgoal.net",
        "https://live14.goaloo28.com",
    ]))
    session = get_requests_session_of()
    soup = None
    odds_map = {}
    last_exc = None
    for host in candidate_hosts:
        url = f"{host}/match/h2h-{key_match_id}"
        try:
            _set_english_cookie_of(session, host)
            response = session.get(url, timeout=(5.0, 18.0), verify=False)
            response.raise_for_status()
            candidate_soup = _history_soup(response.text)
            if candidate_soup.find("table", id="table_v2"):
                soup = candidate_soup
                odds_map = extract_vs_odds(soup)
                if not any(_has_thai_script_of(a.get_text(" ", strip=True)) for a in soup.select("table#table_v2 a")):
                    break
        except Exception as e:
            last_exc = e
            continue
    if soup is None:
        return {"status": "error", "resultado": f"N/A (Error Requests en H2H Col3: {type(last_exc).__name__ if last_exc else 'NoData'})"}

    if not (table := soup.find("table", id="table_v2")):
        return {"status": "error", "resultado": "N/A (Tabla H2H Col3 no encontrada)"}
    
    for row in table.find_all("tr", id=re.compile(r"tr2_\d+")):
        links = row.find_all("a", onclick=True)
        if len(links) < 2: continue
        
        # Extract IDs from onclick="...team(123)..."
        h_id_m = re.search(r"team\((\d+)\)", links[0].get("onclick", ""))
        a_id_m = re.search(r"team\((\d+)\)", links[1].get("onclick", ""))
        
        if not (h_id_m and a_id_m): continue
        h_id, a_id = h_id_m.group(1), a_id_m.group(1)
        
        if {h_id, a_id} == {str(rival_a_id), str(rival_b_id)}:
            if not (score_span := row.find("span", class_="fscore_2")) or "-" not in score_span.text: continue
            score = score_span.text.strip().split("(")[0].strip()
            try:
                g_h, g_a = score.split("-", 1)
            except ValueError:
                continue
                
            tds = row.find_all("td")
            handicap_raw = "N/A"
            if len(tds) > 11:
                cell = tds[11]
                handicap_raw = (cell.get("data-o") or cell.text).strip()
            
            # Fallback con Vs_hOdds
            if (not handicap_raw or handicap_raw == '-' or handicap_raw == 'N/A'):
                match_idx = row.get('index')
                if match_idx and match_idx in odds_map:
                    handicap_raw = odds_map[match_idx]
            
            # Extract Date
            date_txt = "N/A"
            if len(tds) > 1:
                date_span = tds[1].find('span', attrs={'name': 'timeData'})
                if date_span and date_span.get('data-t'):
                    date_txt = date_span.get('data-t', '').split(' ')[0]
                elif tds[1].get('data-t'):
                    date_txt = tds[1].get('data-t', '').split(' ')[0]
                else:
                    date_txt = date_span.get_text(strip=True) if date_span else ''

            # Assuming home team is in cell 2 (index 2) and away in cell 4 (index 4) based on typical layout
            # But we need to be careful about which link corresponds to which team.
            # The links list has [home_link, away_link].
            # Let's try to find the parent td for each link to check for red cards.
            home_red = extract_red_card_count_from_cell(links[0].find_parent('td'))
            away_red = extract_red_card_count_from_cell(links[1].find_parent('td'))

            return {
                "status": "found", "goles_home": g_h.strip(), "goles_away": g_a.strip(),
                "handicap": handicap_raw or "N/A", "match_id": row.get('index'),
                "h2h_home_team_name": links[0].text.strip(), "h2h_away_team_name": links[1].text.strip(),
                "date": date_txt,
                "home_red": home_red, "away_red": away_red
            }
    return {"status": "not_found", "resultado": f"H2H directo no encontrado para {rival_a_name} vs {rival_b_name}."}

def get_team_league_info_from_script_of(soup):
    script_tag = soup.find("script", string=re.compile(r"var _matchInfo = "))
    if not (script_tag and script_tag.string): return (None,) * 3 + ("N/A",) * 3
    content = script_tag.string
    def find_val(pattern):
        match = re.search(pattern, content)
        return re.sub(r"\\(['\"\\])", r"\1", match.group(1)) if match else None
    home_id = find_val(r"hId:\s*parseInt\('(\d+)'\)")
    away_id = find_val(r"gId:\s*parseInt\('(\d+)'\)")
    league_id = find_val(r"sclassId:\s*parseInt\('(\d+)'\)")
    js_string = r"'((?:\\.|[^'\\])*)'"
    home_name = find_val(r"hName:\s*" + js_string) or "N/A"
    away_name = find_val(r"gName:\s*" + js_string) or "N/A"
    league_name = find_val(r"lName:\s*" + js_string) or "N/A"
    if REGIONAL:
        if _has_thai_script_of(home_name):
            translated = teams.get(home_id)
            home_name = translated if (translated and not _has_thai_script_of(translated)) else _normalize_thai_markers_of(home_name)
        if _has_thai_script_of(away_name):
            translated = teams.get(away_id)
            away_name = translated if (translated and not _has_thai_script_of(translated)) else _normalize_thai_markers_of(away_name)
        if _has_thai_script_of(league_name):
            translated = leagues.get(league_id)
            league_name = translated if (translated and not _has_thai_script_of(translated)) else _normalize_thai_markers_of(league_name)
    return home_id, away_id, league_id, home_name, away_name, league_name

def _parse_date_ddmmyyyy(d: str) -> tuple:
    # Intentar formato DD-MM-YYYY
    m = re.search(r'(\d{2})-(\d{2})-(\d{4})', d or '')
    if m: return (int(m.group(3)), int(m.group(2)), int(m.group(1)))
    
    # Intentar formato YYYY-MM-DD
    m2 = re.search(r'(\d{4})-(\d{2})-(\d{2})', d or '')
    if m2: return (int(m2.group(1)), int(m2.group(2)), int(m2.group(3)))
    
    return (1900, 1, 1)

def _history_team_key(name):
    """Iguala variantes de comillas y espacios usadas por Nowgoal en cabecera/filas."""
    normalized = unicodedata.normalize('NFKC', html.unescape(str(name or ''))).casefold()
    return ''.join(char for char in normalized if char.isalnum())

def extract_recent_matches(soup, table_id, team_name, league_id, is_home_game, odds_map=None, limit=5, is_neutral_venue=False):
    """
    Extrae una lista de los últimos partidos del equipo en esa condición (Local/Visitante).
    Retorna una lista de diccionarios con detalles del partido.
    Si is_neutral_venue=True, ignora la condición is_home_game y trae partidos donde el equipo sea Local O Visitante.
    """
    if not soup or not (table := soup.find("table", id=table_id)): return []
    matches = []
    score_selector = 'fscore_1' if is_home_game else 'fscore_2'
    
    # Iterar sobre las filas de la tabla
    for row in table.find_all("tr", id=re.compile(rf"tr{table_id[-1]}_\d+")):
        if not (details := get_match_details_from_row_of(row, score_class_selector=score_selector, source_table_type='hist', odds_map=odds_map)):
            continue
            
        if league_id and details.get('league_id_hist') != str(league_id):
            continue
        
        team_key = _history_team_key(team_name)
        is_team_home = bool(team_key) and team_key == _history_team_key(details.get('home'))
        is_team_away = bool(team_key) and team_key == _history_team_key(details.get('away'))
        
        # Condición: El equipo analizado debe jugar en la condición especificada (Local o Visitante)
        should_include = False
        if is_neutral_venue:
            # Si es neutro, solo verificamos que el equipo esté involucrado (local o visitante)
            should_include = is_team_home or is_team_away
        else:
            # Comportamiento estándar: Home vs Home, Away vs Away
            should_include = (is_home_game and is_team_home) or (not is_home_game and is_team_away)
        
        if should_include:
            matches.append(details)
            
    # Ordenar por fecha descendente
    matches.sort(key=lambda x: _parse_date_ddmmyyyy(x.get('date', '')), reverse=True)
    
    return matches[:limit]


def _is_neutral_league(league_name):
    """Indica si el usuario marcó la competición como campo neutral."""
    if not league_name:
        return False
    try:
        config = sql_store.get_json_state('app_favoritas_config_v1', default={}) or {}
        neutral_names = {
            str(name).strip().casefold()
            for name in config.get('neutras_nombres', [])
            if str(name).strip()
        }
        return str(league_name).strip().casefold() in neutral_names
    except Exception as exc:
        print(f"Warning checking neutral league: {exc}")
        return False


def extract_previous_h2h_context(h2h_data):
    """Obtiene la forma casa/fuera anterior al ultimo H2H más reciente, respetando sus localias."""
    if not isinstance(h2h_data, dict):
        return None

    def _date_sort_key(raw_date: str) -> tuple:
        text = str(raw_date or "").strip()
        m_iso = re.search(r"(\d{4})[-/](\d{1,2})[-/](\d{1,2})", text)
        if m_iso:
            return (int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3)))
        m_dmy = re.search(r"(\d{1,2})[-/](\d{1,2})[-/](\d{4})", text)
        if m_dmy:
            p1, p2, yr = int(m_dmy.group(1)), int(m_dmy.group(2)), int(m_dmy.group(3))
            if "/" in text and p1 <= 12 and p2 > 12:
                return (yr, p1, p2)
            return (yr, p2, p1)
        return _parse_date_ddmmyyyy(text)

    candidates = []
    for item in h2h_data.get("all_matches") or []:
        if not isinstance(item, dict):
            continue
        mid = "".join(filter(str.isdigit, str(item.get("matchIndex") or item.get("match_id") or item.get("id") or "")))
        if not mid:
            continue
        d_raw = item.get("date") or item.get("match_date") or ""
        candidates.append({
            "date_key": _date_sort_key(d_raw),
            "match_id": mid,
            "date": d_raw or "N/A",
            "score": item.get("score") or item.get("score_raw") or "N/A",
            "ah_line": item.get("ahLine") or item.get("ahLine_raw") or item.get("ah_line") or "N/A",
            "ou_line": item.get("ouLine") or item.get("ou_line") or None,
        })

    for suffix in ("6", "1"):
        mid = "".join(filter(str.isdigit, str(h2h_data.get(f"match{suffix}_id") or "")))
        if not mid:
            continue
        d_raw = h2h_data.get(f"date{suffix}") or ""
        candidates.append({
            "date_key": _date_sort_key(d_raw),
            "match_id": mid,
            "date": d_raw or "N/A",
            "score": h2h_data.get(f"res{suffix}") or "N/A",
            "ah_line": h2h_data.get(f"ah{suffix}") or "N/A",
            "ou_line": h2h_data.get(f"ou{suffix}") or None,
        })

    if not candidates:
        return None

    candidates.sort(
        key=lambda c: (c["date_key"], 1 if c.get("ou_line") not in (None, "", "-", "N/A") else 0),
        reverse=True,
    )
    chosen = dict(candidates[0])
    previous_match_id = chosen["match_id"]
    for cand in candidates:
        if cand["match_id"] == previous_match_id or (chosen["date_key"] != (1900, 1, 1) and cand["date_key"] == chosen["date_key"]):
            if chosen.get("ou_line") in (None, "", "-", "N/A") and cand.get("ou_line") not in (None, "", "-", "N/A"):
                chosen["ou_line"] = cand["ou_line"]
            if chosen.get("ah_line") in (None, "", "-", "N/A") and cand.get("ah_line") not in (None, "", "-", "N/A"):
                chosen["ah_line"] = cand["ah_line"]
            if chosen.get("score") in (None, "", "-", "N/A") and cand.get("score") not in (None, "", "-", "N/A"):
                chosen["score"] = cand["score"]

    try:
        previous_soup = _load_main_match_soup(previous_match_id)
        _, _, previous_league_id, previous_home, previous_away, previous_league = get_team_league_info_from_script_of(previous_soup)
        if not previous_home or not previous_away:
            return None

        previous_odds_map = extract_vs_market_odds(previous_soup)
        is_neutral_venue = _is_neutral_league(previous_league)
        home_history_all = extract_recent_matches(
            previous_soup, "table_v1", previous_home, None, True,
            previous_odds_map, limit=100, is_neutral_venue=True,
        )
        away_history_all = extract_recent_matches(
            previous_soup, "table_v2", previous_away, None, False,
            previous_odds_map, limit=100, is_neutral_venue=True,
        )
        if is_neutral_venue:
            home_history = list(home_history_all)
            away_history = list(away_history_all)
        else:
            prev_h_key = _history_team_key(previous_home)
            prev_a_key = _history_team_key(previous_away)
            home_history = [m for m in home_history_all if prev_h_key and _history_team_key(m.get("home")) == prev_h_key]
            away_history = [m for m in away_history_all if prev_a_key and _history_team_key(m.get("away")) == prev_a_key]
            if not home_history:
                home_history = list(home_history_all)
            if not away_history:
                away_history = list(away_history_all)
        return {
            "match_id": previous_match_id,
            "date": chosen.get("date") or "N/A",
            "home_name": previous_home,
            "away_name": previous_away,
            "score": chosen.get("score") or "N/A",
            "ah_line": chosen.get("ah_line") or "N/A",
            "ou_line": chosen.get("ou_line"),
            "league_id": previous_league_id,
            "league_name": previous_league,
            "is_neutral_venue": is_neutral_venue,
            "home_matches": home_history,
            "away_matches": away_history,
            "home_matches_all": home_history_all,
            "away_matches_all": away_history_all,
        }
    except Exception as exc:
        print(f"Warning extracting previous H2H context {previous_match_id}: {exc}")
        return None


def _parse_context_score(raw_score):
    match = re.search(r"(\d+)\s*[:-]\s*(\d+)", str(raw_score or ""))
    return (int(match.group(1)), int(match.group(2))) if match else None


def _summarize_similar_handicaps(matches, team_name, target_line, goal_line=None):
    """Compara AH desde la perspectiva del equipo: positivo=favorito."""
    if target_line is None:
        return {"target_line": None, "threshold": None, "samples": 0, "matches": []}

    candidates = []
    team_key = _history_team_key(team_name)
    for item in matches or []:
        if not isinstance(item, dict):
            continue
        home = str(item.get("home") or item.get("home_team") or "")
        away = str(item.get("away") or item.get("away_team") or "")
        subject_home = bool(team_key and team_key == _history_team_key(home))
        subject_away = bool(team_key and team_key == _history_team_key(away))
        if not subject_home and not subject_away:
            continue
        line_value = next((item.get(key) for key in ('ahLine', 'ahLine_raw', 'ah_line')
                           if item.get(key) not in (None, '', '-', 'N/A')), '')
        raw_line = parse_ah_to_number_of(str(line_value))
        score = _parse_context_score(item.get("score") or item.get("score_raw"))
        if raw_line is None or score is None:
            continue
        team_line = raw_line if subject_home else -raw_line
        own_goals, rival_goals = (score if subject_home else (score[1], score[0]))
        candidates.append((abs(team_line - target_line), item, team_line, own_goals, rival_goals))

    threshold = 0.25
    selected = [row for row in candidates if row[0] <= threshold + 1e-9]
    if len(selected) < 3:
        threshold = 0.5
        selected = [row for row in candidates if row[0] <= threshold + 1e-9]
    selected.sort(key=lambda row: (row[0], str(row[1].get("date") or "")), reverse=False)

    wins = draws = losses = covers = pushes = fails = overs = unders = 0
    goals_for = goals_against = 0
    public_rows = []
    for difference, item, team_line, own_goals, rival_goals in selected:
        margin = own_goals - rival_goals
        ah_residual = margin - team_line
        if own_goals > rival_goals:
            wins += 1
        elif own_goals < rival_goals:
            losses += 1
        else:
            draws += 1
        if ah_residual > 1e-9:
            cover = "COVER"
            covers += 1
        elif ah_residual < -1e-9:
            cover = "FAIL"
            fails += 1
        else:
            cover = "PUSH"
            pushes += 1
        total_goals = own_goals + rival_goals
        if goal_line is not None:
            if total_goals > goal_line:
                overs += 1
            elif total_goals < goal_line:
                unders += 1
        goals_for += own_goals
        goals_against += rival_goals
        public_rows.append({
            "date": item.get("date"),
            "home": item.get("home") or item.get("home_team"),
            "away": item.get("away") or item.get("away_team"),
            "score": item.get("score") or item.get("score_raw"),
            "historical_line": round(team_line, 2),
            "line_difference": round(difference, 2),
            "cover": cover,
        })

    samples = len(selected)
    decided = covers + fails
    return {
        "target_line": round(target_line, 2),
        "threshold": threshold,
        "samples": samples,
        "wins": wins,
        "draws": draws,
        "losses": losses,
        "covers": covers,
        "pushes": pushes,
        "fails": fails,
        "cover_pct": round(covers * 100 / decided, 1) if decided else None,
        "goals_for_avg": round(goals_for / samples, 2) if samples else None,
        "goals_against_avg": round(goals_against / samples, 2) if samples else None,
        "overs": overs,
        "unders": unders,
        "matches": public_rows,
    }


def _correlate_home_away_handicaps(home_summary, away_summary):
    home_samples = int((home_summary or {}).get("samples") or 0)
    away_samples = int((away_summary or {}).get("samples") or 0)
    if home_samples < 3 or away_samples < 3:
        return {
            "status": "INSUFFICIENT",
            "label": "Muestra insuficiente",
            "confidence": "BAJA",
            "detail": "Se necesitan al menos 3 partidos similares por equipo.",
        }

    def strength(summary):
        samples = max(1, int(summary.get("samples") or 0))
        cover_pct = summary.get("cover_pct")
        cover_component = float(cover_pct) if cover_pct is not None else 50.0
        non_loss_pct = (int(summary.get("wins") or 0) + int(summary.get("draws") or 0)) * 100 / samples
        return 0.65 * cover_component + 0.35 * non_loss_pct

    home_strength = strength(home_summary)
    away_strength = strength(away_summary)
    gap = home_strength - away_strength
    confidence = "SOLIDA" if min(home_samples, away_samples) >= 6 else "ORIENTATIVA"
    if gap >= 12:
        status, label = "HOME", "Correlación favorable al local"
    elif gap <= -12:
        status, label = "AWAY", "Correlación favorable al visitante"
    else:
        status, label = "BALANCED", "Correlación equilibrada o contradictoria"
    return {
        "status": status,
        "label": label,
        "confidence": confidence,
        "gap": round(gap, 1),
        "home_strength": round(home_strength, 1),
        "away_strength": round(away_strength, 1),
        "detail": "Compara cover AH (65%) y no perder (35%) en el historial seleccionado.",
    }


def _attach_similar_handicap_context(moment, home_line, goal_line=None):
    if not isinstance(moment, dict):
        return moment
    home_summary = _summarize_similar_handicaps(
        moment.get("home_matches"), moment.get("home_name"), home_line, goal_line,
    )
    away_summary = _summarize_similar_handicaps(
        moment.get("away_matches"), moment.get("away_name"),
        -home_line if home_line is not None else None, goal_line,
    )
    moment["similar_ah"] = {
        "home": home_summary,
        "away": away_summary,
        "correlation": _correlate_home_away_handicaps(home_summary, away_summary),
    }
    return moment


def analizar_contexto_previo_rapido(
    match_id,
    current_ah=None,
    current_goal_line=None,
    is_neutral_venue=None,
):
    """Scrape ligero: dos paginas H2H y ninguna estadistica avanzada."""
    main_match_id = "".join(filter(str.isdigit, str(match_id)))
    if not main_match_id:
        return {"error": "ID de partido invalido"}
    started = time.time()
    try:
        soup = _load_main_match_soup(main_match_id)
        _, _, league_id, home_name, away_name, league_name = get_team_league_info_from_script_of(soup)
        configured_neutral = _is_neutral_league(league_name)
        is_neutral_venue = bool(is_neutral_venue) or configured_neutral
        odds_parser = globals().get("extract_vs_market_odds") or globals().get("extract_vs_odds")
        odds_map = odds_parser(soup) if odds_parser else {}
        home_matches = extract_recent_matches(
            soup, "table_v1", home_name, None, True, odds_map,
            limit=100, is_neutral_venue=is_neutral_venue,
        )
        away_matches = extract_recent_matches(
            soup, "table_v2", away_name, None, False, odds_map,
            limit=100, is_neutral_venue=is_neutral_venue,
        )
        home_matches_all = extract_recent_matches(
            soup, "table_v1", home_name, None, True, odds_map,
            limit=100, is_neutral_venue=True,
        )
        away_matches_all = extract_recent_matches(
            soup, "table_v2", away_name, None, False, odds_map,
            limit=100, is_neutral_venue=True,
        )

        # Fallback: si el filtro estricto de localía deja la lista vacía,
        # re-extraer incluyendo TODAS las localías para no mostrar "Sin historial".
        home_all_venues_fallback = False
        away_all_venues_fallback = False
        if not home_matches and not is_neutral_venue:
            home_matches = extract_recent_matches(
                soup, "table_v1", home_name, None, True, odds_map,
                limit=100, is_neutral_venue=True,
            )
            home_all_venues_fallback = bool(home_matches)
        if not away_matches and not is_neutral_venue:
            away_matches = extract_recent_matches(
                soup, "table_v2", away_name, None, False, odds_map,
                limit=100, is_neutral_venue=True,
            )
            away_all_venues_fallback = bool(away_matches)

        h2h_data = extract_h2h_data_of(soup, home_name, away_name, None, odds_map)
        previous = extract_previous_h2h_context(h2h_data)

        home_line = parse_ah_to_number_of(str(current_ah or ""))
        goal_line = parse_ah_to_number_of(str(current_goal_line or ""))
        if home_line is None or goal_line is None:
            page_odds = extract_bet365_initial_odds_of(soup, None)
            if home_line is None:
                home_line = parse_ah_to_number_of(str(page_odds.get("ah_linea_raw") or ""))
            if goal_line is None:
                goal_line = parse_ah_to_number_of(str(page_odds.get("goals_linea_raw") or ""))

        current = {
            "match_id": main_match_id,
            "date": extract_match_date_of(soup),
            "home_name": home_name,
            "away_name": away_name,
            "league_id": league_id,
            "league_name": league_name,
            "is_neutral_venue": is_neutral_venue,
            "home_all_venues_fallback": home_all_venues_fallback,
            "away_all_venues_fallback": away_all_venues_fallback,
            "ah_line": home_line,
            "goal_line": goal_line,
            "home_matches": home_matches,
            "away_matches": away_matches,
            "home_matches_all": home_matches_all,
            "away_matches_all": away_matches_all,
        }
        _attach_similar_handicap_context(current, home_line, goal_line)
        if previous:
            previous_line = parse_ah_to_number_of(str(previous.get("ah_line") or ""))
            _attach_similar_handicap_context(previous, previous_line, goal_line)

        return {
            "context_data_version": 2,
            "current": current,
            "previous": previous,
            "h2h_data": h2h_data,
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "generated_at_epoch": int(time.time()),
            "cache_ttl_hours": 8,
            "elapsed_seconds": round(time.time() - started, 2),
        }
    except Exception as exc:
        return {"error": str(exc), "elapsed_seconds": round(time.time() - started, 2)}


def calculate_over_under_stats(matches, source):
    """Resume O/U de filas históricas que incluyen línea y resultado calculado."""
    counts = {"OVER": 0, "UNDER": 0, "PUSH": 0}
    for match in matches or []:
        result = str(match.get('ou_result') or '').upper()
        if result in counts:
            counts[result] += 1
    total = sum(counts.values())
    pct = lambda value: round((value / total) * 100, 1) if total else 0.0
    return {
        "over_pct": pct(counts["OVER"]),
        "under_pct": pct(counts["UNDER"]),
        "push_pct": pct(counts["PUSH"]),
        "over": counts["OVER"],
        "under": counts["UNDER"],
        "push": counts["PUSH"],
        "total": total,
        "source": source,
    }


def _public_last_match(last_match, *, general_fallback, team_name):
    team_is_home = _history_team_key(team_name) == _history_team_key(last_match.get('home'))
    return {
        "date": last_match.get('date', 'N/A'),
        "home_team": last_match.get('home'),
        "away_team": last_match.get('away'),
        "score": last_match.get('score_raw', 'N/A').replace('-', ':'),
        "handicap_line_raw": last_match.get('ahLine_raw', 'N/A'),
        "over_under_line_raw": last_match.get('ouLine', 'N/A'),
        "over_under_result": last_match.get('ou_result', 'N/A'),
        "match_id": last_match.get('matchIndex'),
        "league_id_hist": last_match.get('league_id_hist'),
        "subject_is_home": team_is_home,
        "history_scope": (
            "same_league_general_fallback"
            if general_fallback
            else "same_league_specific"
        ),
        "is_general_fallback": general_fallback,
        "is_different_league": False,
    }


def extract_last_match_in_league_of(soup, table_id, team_name, league_id, is_home_game, odds_map=None, is_neutral_venue=False):
    # 1) Misma liga y localía estricta. En campo neutral ya se considera general.
    specific = extract_recent_matches(
        soup, table_id, team_name, league_id, is_home_game, odds_map,
        limit=20, is_neutral_venue=is_neutral_venue,
    )
    if specific:
        return _public_last_match(
            specific[0],
            general_fallback=False,
            team_name=team_name,
        )

    # 2) Si no existe, ampliar a cualquier localía, pero nunca salir de la liga.
    general = extract_recent_matches(
        soup, table_id, team_name, league_id, is_home_game, odds_map,
        limit=20, is_neutral_venue=True,
    )
    if general:
        return _public_last_match(
            general[0],
            general_fallback=True,
            team_name=team_name,
        )
    return None

def fetch_odds_from_bf_data(match_id):
    """
    Fallback para obtener líneas de hándicap y goles desde bf_en-idn.js
    cuando no están disponibles en el HTML principal.
    """
    url = f"{BASE_URL_OF}/gf/data/bf_en-idn.js"
    try:
        session = get_requests_session_of()
        response = session.get(url, timeout=(5.0, 18.0), verify=False)
        response.raise_for_status()
        content = response.text
        
        # Buscar la entrada correspondiente al match_id
        # Formato esperado: A[123]=[2696131,...]
        # Buscamos el ID del partido en el contenido
        match_pattern = re.compile(r"A\[\d+\]=\[(.*?)\];")
        
        for match in match_pattern.finditer(content):
            row_str = match.group(1)
            if str(match_id) not in row_str:
                continue
            
            # Encontrado, ahora parseamos con cuidado
            # Reemplazar comillas simples por dobles para JSON
            row_str_clean = row_str.replace("'", '"')
            
            # Reemplazar valores vacíos ,, por ,null,
            while ',,' in row_str_clean:
                row_str_clean = row_str_clean.replace(',,', ',null,')
            
            # Manejar comas al inicio o final dentro de los corchetes (aunque aquí ya tenemos el contenido)
            if row_str_clean.endswith(','):
                row_str_clean += 'null'
            if row_str_clean.startswith(','):
                row_str_clean = 'null' + row_str_clean
                
            try:
                # Envolver en corchetes para parsear como lista
                data = json.loads(f"[{row_str_clean}]")
                
                # Verificar que sea el ID correcto (índice 0)
                if str(data[0]) == str(match_id):
                    # Extraer datos
                    # Índice 21: Hándicap (ej: 0.5, -1, etc.)
                    # Índice 25: Línea de goles (ej: 2.5, 3, etc.)
                    
                    ah_line = data[21] if len(data) > 21 and data[21] is not None else None
                    goals_line = data[25] if len(data) > 25 else None
                    
                    return {
                        "ah_linea_raw": str(ah_line) if ah_line is not None else "N/A",
                        "goals_linea_raw": str(goals_line) if goals_line is not None else "N/A"
                    }
            except json.JSONDecodeError:
                continue
        
        return None
    except Exception as e:
        print(f"Error fetching bf_data: {e}")
        return None

def fetch_odds_from_ajax(match_id):
    """
    Fallback para obtener cuotas iniciales desde la API AJAX.
    Prioriza Bet365 (8/281) y Sbobet (31), y cae a casas secundarias cuando las primeras no cotizan.
    """
    url = f"{BASE_URL_OF}/Ajax/SoccerAjax/?type=1&id={match_id}"
    try:
        session = get_requests_session_of()
        response = session.get(url, timeout=(5.0, 18.0), verify=False)
        if response.status_code != 200:
            return None

        data_json = response.json()
        if data_json.get("ErrCode") != 0 or not data_json.get("Data"):
            return None

        raw_data = data_json["Data"]
        companies = raw_data.split('^')

        # Prioridad de IDs: Bet365 (8, 281), Sbobet (31), Crown (3), 18Bet (42), resto secundarias y sin ID.
        priority_ids = ["8", "281", "31", "3", "42", "12", "14", "24", "35", "50", ""]
        invalid_tokens = {"", "-", "N/A", "?", "null", "None"}

        # Recolectar entradas válidas por orden de aparición dentro de cada casa.
        entries_by_company = {}
        seen_order = []
        for company_data in companies:
            if "*" not in company_data:
                continue
            comp_id, odds_str = company_data.split('*', 1)
            comp_id_clean = comp_id.split(';')[0].strip()
            parts = odds_str.split(';')
            for part in parts:
                vals = part.split(',')
                if len(vals) < 14:
                    continue
                # vals[8] es el AH inicial real; vals[12] es el O/U inicial real.
                # No hacer fallback a vals[4] porque es la línea secundaria/europea (fijada en 3 en handicaps altos).
                ah_val = vals[8].strip()
                ou_val = vals[12].strip()
                ah_valid = ah_val not in invalid_tokens
                ou_valid = ou_val not in invalid_tokens
                if not ah_valid and not ou_valid:
                    continue
                entry = {
                    "comp_id": comp_id_clean,
                    "ah_valid": ah_valid,
                    "ou_valid": ou_valid,
                    "ah_linea_raw": ah_val if ah_valid else "N/A",
                    "goals_linea_raw": ou_val if ou_valid else "N/A",
                    "ah_home_cuota": (vals[7].strip() or "N/A") if ah_valid else "N/A",
                    "ah_away_cuota": (vals[9].strip() or "N/A") if ah_valid else "N/A",
                    "goals_over_cuota": (vals[11].strip() or "N/A") if ou_valid else "N/A",
                    "goals_under_cuota": (vals[13].strip() or "N/A") if ou_valid else "N/A",
                }
                if comp_id_clean not in entries_by_company:
                    entries_by_company[comp_id_clean] = []
                    seen_order.append(comp_id_clean)
                entries_by_company[comp_id_clean].append(entry)

        if not entries_by_company:
            return None

        ordered_companies = [cid for cid in priority_ids if cid in entries_by_company]
        ordered_companies.extend(cid for cid in seen_order if cid not in priority_ids)

        ordered_entries = [
            entry
            for cid in ordered_companies
            for entry in entries_by_company[cid]
        ]

        # 1. Preferir la primera casa prioritaria que tenga AH y O/U iniciales válidos.
        for entry in ordered_entries:
            if entry["ah_valid"] and entry["ou_valid"]:
                return {
                    "ah_linea_raw": entry["ah_linea_raw"],
                    "goals_linea_raw": entry["goals_linea_raw"],
                    "ah_home_cuota": entry["ah_home_cuota"],
                    "ah_away_cuota": entry["ah_away_cuota"],
                    "goals_over_cuota": entry["goals_over_cuota"],
                    "goals_under_cuota": entry["goals_under_cuota"],
                    "bookmaker_id": entry["comp_id"],
                    "price_format": "hongkong",
                }

        # 2. Si ninguna casa trae ambos a la vez, aceptar AH válido y completar O/U desde otra casa si existe.
        ah_entry = next((entry for entry in ordered_entries if entry["ah_valid"]), None)
        if not ah_entry:
            return None

        ou_entry = next((entry for entry in ordered_entries if entry["ou_valid"]), None)
        return {
            "ah_linea_raw": ah_entry["ah_linea_raw"],
            "goals_linea_raw": ou_entry["goals_linea_raw"] if ou_entry else "N/A",
            "ah_home_cuota": ah_entry["ah_home_cuota"],
            "ah_away_cuota": ah_entry["ah_away_cuota"],
            "goals_over_cuota": ou_entry["goals_over_cuota"] if ou_entry else "N/A",
            "goals_under_cuota": ou_entry["goals_under_cuota"] if ou_entry else "N/A",
            "bookmaker_id": ah_entry["comp_id"],
            "price_format": "hongkong",
        }

    except Exception as e:
        print(f"Error fetching AJAX odds: {e}")
        return None


def fetch_odds_with_playwright(match_id: str):
    """
    Fallback usando Playwright para cargar cuotas que requieren JavaScript.
    Obtiene las cuotas iniciales desde el liveCompareDiv priorizando Bet365/Sbobet/Crown/18Bet.
    """
    if not PLAYWRIGHT_AVAILABLE:
        return None

    odds_info = None
    url = f"{BASE_URL_OF}/match/h2h-{match_id}"

    try:
        # Chromium is the heaviest component in the service.  Queue fallbacks
        # instead of allowing concurrent browser processes to exhaust 512 MB.
        with _playwright_semaphore:
            with sync_playwright() as p:
                browser = p.chromium.launch(
                    headless=True,
                    args=["--no-sandbox", "--disable-dev-shm-usage"],
                )
                context = None
                page = None
                try:
                    context = browser.new_context(
                        locale="en-US",
                        user_agent='Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
                        viewport={'width': 1920, 'height': 1080},
                        extra_http_headers={"Accept-Language": "en-US,en;q=0.9"},
                    )
                    context.add_cookies([{"name": "localUICulture", "value": "1", "url": BASE_URL_OF}])
                    page = context.new_page()

                    # Eliminar señales de webdriver
                    page.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")

                    page.goto(url, wait_until="domcontentloaded", timeout=15000)
                    try:
                        page.wait_for_selector("tr[name='earlyOdds']", timeout=4000)
                    except Exception:
                        pass

                    selected_row = None
                    for selector in (
                        "tr#tr_o_1_8[name='earlyOdds']",
                        "tr#tr_o_1_31[name='earlyOdds']",
                        "tr#tr_o_1_3[name='earlyOdds']",
                        "tr#tr_o_1_42[name='earlyOdds']",
                    ):
                        candidate = page.query_selector(selector)
                        if candidate:
                            tds = candidate.query_selector_all("td")
                            if len(tds) >= 11:
                                ah_cand = (tds[3].get_attribute("data-o") or tds[3].inner_text() or "").strip()
                                if ah_cand not in ("", "-", "N/A", "?"):
                                    selected_row = tds
                                    break

                    if not selected_row:
                        for candidate in page.query_selector_all("tr[name='earlyOdds']"):
                            tds = candidate.query_selector_all("td")
                            if len(tds) >= 11:
                                ah_cand = (tds[3].get_attribute("data-o") or tds[3].inner_text() or "").strip()
                                if ah_cand not in ("", "-", "N/A", "?"):
                                    selected_row = tds
                                    break

                    if selected_row:
                        odds_info = {
                            "ah_linea_raw": selected_row[3].get_attribute("data-o") or selected_row[3].inner_text(),
                            "goals_linea_raw": selected_row[9].get_attribute("data-o") or selected_row[9].inner_text(),
                        }
                finally:
                    if page is not None:
                        try:
                            page.close()
                        except Exception:
                            pass
                    if context is not None:
                        try:
                            context.close()
                        except Exception:
                            pass
                    browser.close()

    except Exception as e:
        print(f"Playwright fetch_odds error: {e}")

    return odds_info


def extract_bet365_initial_odds_of(soup, match_id=None):
    odds_info = {
        "ah_home_cuota": "N/A", "ah_linea_raw": "N/A", "ah_away_cuota": "N/A",
        "goals_over_cuota": "N/A", "goals_linea_raw": "N/A", "goals_under_cuota": "N/A",
        "odds_stage": "initial", "price_format": "unverified",
        "captured_at": time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
    }
    
    if soup:
        bet365_row = None
        
        # 1. PRIORIDAD: Buscar fila "Initial" (earlyOdds) de Bet365 con selectores CSS específicos
        # Bet365 tiene ID 8, Sbobet tiene ID 31
        bet365_row = soup.select_one("tr#tr_o_1_8[name='earlyOdds']")
        if not bet365_row:
            bet365_row = soup.select_one("tr#tr_o_1_31[name='earlyOdds']")  # Fallback a Sbobet
        
        # 2. Si falla, buscar por texto "Bet365" dentro de <b> o <td>
        if not bet365_row:
            bet365_b = soup.find("b", string=lambda text: text and "Bet365" in text)
            if bet365_b:
                # Encontrar el padre <tr> y buscar la fila con earlyOdds (la fila "Initial")
                parent_tr = bet365_b.find_parent("tr")
                if parent_tr and parent_tr.get("name") == "earlyOdds":
                    bet365_row = parent_tr
            
            # Si todavía no hay, buscar cualquier fila earlyOdds que contenga Bet365
            if not bet365_row:
                for row in soup.find_all("tr", attrs={"name": "earlyOdds"}):
                    if row.find("b", string=lambda t: t and "Bet365" in t):
                        bet365_row = row
                        break

        # 3. Si encontramos la fila, extraemos los datos
        if bet365_row:
            tds = bet365_row.find_all("td")
            # La estructura es: [Bet365, Initial, AH_Home, AH_Line, AH_Away, 1X2_H, 1X2_D, 1X2_A, OU_Over, OU_Line, OU_Under, Trends]
            # Índices: 0=Bet365, 1=Initial, 2=AH_Home, 3=AH_Line, 4=AH_Away, 5-7=1X2, 8=OU_Over, 9=OU_Line, 10=OU_Under
            if len(tds) >= 11:
                odds_info["ah_home_cuota"] = tds[2].get("data-o", tds[2].get_text(strip=True)) or "N/A"
                odds_info["ah_linea_raw"] = tds[3].get("data-o", tds[3].get_text(strip=True)) or "N/A"
                odds_info["ah_away_cuota"] = tds[4].get("data-o", tds[4].get_text(strip=True)) or "N/A"
                odds_info["goals_over_cuota"] = tds[8].get("data-o", tds[8].get_text(strip=True)) or "N/A"
                odds_info["goals_linea_raw"] = tds[9].get("data-o", tds[9].get_text(strip=True)) or "N/A"
                odds_info["goals_under_cuota"] = tds[10].get("data-o", tds[10].get_text(strip=True)) or "N/A"
        
        # 3b. FALLBACK 18Bet: Si el AH de Bet365/Sbobet es "-" o vacío, intentar con 18Bet (ID 42)
        if odds_info["ah_linea_raw"] in ["N/A", "-", "", None]:
            bet18_row = soup.select_one("tr#tr_o_1_42[name='earlyOdds']")
            if bet18_row:
                tds_18 = bet18_row.find_all("td")
                if len(tds_18) >= 11:
                    ah_18 = tds_18[3].get("data-o", tds_18[3].get_text(strip=True)) or ""
                    # Solo usamos 18Bet si tiene un valor válido de AH
                    if ah_18 and ah_18 not in ["-", "N/A", ""]:
                        odds_info["ah_home_cuota"] = tds_18[2].get("data-o", tds_18[2].get_text(strip=True)) or "N/A"
                        odds_info["ah_linea_raw"] = ah_18
                        odds_info["ah_away_cuota"] = tds_18[4].get("data-o", tds_18[4].get_text(strip=True)) or "N/A"
                        # También actualizamos O/U si está vacío
                        if odds_info["goals_linea_raw"] in ["N/A", "-", "", None]:
                            odds_info["goals_over_cuota"] = tds_18[8].get("data-o", tds_18[8].get_text(strip=True)) or "N/A"
                            odds_info["goals_linea_raw"] = tds_18[9].get("data-o", tds_18[9].get_text(strip=True)) or "N/A"
                            odds_info["goals_under_cuota"] = tds_18[10].get("data-o", tds_18[10].get_text(strip=True)) or "N/A"

    # Fallback 1: AJAX (para partidos finalizados donde HTML está vacío)
    if (odds_info["ah_linea_raw"] in ["N/A", "-", ""] or odds_info["goals_linea_raw"] in ["N/A", "-", ""]) and match_id:
        ajax_odds = fetch_odds_from_ajax(match_id)
        if ajax_odds:
            if odds_info["ah_linea_raw"] in ["N/A", "-", ""]:
                odds_info["ah_linea_raw"] = ajax_odds.get("ah_linea_raw", "N/A")
                odds_info['ah_home_cuota'] = ajax_odds.get('ah_home_cuota', 'N/A')
                odds_info['ah_away_cuota'] = ajax_odds.get('ah_away_cuota', 'N/A')
                odds_info['ah_price_format'] = ajax_odds.get('price_format', 'unverified')
                odds_info['ah_bookmaker_id'] = ajax_odds.get('bookmaker_id')
            if odds_info["goals_linea_raw"] in ["N/A", "-", ""]:
                odds_info["goals_linea_raw"] = ajax_odds.get("goals_linea_raw", "N/A")
                odds_info['goals_over_cuota'] = ajax_odds.get('goals_over_cuota', 'N/A')
                odds_info['goals_under_cuota'] = ajax_odds.get('goals_under_cuota', 'N/A')
                odds_info['ou_price_format'] = ajax_odds.get('price_format', 'unverified')
                odds_info['ou_bookmaker_id'] = ajax_odds.get('bookmaker_id')

    # El feed BF ofrece la línea disponible al consultarlo y no acredita apertura.
    # Las iniciales faltantes se recuperan desde earlyOdds mediante Playwright.
    # Fallback 3: Playwright (para cuotas que requieren JavaScript dinámico)
    if PLAYWRIGHT_AVAILABLE and (odds_info["ah_linea_raw"] in ["N/A", "-", ""] or odds_info["goals_linea_raw"] in ["N/A", "-", ""]) and match_id:
        pw_odds = fetch_odds_with_playwright(match_id)
        if pw_odds:
            if odds_info["ah_linea_raw"] in ["N/A", "-", ""]:
                odds_info["ah_linea_raw"] = pw_odds.get("ah_linea_raw", "N/A")
            if odds_info["goals_linea_raw"] in ["N/A", "-", ""]:
                odds_info["goals_linea_raw"] = pw_odds.get("goals_linea_raw", "N/A")
                
    if odds_info.get('ah_price_format') == odds_info.get('ou_price_format') == 'hongkong':
        odds_info['price_format'] = 'hongkong'
    return odds_info

def extract_standings_data_from_h2h_page_of(soup, team_name):
    data = {
        "name": team_name, "ranking": "N/A", "total_pj": "N/A", "total_v": "N/A",
        "total_e": "N/A", "total_d": "N/A", "total_gf": "N/A", "total_gc": "N/A",
        "specific_pj": "N/A", "specific_v": "N/A", "specific_e": "N/A",
        "specific_d": "N/A", "specific_gf": "N/A", "specific_gc": "N/A",
        "specific_type": "N/A"
    }
    if not soup or not team_name: return data
    standings_section = soup.find("div", id="porletP4")
    if not standings_section: return data
    team_table_soup = None
    is_home_table = False
    home_div = standings_section.find("div", class_="home-div")
    if home_div and _history_team_key(team_name) in _history_team_key(home_div.get_text(strip=True)):
        team_table_soup = home_div.find("table", class_="team-table-home")
        is_home_table = True
        data["specific_type"] = "Est. como Local (en Liga)"
    else:
        guest_div = standings_section.find("div", class_="guest-div")
        if guest_div and _history_team_key(team_name) in _history_team_key(guest_div.get_text(strip=True)):
            team_table_soup = guest_div.find("table", class_="team-table-guest")
            is_home_table = False
            data["specific_type"] = "Est. como Visitante (en Liga)"
    if not team_table_soup: return data
    header_link = team_table_soup.find("a")
    if header_link:
        full_text = header_link.get_text(separator=" ", strip=True)
        rank_match = re.search(r'\[.*?(\d+)\]', full_text)
        if rank_match: data["ranking"] = rank_match.group(1)
    all_rows = team_table_soup.find_all("tr", align="center")
    is_ft_section = False
    for row in all_rows:
        header_cell = row.find("th")
        if header_cell:
            header_text = header_cell.get_text(strip=True)
            if "FT" in header_text: is_ft_section = True
            elif "HT" in header_text: is_ft_section = False
            continue
        if is_ft_section and len(cells := row.find_all("td")) >= 7:
            row_type_element = cells[0].find("span") or cells[0]
            row_type = row_type_element.get_text(strip=True)
            stats = [cell.get_text(strip=True) for cell in cells[1:7]]
            pj, v, e, d, gf, gc = stats
            if row_type == "Total":
                data.update({"total_pj": pj, "total_v": v, "total_e": e, "total_d": d, "total_gf": gf, "total_gc": gc})
            specific_row_needed = "Home" if is_home_table else "Away"
            if row_type == specific_row_needed:
                data.update({"specific_pj": pj, "specific_v": v, "specific_e": e, "specific_d": d, "specific_gf": gf, "specific_gc": gc})
    return data

def extract_over_under_stats_from_div_of(soup, team_type: str):
    default_stats = {"over_pct": 0, "under_pct": 0, "push_pct": 0, "total": 0}
    if not soup: return default_stats
    table_id = "table_v1" if team_type == 'home' else "table_v2"
    table = soup.find("table", id=table_id)
    if not table: return default_stats
    y_bar = table.find("ul", class_="y-bar")
    if not y_bar: return default_stats
    ou_group = None
    for group in y_bar.find_all("li", class_="group"):
        if "Over/Under Odds" in group.get_text():
            ou_group = group
            break
    if not ou_group: return default_stats
    try:
        total_text = ou_group.find("div", class_="tit").find("span").get_text(strip=True)
        total_match = re.search(r'\((\d+)\s*games\)', total_text)
        total = int(total_match.group(1)) if total_match else 0
        values = ou_group.find_all("span", class_="value")
        if len(values) == 3:
            over_pct_text = values[0].get_text(strip=True).replace('%', '')
            push_pct_text = values[1].get_text(strip=True).replace('%', '')
            under_pct_text = values[2].get_text(strip=True).replace('%', '')
            return {"over_pct": float(over_pct_text), "under_pct": float(under_pct_text), "push_pct": float(push_pct_text), "total": total}
    except (ValueError, TypeError, AttributeError):
        return default_stats
    return default_stats

def extract_final_score_of(soup):
    try:
        scores = soup.select('#mScore .end .score')
        if len(scores) == 2 and scores[0].text.strip().isdigit() and scores[1].text.strip().isdigit():
            hs, aws = scores[0].text.strip(), scores[1].text.strip()
            return f"{hs}:{aws}", f"{hs}-{aws}"
    except Exception: pass
    return '?:?', '?-?'

def _parse_to_spain_datetime(date_str, time_str, is_utc=True):
    from .match_clock import source_wall_to_spain
    return source_wall_to_spain(date_str, time_str, is_utc)


def extract_match_datetime_spain(soup):
    """Extrae el datetime del partido convertido a la hora de España."""
    if not soup:
        return None
        
    try:
        # 1. Intentar con el span timeData (suele estar en UTC)
        time_span = soup.find("span", attrs={"name": "timeData"})
        if time_span and time_span.get("data-t"):
            full_time = time_span.get("data-t").strip()
            if ' ' in full_time:
                date_part, time_part = full_time.split(' ', 1)
                parsed = _parse_to_spain_datetime(date_part, time_part, is_utc=True)
                if parsed is not None:
                    return parsed
                
        # 2. Intentar con el script matchInfo (suele estar en GMT+8 o similar)
        scripts = soup.find_all("script")
        for script in scripts:
            if script.string and "var _matchInfo" in script.string:
                match = re.search(r"(?:matchTime|mTime):\s*'([^']*)'", script.string)
                if match:
                    full_time = match.group(1).strip()
                    if ' ' in full_time:
                        date_part, time_part = full_time.split(' ', 1)
                        return _parse_to_spain_datetime(date_part, time_part, is_utc=False)
                break
                
        # 3. Fallback al HTML div#match_time
        time_div = soup.find("div", class_="row", id="match_time")
        if time_div:
            text = time_div.get_text(strip=True)
            if ' ' in text:
                date_part, time_part = text.split(' ', 1)
                return _parse_to_spain_datetime(date_part, time_part, is_utc=True)
            else:
                # A clock without a date cannot identify a historical fixture.
                return None

    except Exception:
        pass
    return None

def extract_match_time_of(soup):
    """Extrae la hora del partido convertida a España (HH:MM)."""
    dt = extract_match_datetime_spain(soup)
    if dt:
        return dt.strftime("%H:%M")
    return "N/A"

def extract_match_date_of(soup):
    """Extrae la fecha del partido convertida a España (M/D/Y)."""
    dt = extract_match_datetime_spain(soup)
    if dt:
        return f"{dt.month}/{dt.day}/{dt.year}"
    return "N/A"


def _normalize_team_name(name):
    if not name: return ""
    # Normalización básica: lowercase, quitar espacios y sufijos comunes
    n = unicodedata.normalize('NFKC', html.unescape(name)).casefold().strip()
    # Eliminar puntuación común y sufijos (ordenados por longitud para evitar solapamientos incorrectos)
    suffixes = [" fc", " cf", " ssc", " as", " csd", " cd", " sc", " ac", " afc"]
    for s in suffixes:
        if n.endswith(s):
            n = n[:-len(s)].strip()
    # Reemplazar algunos caracteres especiales
    n = n.replace("-", " ").replace(".", "")
    return _history_team_key(n)

def extract_h2h_data_of(soup, home_name, away_name, league_id=None, odds_map=None):
    results = {
        'ah1': '-', 'res1': '?:?', 'res1_raw': '?-?', 'match1_id': None, 'date1': 'N/A', 'ou1': '-',
        'ah6': '-', 'res6': '?:?', 'res6_raw': '?-?', 'match6_id': None, 'date6': 'N/A', 'ou6': '-',
        'h2h_gen_home': "Local (H2H Gen)", 'h2h_gen_away': "Visitante (H2H Gen)"
    }
    if not soup or not home_name or not away_name: return results
    
    all_matches = []
    
    # Lista de IDs de tablas donde buscar (Priorizando table_v3 que es la de H2H directo)
    table_ids = ["table_v3", "table_v1", "table_v2"]
    hn_norm = _normalize_team_name(home_name)
    an_norm = _normalize_team_name(away_name)
    
    seen_match_indices = set()

    for t_id in table_ids:
        h2h_table = soup.find("table", id=t_id)
        if not h2h_table: continue
        
        row_id_pattern = re.compile(rf"tr{t_id[-1]}_(\d+)")
        for r in h2h_table.find_all("tr", id=row_id_pattern):
            d = get_match_details_from_row_of(r, score_class_selector=f'fscore_{t_id[-1]}', source_table_type='h2h', odds_map=odds_map)
            if not d: continue
            
            m_idx = d.get('matchIndex')
            if m_idx in seen_match_indices: continue
            
            # Verificar si es un partido entre estos dos equipos (Home vs Away o Away vs Home)
            h_curr = _normalize_team_name(d.get('home', ''))
            a_curr = _normalize_team_name(d.get('away', ''))
            
            is_match = (h_curr == hn_norm and a_curr == an_norm) or (h_curr == an_norm and a_curr == hn_norm)
            
            if is_match:
                if not league_id or (d.get('league_id_hist') and d.get('league_id_hist') == str(league_id)):
                    all_matches.append(d)
                    seen_match_indices.add(m_idx)
    
    if not all_matches: return results
    
    # Ordenar por fecha descendente
    all_matches.sort(key=lambda x: _parse_date_ddmmyyyy(x.get('date', '')), reverse=True)
    
    # H2H General es simplemente el más reciente
    most_recent = all_matches[0]
    results.update({
        'ah6': most_recent.get('ahLine', '-'), 'res6': most_recent.get('score', '?:?'), 'res6_raw': most_recent.get('score_raw', '?-?'),
        'match6_id': most_recent.get('matchIndex'), 'date6': most_recent.get('date', 'N/A'),
        'ou6': most_recent.get('ouLine', '-'),
        'h2h_gen_home': most_recent.get('home'), 'h2h_gen_away': most_recent.get('away'),
        'home_red_gen': most_recent.get('home_red'), 'away_red_gen': most_recent.get('away_red')
    })
    
    # H2H Estadio es el más reciente donde Local es Local y Visitante es Visitante
    for d in all_matches:
        if _normalize_team_name(d['home']) == hn_norm and _normalize_team_name(d['away']) == an_norm:
            results.update({
                'ah1': d.get('ahLine', '-'), 'res1': d.get('score', '?:?'), 'res1_raw': d.get('score_raw', '?-?'),
                'match1_id': d.get('matchIndex'), 'date1': d.get('date', 'N/A'),
                'ou1': d.get('ouLine', '-'),
                'home_red_stadium': d.get('home_red'), 'away_red_stadium': d.get('away_red')
            })
            break
            
    results['all_matches'] = all_matches
    return results

def extract_comparative_match_of(soup, table_id, main_team, opponent, league_id, is_home_table, odds_map=None):
    if not opponent or opponent == "N/A" or not main_team or not (table := soup.find("table", id=table_id)): return None
    score_selector = 'fscore_1' if is_home_table else 'fscore_2'
    
    match_same_league = None
    match_diff_league = None
    
    for row in table.find_all("tr", id=re.compile(rf"tr{table_id[-1]}_\d+")):
        if not (details := get_match_details_from_row_of(row, score_class_selector=score_selector, source_table_type='hist', odds_map=odds_map)): continue
        
        h, a = _history_team_key(details.get('home')), _history_team_key(details.get('away'))
        main, opp = _history_team_key(main_team), _history_team_key(opponent)
        
        if (main == h and opp == a) or (main == a and opp == h):
            res = {
                "score": details.get('score', '?:?'), "ah_line": details.get('ahLine', '-'), "localia": 'H' if main == h else 'A',
                "home_team": details.get('home'), "away_team": details.get('away'), "match_id": details.get('matchIndex'),
                "date": details.get('date', 'N/A'), "home_red": details.get('home_red'), "away_red": details.get('away_red'),
                "is_different_league": False
            }
            
            # Si es la misma liga, retornamos de inmediato
            if not league_id or details.get('league_id_hist') == str(league_id):
                return res
            else:
                # Si es diferente liga, lo guardamos por si no encontramos nada mejor
                if not match_diff_league:
                    res["is_different_league"] = True
                    match_diff_league = res
                    
    return match_diff_league


def _history_soup(content):
    soup = BeautifulSoup(content, "lxml")
    if REGIONAL:
        for link in soup.select("a[onclick]"):
            onclick_val = link.get("onclick") or ""
            match = re.search(r"team\((\d+)\)", onclick_val, re.I)
            if match:
                current_txt = link.get_text(" ", strip=True)
                if _has_thai_script_of(current_txt):
                    translated = teams.get(match[1])
                    if translated and not _has_thai_script_of(translated):
                        link.string = translated
                    elif current_txt:
                        link.string = _normalize_thai_markers_of(current_txt)
        for tr in soup.select("table[id^=table_v] tr[name]"):
            lid = str(tr.get("name") or "").strip()
            if lid and lid in leagues:
                l_txt = leagues[lid]
                if l_txt and not _has_thai_script_of(l_txt):
                    td_league = tr.find("td")
                    if td_league and _has_thai_script_of(td_league.get_text(" ", strip=True)):
                        span = td_league.find("a") or td_league.find("span")
                        if span:
                            span.string = l_txt
    return soup


def _soup_has_thai_match_info_of(soup) -> bool:
    _, _, _, h_n, a_n, l_n = get_team_league_info_from_script_of(soup)
    if any(_has_thai_script_of(val) for val in (h_n, a_n, l_n)):
        return True
    for link in soup.select("table#table_v1 a, table#table_v2 a, table#table_v3 a"):
        if _has_thai_script_of(link.get_text(" ", strip=True)):
            return True
    return False


def _load_main_match_soup(main_match_id: str):
    candidate_hosts = list(dict.fromkeys([
        "https://live.nowgoal.life",
        "https://www.nowgoal.net",
        "https://nowgoal.net",
        "https://live14.goaloo28.com",
        "https://live10.goaloo28.com",
        "https://live1.goaloo28.com",
        BASE_URL_OF.rstrip("/"),
        "https://www.nowgoal2.top",
        "https://nowgoal2.top",
    ]))
    session = get_requests_session_of()
    last_error = None
    cloudflare_hosts = 0
    saw_thai_response = False
    for host in candidate_hosts:
        main_page_url = f"{host}/match/h2h-{main_match_id}"
        try:
            _set_english_cookie_of(session, host)
            response = session.get(main_page_url, timeout=(4.0, REQUEST_TIMEOUT_SECONDS), verify=False)
            response.raise_for_status()
            soup = _history_soup(response.text)
            if soup.find("table", id="table_v1") or soup.find("table", id="table_v2"):
                if not _soup_has_thai_match_info_of(soup):
                    return soup
                saw_thai_response = True
                logging.warning("NowGoal H2H %s en %s contiene tailandés; probando siguiente espejo en inglés.", main_match_id, host)
                continue
            last_error = ValueError(f"Tablas de historial ausentes en {host}")
        except requests.exceptions.RequestException as exc:
            last_error = exc
            response = getattr(exc, "response", None)
            response_text = str(getattr(response, "text", "") or "").lower()
            if getattr(response, "status_code", None) == 403 and (
                "cloudflare" in response_text
                or "verificación de seguridad" in response_text
                or "security check" in response_text
                or "just a moment" in response_text
            ):
                cloudflare_hosts += 1
                logging.warning(
                    "NowGoal H2H bloqueado por Cloudflare para %s en %s; probando siguiente espejo.",
                    main_match_id,
                    host,
                )
                continue
            logging.warning("NowGoal H2H falló en %s para %s: %s", host, main_match_id, exc)
    cloudflare_blocked = cloudflare_hosts == len(candidate_hosts)
    if sync_playwright is not None and not cloudflare_blocked:
        try:
            with _playwright_semaphore:
                with sync_playwright() as playwright:
                    browser = playwright.chromium.launch(headless=True)
                    context = browser.new_context(
                        locale="en-US",
                        extra_http_headers={"Accept-Language": REQUEST_HEADERS["Accept-Language"]},
                    )
                    context.add_cookies([
                        {"name": "localUICulture", "value": "1", "url": h}
                        for h in candidate_hosts
                    ])
                    page = context.new_page()
                    try:
                        for host in candidate_hosts:
                            response = None
                            try:
                                page.set_extra_http_headers({
                                    "Accept-Language": REQUEST_HEADERS["Accept-Language"],
                                    "Referer": f"{host}/",
                                })
                                response = page.goto(
                                    f"{host}/match/h2h-{main_match_id}",
                                    wait_until="domcontentloaded",
                                    timeout=18000,
                                )
                                if response and response.status == 403:
                                    body_preview = " ".join(page.locator("body").inner_text(timeout=1500).split())[:300]
                                    if "cloudflare" in body_preview.lower() or "verificación de seguridad" in body_preview.lower():
                                        last_error = RuntimeError("NowGoal bloqueó la consulta con Cloudflare (HTTP 403)")
                                        logging.warning(
                                            "NowGoal H2H bloqueado por Cloudflare en navegador para %s (%s); probando siguiente espejo",
                                            main_match_id,
                                            host,
                                        )
                                        continue
                                page.wait_for_selector(
                                    "#table_v1, #table_v2",
                                    state="attached",
                                    timeout=10000,
                                )
                                soup = _history_soup(page.content())
                                if soup.find("table", id="table_v1") or soup.find("table", id="table_v2"):
                                    if not _soup_has_thai_match_info_of(soup):
                                        return soup
                                    saw_thai_response = True
                            except Exception as exc:
                                last_error = exc
                                try:
                                    body_preview = " ".join(page.locator("body").inner_text(timeout=1500).split())[:300]
                                except Exception:
                                    body_preview = ""
                                logging.warning(
                                    "NowGoal H2H en navegador falló en %s para %s: %s; status=%s; title=%s; url=%s; body=%s",
                                    host,
                                    main_match_id,
                                    exc,
                                    response.status if response else None,
                                    page.title(),
                                    page.url,
                                    body_preview,
                                )
                    finally:
                        context.close()
                        browser.close()
        except Exception as exc:
            last_error = exc
            logging.warning("No se pudo iniciar navegador para H2H %s: %s", main_match_id, exc)
    if saw_thai_response:
        raise RuntimeError(f"NowGoal devolvió texto en tailandés para el partido {main_match_id} en todos los espejos")
    if last_error:
        raise last_error
    raise RuntimeError(f"No se pudo cargar el H2H {main_match_id} desde ningún dominio disponible")

from pathlib import Path

def load_cached_finished_matches():
    """Carga los partidos finalizados desde data.json."""
    # Intentar localizar data.json en directorios padres
    candidates = [
        Path(__file__).resolve().parent.parent.parent / 'data.json', # src/modules/../.. -> root
        Path("data.json").resolve() # Fallback to current working directory
    ]
    
    data_file = None
    for c in candidates:
        if c.exists():
            data_file = c
            break
            
    if not data_file:
        return []

    try:
        with open(data_file, 'r', encoding='utf-8') as f:
            data = json.load(f)
            return data.get('finished_matches', [])
    except Exception as e:
        print(f"Error loading data.json: {e}")
        return []

def _analizar_partido_completo_unlocked(match_id: str, force_refresh: bool = False, check_odds_early: bool = False, include_summary_stats: bool = True):
    main_match_id = "".join(filter(str.isdigit, str(match_id)))
    if not main_match_id:
        return {"error": "ID de partido inválido."}

    if not force_refresh:
        cached_payload = _get_cached_analysis(main_match_id)
        if cached_payload and int(cached_payload.get("history_data_version") or 0) >= 3:
            if not include_summary_stats or cached_payload.get('summary_stats_status') == 'complete':
                return cached_payload

    start_time = time.time()
    try:
        soup_completo = _load_main_match_soup(main_match_id)
        home_id, away_id, league_id, home_name, away_name, league_name = get_team_league_info_from_script_of(soup_completo)
        
        # --- EARLY ODDS CHECK (Optimizacion) ---
        if check_odds_early:
            early_odds = extract_bet365_initial_odds_of(soup_completo, main_match_id)
            ah_check = early_odds.get('ah_linea_raw', 'N/A')
            if ah_check in ['N/A', '-', '?', '', None]:
                # Intento de Fallback rápido (si está implementado en extract_bet365... ya lo hace, pero revisemos extras)
                # extract_bet365_initial_odds_of ya tiene fallbacks internos.
                return {"error": "No valid AH odds found", "skipped": True}
        
        # --- LIGA NEUTRA LOGIC ---
        is_neutral_venue = _is_neutral_league(league_name)
            
        home_standings = extract_standings_data_from_h2h_page_of(soup_completo, home_name)
        away_standings = extract_standings_data_from_h2h_page_of(soup_completo, away_name)
        key_match_id_rival_a, rival_a_id, rival_a_name, is_diff_league_a = get_rival_a_for_original_h2h_of(soup_completo, league_id)
        _, rival_b_id, rival_b_name, is_diff_league_b = get_rival_b_for_original_h2h_of(soup_completo, league_id)
        
        # Extraer mapa de cuotas históricas
        odds_map = extract_vs_market_odds(soup_completo)
        
        last_home_match = extract_last_match_in_league_of(soup_completo, "table_v1", home_name, league_id, True, odds_map, is_neutral_venue=is_neutral_venue)
        last_away_match = extract_last_match_in_league_of(soup_completo, "table_v2", away_name, league_id, False, odds_map, is_neutral_venue=is_neutral_venue)
        
        # Dos muestras completas, siempre dentro de la competición actual:
        # localía específica y general. Si la primera está vacía, los consumidores
        # históricos reciben la general como respaldo.
        recent_home_specific = extract_recent_matches(
            soup_completo, "table_v1", home_name, league_id, True, odds_map,
            limit=10, is_neutral_venue=is_neutral_venue,
        )
        recent_away_specific = extract_recent_matches(
            soup_completo, "table_v2", away_name, league_id, False, odds_map,
            limit=10, is_neutral_venue=is_neutral_venue,
        )
        recent_home_general = extract_recent_matches(
            soup_completo, "table_v1", home_name, league_id, True, odds_map,
            limit=10, is_neutral_venue=True,
        )
        recent_away_general = extract_recent_matches(
            soup_completo, "table_v2", away_name, league_id, False, odds_map,
            limit=10, is_neutral_venue=True,
        )
        recent_home_all = extract_recent_matches(
            soup_completo, "table_v1", home_name, None, True, odds_map,
            limit=100, is_neutral_venue=True,
        )
        recent_away_all = extract_recent_matches(
            soup_completo, "table_v2", away_name, None, False, odds_map,
            limit=100, is_neutral_venue=True,
        )
        recent_home_matches = recent_home_specific or recent_home_general
        recent_away_matches = recent_away_specific or recent_away_general
        recent_away_matches_all = recent_away_general

        # El contexto previo usa todas las competiciones. En liga normal mantiene
        # la localía; en liga neutral incluye casa y fuera para cada equipo.
        context_home_matches = extract_recent_matches(
            soup_completo, "table_v1", home_name, None, True, odds_map,
            limit=100, is_neutral_venue=is_neutral_venue,
        )
        context_away_matches = extract_recent_matches(
            soup_completo, "table_v2", away_name, None, False, odds_map,
            limit=100, is_neutral_venue=is_neutral_venue,
        )

        home_ou_stats_specific = calculate_over_under_stats(
            recent_home_specific, "same_league_home",
        )
        away_ou_stats_specific = calculate_over_under_stats(
            recent_away_specific, "same_league_away",
        )
        home_ou_stats_general = calculate_over_under_stats(
            recent_home_general, "same_league_general",
        )
        away_ou_stats_general = calculate_over_under_stats(
            recent_away_general, "same_league_general",
        )
        home_ou_stats = (
            home_ou_stats_specific
            if home_ou_stats_specific["total"]
            else {**home_ou_stats_general, "is_general_fallback": True}
        )
        away_ou_stats = (
            away_ou_stats_specific
            if away_ou_stats_specific["total"]
            else {**away_ou_stats_general, "is_general_fallback": True}
        )
        
        h2h_data = extract_h2h_data_of(soup_completo, home_name, away_name, None, odds_map)
        previous_h2h_context = extract_previous_h2h_context(h2h_data)
        comp_L_vs_UV_A = extract_comparative_match_of(soup_completo, "table_v1", home_name, (last_away_match or {}).get('home_team'), league_id, True, odds_map)
        comp_V_vs_UL_H = extract_comparative_match_of(soup_completo, "table_v2", away_name, (last_home_match or {}).get('away_team'), league_id, False, odds_map)
        main_match_odds_data = extract_bet365_initial_odds_of(soup_completo, main_match_id)
        final_score, _ = extract_final_score_of(soup_completo)
        match_dt_spain = extract_match_datetime_spain(soup_completo)
        match_time = match_dt_spain.strftime("%H:%M") if match_dt_spain else "N/A"
        match_date = f"{match_dt_spain.month}/{match_dt_spain.day}/{match_dt_spain.year}" if match_dt_spain else "N/A"
        match_start_time = match_dt_spain.isoformat() if match_dt_spain else None
        details_h2h_col3 = get_h2h_details_for_original_logic_of(
            key_match_id_rival_a, rival_a_id, rival_b_id, rival_a_name, rival_b_name
        )
        if details_h2h_col3 and details_h2h_col3.get("status") == "found":
            details_h2h_col3["is_different_league"] = is_diff_league_a or is_diff_league_b
        
        # Agregar datos del H2H Col3 al diccionario h2h_data
        h2h_data['col3_data'] = details_h2h_col3 if details_h2h_col3 else {}
        # --- Determinar Rivales Intencionados (para CSV aunque no haya match) ---
        rival_name_for_home_to_find = "N/A"
        if last_away_match:
            # El rival del Home Team para la comparativa es el equipo contra el que jugó el Away Team recientemente
            lat_home = last_away_match.get('home_team', '')
            lat_away = last_away_match.get('away_team', '')
            # Asumimos que away_name jugó ahí. Si away_name es home, rival es away.
            if _history_team_key(away_name) == _history_team_key(lat_home): rival_name_for_home_to_find = lat_away
            else: rival_name_for_home_to_find = lat_home

        rival_name_for_away_to_find = "N/A"
        if last_home_match:
            lhm_home = last_home_match.get('home_team', '')
            lhm_away = last_home_match.get('away_team', '')
            if _history_team_key(home_name) == _history_team_key(lhm_home): rival_name_for_away_to_find = lhm_away
            else: rival_name_for_away_to_find = lhm_home
        # ---------------------------------------------------------------------

        # --- Determinar Rivales para Comparativas Indirectas (si existen) ---
        if comp_L_vs_UV_A:
            # Home Team vs Rival. Find Rival.
            h_team = comp_L_vs_UV_A.get('home_team', '')
            a_team = comp_L_vs_UV_A.get('away_team', '')
            # Simple heuristic: The one that is NOT the home_name is the rival
            # Normalize for comparison
            hn_norm = _history_team_key(home_name)
            if _history_team_key(h_team) == hn_norm:
                comp_L_vs_UV_A['rival_name'] = a_team
            elif _history_team_key(a_team) == hn_norm:
                comp_L_vs_UV_A['rival_name'] = h_team
            else:
                # Fallback: try partial match
                comp_L_vs_UV_A['rival_name'] = "Rival Desconocido"

        if comp_V_vs_UL_H:
            # Away Team vs Rival.
            h_team = comp_V_vs_UL_H.get('home_team', '')
            a_team = comp_V_vs_UL_H.get('away_team', '')
            an_norm = _history_team_key(away_name)
            if _history_team_key(h_team) == an_norm:
                comp_V_vs_UL_H['rival_name'] = a_team
            elif _history_team_key(a_team) == an_norm:
                comp_V_vs_UL_H['rival_name'] = h_team
            else:
                comp_V_vs_UL_H['rival_name'] = "Rival Desconocido"
        # -----------------------------------------------------

    except Exception as exc:
        return {"error": f"Error durante el análisis: {exc}"}

    market_analysis_html, market_analysis_data = generar_analisis_completo_mercado(
        main_match_odds_data, 
        h2h_data, 
        home_name, 
        away_name,
        prev_home_data=last_home_match,
        prev_away_data=last_away_match
    )
    historical_matches_html = _build_historical_matches_list_html(recent_home_matches, recent_away_matches, home_name, away_name)

    def get_stats_rows(match_id_value):
        if not include_summary_stats or not match_id_value:
            return []
        df = get_match_progression_stats_data(str(match_id_value))
        return _df_to_rows(df)

    # Future matches have no progression statistics; query only completed references.
    main_match_stats = get_stats_rows(main_match_id) if re.fullmatch(r"\d+\s*[:-]\s*\d+", str(final_score or '').strip()) else []
    last_home_match_stats = get_stats_rows((last_home_match or {}).get('match_id'))
    last_away_match_stats = get_stats_rows((last_away_match or {}).get('match_id'))
    h2h_col3_stats = get_stats_rows((details_h2h_col3 or {}).get('match_id'))
    comp_L_vs_UV_A_stats = get_stats_rows((comp_L_vs_UV_A or {}).get('match_id'))
    comp_V_vs_UL_H_stats = get_stats_rows((comp_V_vs_UL_H or {}).get('match_id'))
    h2h_stadium_stats = get_stats_rows(h2h_data.get('match1_id'))
    h2h_general_stats = get_stats_rows(h2h_data.get('match6_id'))

    results = {
        "match_id": main_match_id,
        "history_data_version": 3,
        "summary_stats_status": "complete" if include_summary_stats else "deferred",
        "home_name": home_name,
        "away_name": away_name,
        "league_name": league_name,
        "is_neutral_venue": is_neutral_venue,
        "final_score": final_score,
        "time": match_time,
        "match_date": match_date,
        "start_time": match_start_time,
        "home_standings": home_standings,
        "away_standings": away_standings,
        "home_ou_stats": home_ou_stats,
        "away_ou_stats": away_ou_stats,
        "home_ou_stats_specific": home_ou_stats_specific,
        "away_ou_stats_specific": away_ou_stats_specific,
        "home_ou_stats_general": home_ou_stats_general,
        "away_ou_stats_general": away_ou_stats_general,
        "main_match_odds": {
            "ah_linea": format_ah_as_decimal_string_of(main_match_odds_data.get('ah_linea_raw', '?')),
            "goals_linea": format_ah_as_decimal_string_of(main_match_odds_data.get('goals_linea_raw', '?')),
            "ah_home_cuota": main_match_odds_data.get('ah_home_cuota'),
            "ah_away_cuota": main_match_odds_data.get('ah_away_cuota'),
            "goals_over_cuota": main_match_odds_data.get('goals_over_cuota'),
            "goals_under_cuota": main_match_odds_data.get('goals_under_cuota'),
            # Conservar el precio original; no inferir su formato por magnitud.
            "price_format": main_match_odds_data.get('price_format', 'unverified'),
            "odds_stage": main_match_odds_data.get('odds_stage', 'unverified'),
            "captured_at": main_match_odds_data.get('captured_at'),
            "ah_price_format": main_match_odds_data.get('ah_price_format', main_match_odds_data.get('price_format', 'unverified')),
            "ou_price_format": main_match_odds_data.get('ou_price_format', main_match_odds_data.get('price_format', 'unverified')),
            "ah_bookmaker_id": main_match_odds_data.get('ah_bookmaker_id'),
            "ou_bookmaker_id": main_match_odds_data.get('ou_bookmaker_id'),
        },
        # Estadisticas del propio partido. El Explorador historico usa esta
        # coleccion al reutilizar el encuentro como Prev/H2H/indirecta.
        "stats_rows": main_match_stats,
        "market_analysis_html": market_analysis_html,
        "market_analysis_data": market_analysis_data,
        "historical_matches_html": historical_matches_html,
        "pre_match_context": {
            "context_data_version": 2,
            "league_id": str(league_id) if league_id is not None else None,
            "current": {
                "date": match_date,
                "home_name": home_name,
                "away_name": away_name,
                "league_id": str(league_id) if league_id is not None else None,
                "league_name": league_name,
                "is_neutral_venue": is_neutral_venue,
                "home_matches": context_home_matches,
                "away_matches": context_away_matches,
                "home_matches_all": recent_home_all,
                "away_matches_all": recent_away_all,
            },
            "previous": previous_h2h_context,
        },
        "last_home_match": {**last_home_match, "stats_rows": last_home_match_stats} if last_home_match else None,
        "last_away_match": {**last_away_match, "stats_rows": last_away_match_stats} if last_away_match else None,
        "h2h_col3": {
            **details_h2h_col3,
            "stats_rows": h2h_col3_stats
        } if details_h2h_col3 else None,
        
        "comparativas_indirectas": {
            "left": {
                **(comp_L_vs_UV_A if comp_L_vs_UV_A else {}),
                "stats_rows": comp_L_vs_UV_A_stats if comp_L_vs_UV_A else None,
                "title_home_name": home_name,
                "title_away_name": away_name,
                "rival_name": comp_L_vs_UV_A.get('rival_name') if comp_L_vs_UV_A else rival_name_for_home_to_find
            },
            "right": {
                **(comp_V_vs_UL_H if comp_V_vs_UL_H else {}),
                "stats_rows": comp_V_vs_UL_H_stats if comp_V_vs_UL_H else None,
                "title_home_name": home_name,
                "title_away_name": away_name,
                "rival_name": comp_V_vs_UL_H.get('rival_name') if comp_V_vs_UL_H else rival_name_for_away_to_find
            }
        },

        "h2h_stadium": {**h2h_data, "stats_rows": h2h_stadium_stats},
        "h2h_general": {**h2h_data, "stats_rows": h2h_general_stats},
        "recent_home_matches": recent_home_matches,
        "recent_away_matches": recent_away_matches,
        "recent_home_matches_all": recent_home_all,
        "recent_away_matches_all": recent_away_all,
        "recent_home_matches_same_league_specific": recent_home_specific,
        "recent_away_matches_same_league_specific": recent_away_specific,
        "recent_home_matches_same_league_general": recent_home_general,
        "recent_away_matches_same_league_general": recent_away_general,
        "execution_time_seconds": round(time.time() - start_time, 2),
    }

    normalize_red_card_stats_payload(results)
    _set_cached_analysis(main_match_id, results)
    return copy.deepcopy(results)


def analizar_partido_completo(match_id: str, force_refresh: bool = False, check_odds_early: bool = False, include_summary_stats: bool = True):
    """Run a complete analysis under the process-wide memory guard."""
    with _analysis_semaphore:
        return _analizar_partido_completo_unlocked(
            match_id,
            force_refresh=force_refresh,
            check_odds_early=check_odds_early,
            include_summary_stats=include_summary_stats,
        )


_match_odds_movement_cache = {}
_match_odds_movement_lock = threading.Lock()


def get_match_odds_movement_of(match_id: str) -> dict:
    """Extrae las cuotas Initial vs Live (AH, O/U, 1X2) de Bet365/Crown para el partido actual analizable."""
    if not match_id or not str(match_id).isdigit():
        return {"status": "error", "error": "ID de partido inválido"}
    match_id = str(match_id)
    with _match_odds_movement_lock:
        if match_id in _match_odds_movement_cache:
            return copy.deepcopy(_match_odds_movement_cache[match_id])
    url = f"{BASE_URL_OF}/Ajax/SoccerAjax/?type=1&id={match_id}"
    try:
        session = get_requests_session_of()
        resp = session.get(url, timeout=REQUEST_TIMEOUT_SECONDS, verify=False)
        if resp.status_code != 200:
            return {"status": "error", "error": f"Error HTTP {resp.status_code}"}
        dj = resp.json() if resp.text.startswith("{") else {}
        if dj.get("ErrCode") != 0 or not dj.get("Data"):
            return {"status": "not_found", "message": "Sin datos de cuotas disponibles para este partido"}
        
        raw_data = dj["Data"]
        companies = raw_data.split('^')
        bookies = {}
        for comp in companies:
            if '*' not in comp:
                continue
            cid_raw, odds_str = comp.split('*', 1)
            cid = cid_raw.split(';')[0].strip()
            cname = cid_raw.split(';')[1].strip() if ';' in cid_raw else cid
            if cid == '8': cname = 'Bet365'
            elif cid == '3': cname = 'Crown'
            elif cid == '31': cname = 'Sbobet'
            elif cid == '12': cname = 'Easybets'
            elif cid == '50': cname = '1xBet'
            bookies[cid] = (cname, odds_str)
            
        priority = ["8", "3", "31", "12", "50"]
        found_id, found_name, found_str = None, None, None
        for p in priority:
            if p in bookies:
                found_id = p
                found_name, found_str = bookies[p]
                break
        if not found_id and bookies:
            found_id, (found_name, found_str) = next(iter(bookies.items()))
        if not found_id:
            return {"status": "not_found", "message": "No se encontró casa de apuestas compatible"}
            
        parts = [p.split(',') for p in found_str.split(';') if len(p.split(',')) >= 14]
        if not parts:
            return {"status": "not_found", "message": "Datos incompletos de cuotas"}
            
        init_p = parts[0]
        live_p = parts[1] if len(parts) > 1 else init_p
        
        def fmt_ah(val):
            if not val or val in ('-', 'N/A'): return '-'
            return format_ah_as_decimal_string_of(str(val))
            
        def calc_mov(v_init, v_live):
            try:
                i = float(v_init)
                l = float(v_live)
                diff = l - i
                if abs(diff) < 0.01: return "IGUAL", 0.0
                return ("SUBE" if diff > 0 else "BAJA"), round(diff, 2)
            except Exception:
                return "IGUAL", 0.0

        # En NowGoal SoccerAjax/?type=1, las columnas 3..5 corresponden a la linea secundaria europea
        # (que en handicaps elevados se fija por defecto en 3), mientras que las columnas 7..9 corresponden
        # al Handicap Asiatico real (7: Home, 8: AH Line, 9: Away).
        # Columnas 7..9 son el AH real; no hacer fallback a columnas 3..5 para no capturar el 3 europeo.
        ah_init_val = init_p[8] if len(init_p) > 8 else ''
        ah_init_h = init_p[7] if len(init_p) > 7 else '-'
        ah_init_a = init_p[9] if len(init_p) > 9 else '-'

        ah_live_val = live_p[8] if len(live_p) > 8 else ''
        ah_live_h = live_p[7] if len(live_p) > 7 else '-'
        ah_live_a = live_p[9] if len(live_p) > 9 else '-'

        ah_init_fmt = fmt_ah(ah_init_val)
        ah_live_fmt = fmt_ah(ah_live_val)
        ah_mov, ah_diff = calc_mov(ah_init_fmt, ah_live_fmt)

        ou_init_fmt = fmt_ah(init_p[12])
        ou_live_fmt = fmt_ah(live_p[12])
        if ou_init_fmt in ('-', 'N/A') and ou_live_fmt not in ('-', 'N/A'):
            ou_init_fmt = ou_live_fmt
        ou_mov, ou_diff = calc_mov(ou_init_fmt, ou_live_fmt)

        if ah_init_fmt in ('-', 'N/A') and ah_live_fmt not in ('-', 'N/A'):
            ah_init_fmt = ah_live_fmt
        ah_mov, ah_diff = calc_mov(ah_init_fmt, ah_live_fmt)

        res = {
            "status": "success",
            "match_id": match_id,
            "bookmaker_name": found_name,
            "bookmaker_id": found_id,
            "ah": {
                "initial": {"home": ah_init_h, "line": ah_init_fmt, "away": ah_init_a},
                "live": {"home": ah_live_h, "line": ah_live_fmt, "away": ah_live_a},
                "movement": ah_mov,
                "diff": ah_diff,
            },
            "ou": {
                "initial": {"over": init_p[11], "line": ou_init_fmt, "under": init_p[13]},
                "live": {"over": live_p[11], "line": ou_live_fmt, "under": live_p[13]},
                "movement": ou_mov,
                "diff": ou_diff,
            },
            "1x2": {
                "initial": {"home": init_p[0], "draw": init_p[1], "away": init_p[2]},
                "live": {"home": live_p[0], "draw": live_p[1], "away": live_p[2]},
            }
        }
        with _match_odds_movement_lock:
            _match_odds_movement_cache[match_id] = res
        return res
    except Exception as exc:
        LOGGER.exception("Error en get_match_odds_movement_of: %s", exc)
        return {"status": "error", "error": str(exc)}
