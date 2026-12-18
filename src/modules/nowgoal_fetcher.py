"""NowGoal data fetcher and parser using direct JS extraction and Playwright fallback.

NowGoal serves real-time match arrays (variables A and B) through data scripts (e.g., /gf/data/bf_en-idn.js).
This module first tries ultra-fast direct HTTP endpoints with session cookies; if challenged or empty,
it uses headless Playwright to evaluate the global `A` and `B` JS objects directly from browser memory,
providing 100% reliable real-time upcoming, live, and finished match schedules.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import os
import re
import threading
import time
import xml.etree.ElementTree as ET
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo
import requests
from requests.adapters import HTTPAdapter
from urllib.parse import urlparse
import urllib3
from urllib3.util.retry import Retry

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

LOGGER = logging.getLogger(__name__)
SPAIN_TZ = ZoneInfo("Europe/Madrid")
UTC_TZ = dt.timezone.utc

REGIONAL = os.getenv("GITHUB_ACTIONS") == "true"
if REGIONAL:
    from .fixture_names import teams, leagues

NOWGOAL_BASE_HOSTS = [
    "https://live.nowgoal.life",
    "https://www.nowgoal.net",
    "https://nowgoal.net",
    "https://live14.goaloo28.com",
    "https://live10.goaloo28.com",
    "https://live1.goaloo28.com",
    "https://www.nowgoal2.top",
    "https://nowgoal2.top",
]
VALIDATION_ENGLISH_HOST = "https://live.nowgoal.life"
NOWGOAL_RESULTS_PATH = "/football/results"

_session_lock = threading.Lock()
_shared_session: Optional[requests.Session] = None
_THAI_SCRIPT_RE = re.compile(r"[\u0E00-\u0E7F]")
_THAI_WOMEN_RE = re.compile(r"\(\s*ญ\s*\)")
_THAI_U_AGE_RE = re.compile(r"ยู\s*(\d{2})")


def _has_thai_script(value: Any) -> bool:
    return bool(value and _THAI_SCRIPT_RE.search(str(value)))


def _normalize_thai_markers(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    text = _THAI_WOMEN_RE.sub("(W)", text)
    text = _THAI_U_AGE_RE.sub(r"U\1", text)
    return re.sub(r"\s+", " ", text).strip()


def _set_english_cookie(session: requests.Session, host_or_url: str) -> None:
    if not host_or_url:
        return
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


def get_requests_session() -> requests.Session:
    global _shared_session
    with _session_lock:
        if _shared_session is None:
            session = requests.Session()
            retries = Retry(
                total=2,
                connect=2,
                read=2,
                backoff_factor=0.3,
                status_forcelist=[500, 502, 503, 504],
                raise_on_status=False,
            )
            adapter = HTTPAdapter(max_retries=retries)
            session.mount("https://", adapter)
            session.mount("http://", adapter)
            session.headers.update({
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
                ),
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
                "Connection": "keep-alive",
            })
            for default_host in ("live.nowgoal.life", "www.nowgoal.net"):
                _set_english_cookie(session, default_host)
            _shared_session = session
        return _shared_session


_NEUTRAL_TAG_RE = re.compile(r"<font[^>]*>\s*\(N\)\s*</font>", re.IGNORECASE)
_HTML_TAG_RE = re.compile(r"<[^>]+>")


def _clean_team_name(raw_value: Any, fallback: str) -> str:
    """Elimina marcadores HTML como <font color=#880000>(N)</font> de nombres de equipo."""
    if raw_value is None:
        return fallback
    text = _NEUTRAL_TAG_RE.sub("", str(raw_value))
    text = _HTML_TAG_RE.sub("", text)
    text = " ".join(text.split()).strip()
    return text or fallback


def _sanitize_js_row(raw_row: str) -> Optional[List[Any]]:
    """Sanitiza una fila JS de NowGoal (A[x]=[...] o B[x]=[...]) a una lista Python."""
    if not raw_row:
        return None
    placeholder = "\x00SQ\x00"
    clean = raw_row.replace("\\'", placeholder).replace("'", '"').replace(placeholder, "'")
    while ",," in clean:
        clean = clean.replace(",,", ",null,")
    clean = clean.strip()
    if clean.startswith(","):
        clean = "null" + clean
    if clean.endswith(","):
        clean = clean + "null"
    try:
        parsed = json.loads(f"[{clean}]")
        return parsed if isinstance(parsed, list) else None
    except Exception:
        return None


def _parse_nowgoal_date_to_spain(date_raw: Any) -> Optional[dt.datetime]:
    """
    Parsea la fecha NowGoal en UTC a datetime con zona horaria de España (Europe/Madrid).
    Formatos admitidos: '2026-08-28 19:00:00', '2026,7,28,19,0,0' (mes base 0 en JS).
    """
    if not date_raw:
        return None
    text = str(date_raw).strip()
    # An explicit ISO offset identifies an instant; never strip or reinterpret it.
    if 'T' in text or text.endswith('Z') or re.search(r'[+-]\d{2}:\d{2}$', text):
        try:
            parsed = dt.datetime.fromisoformat(text.replace('Z', '+00:00'))
            return (parsed.replace(tzinfo=UTC_TZ) if parsed.tzinfo is None else parsed).astimezone(SPAIN_TZ)
        except ValueError:
            return None

    # Formato estándar 'YYYY-MM-DD HH:MM:SS'
    m_std = re.match(r"^(\d{4})[/-](\d{1,2})[/-](\d{1,2})\s+(\d{1,2}):(\d{2})(?::(\d{2}))?", text)
    if m_std:
        try:
            y, mo, d, h, mi = (int(x) for x in m_std.groups()[:5])
            s = int(m_std.group(6) or 0)
            dt_utc = dt.datetime(y, mo, d, h, mi, s, tzinfo=UTC_TZ)
            return dt_utc.astimezone(SPAIN_TZ)
        except Exception:
            pass

    # Formato separado por comas de JS (año, mes_0_idx, dia, hora, minuto...)
    parts = [p.strip() for p in text.split(",") if p.strip()]
    if len(parts) >= 5:
        try:
            year = int(parts[0])
            js_month = int(parts[1])
            month = js_month + 1 if 0 <= js_month <= 11 else js_month
            day = int(parts[2])
            hour = int(parts[3])
            minute = int(parts[4])
            dt_utc = dt.datetime(year, month, day, hour, minute, tzinfo=UTC_TZ)
            return dt_utc.astimezone(SPAIN_TZ)
        except Exception:
            pass

    return None


def _parse_market_number(val: Any, minimum: float, maximum: float) -> Optional[float]:
    if val in (None, "", "N/A", "null", "None", "-", "?", "--", "undefined"):
        return None
    text = str(val).strip().replace("−", "-").replace(",", ".").replace("+", "")
    if "→" in text:
        text = text.split("→")[-1].strip()
    elif "->" in text:
        text = text.split("->")[-1].strip()
    try:
        if "/" in text:
            parts = [float(part.strip()) for part in text.split("/")]
            if len(parts) != 2:
                return None
            number = sum(parts) / 2.0
        else:
            number = float(text)
    except (TypeError, ValueError):
        return None
    return number if minimum <= number <= maximum else None


def parse_handicap_numeric(val: Any) -> Optional[float]:
    """Normaliza AH decimal o partido (0/0.5, 0.5/1, etc.)."""
    return _parse_market_number(val, -10.0, 10.0)


def _is_valid_numeric_handicap(val: Any) -> bool:
    return parse_handicap_numeric(val) is not None


def parse_goal_line_numeric(val: Any) -> Optional[float]:
    """Normaliza O/U decimal o partido (2/2.5, 2.5/3, etc.)."""
    return _parse_market_number(val, 0.5, 15.0)


def _is_valid_numeric_goal_line(val: Any) -> bool:
    return parse_goal_line_numeric(val) is not None


def fetch_bf_data_raw(return_odds: bool = False) -> Any:
    """Descarga el feed ``All`` completo y, opcionalmente, sus líneas AH/O-U.

    NowGoal no siempre incrusta las líneas en el array ``A``. Muchos partidos
    (especialmente reservas y ligas secundarias) solo las publican en los XML de
    cada casa. Si no se cruzan ambos orígenes, esos partidos desaparecen de la
    cola aunque sean visibles en la pestaña All.
    """
    session = get_requests_session()
    endpoints = [
        "/gf/data/bf_en-idn.js",
        "/gf/data/bf_en-idn1.js",
        "/gf/data/bf_en.js",
        "/gf/data/bf_change_en.js",
    ]

    from urllib.parse import urlparse

    for host in NOWGOAL_BASE_HOSTS:
        try:
            _set_english_cookie(session, host)
            home_resp = session.get(f"{host}/", timeout=5, verify=False)
            if home_resp.status_code != 200:
                continue

            parsed_home = urlparse(home_resp.url)
            effective_host = f"{parsed_home.scheme}://{parsed_home.netloc}" if parsed_home.netloc else host.rstrip("/")
            _set_english_cookie(session, effective_host)

            session.headers.update({
                "Accept": "*/*",
                "Referer": f"{effective_host}/",
                "Sec-Fetch-Dest": "script",
                "Sec-Fetch-Mode": "no-cors",
                "Sec-Fetch-Site": "same-origin",
            })

            combined = []
            for ep in endpoints:
                url = f"{effective_host}{ep}"
                try:
                    resp = session.get(
                        url,
                        params={"_": int(time.time() * 1000)},
                        timeout=6,
                        verify=False,
                    )
                    if resp.status_code == 200 and ("A[" in resp.text or "var A" in resp.text):
                        combined.append(resp.text)
                except Exception as exc:
                    LOGGER.debug("Error fetching %s: %s", url, exc)
                    continue

            if combined:
                odds: Dict[str, Dict[str, str]] = {}
                xml_headers = {"Accept": "*/*", "Referer": f"{effective_host}/"}
                # Cobertura de All: casas secundarias primero, luego SBOBet, Crown y Bet365 para que prevalezcan.
                for cid in ("24", "14", "42", "31", "3", "8"):
                    try:
                        odds_resp = session.get(
                            f"{effective_host}/gf/data/odds/en/goal{cid}.xml",
                            params={"_": int(time.time() * 1000)},
                            timeout=6,
                            verify=False,
                            headers=xml_headers,
                        )
                        if odds_resp.status_code != 200 or not odds_resp.text:
                            continue
                        for match_id, market in _parse_finished_odds_xml(odds_resp.text).items():
                            current = odds.setdefault(match_id, {})
                            if market.get("handicap") not in (None, ""):
                                current["handicap"] = market["handicap"]
                            if market.get("goal_line") not in (None, ""):
                                current["goal_line"] = market["goal_line"]
                    except Exception as exc:
                        LOGGER.debug("Error fetching goal%s.xml on %s: %s", cid, effective_host, exc)

                text_result = "\n".join(combined)
                if _has_thai_script(text_result):
                    LOGGER.warning("Se descarta feed bf_en-idn en tailandés de %s; probando siguiente host en inglés.", effective_host)
                    continue
                return (text_result, odds) if return_odds else text_result

            # Fallback a bf_en.js si los anteriores fallaron
            for ep in ["/gf/data/bf_en.js", "/gf/data/bf_change_en.js"]:
                url = f"{effective_host}{ep}"
                try:
                    resp = session.get(
                        url,
                        params={"_": int(time.time() * 1000)},
                        timeout=6,
                        verify=False,
                    )
                    if resp.status_code == 200 and ("A[" in resp.text or "var A" in resp.text):
                        if _has_thai_script(resp.text):
                            LOGGER.warning("Se descarta fallback %s en tailandés de %s.", ep, effective_host)
                            continue
                        return (resp.text, {}) if return_odds else resp.text
                except Exception:
                    continue
        except Exception as exc:
            LOGGER.debug("Error during handshake on %s: %s", host, exc)
            continue

    LOGGER.warning("Ningún host de NowGoal devolvió un feed principal limpio en inglés.")
    return (None, {}) if return_odds else None


def _parse_finished_odds_xml(content: str) -> Dict[str, Dict[str, str]]:
    """Convierte un XML ``goal*.xml`` en un mapa match_id -> líneas AH/O-U."""
    odds: Dict[str, Dict[str, str]] = {}
    if not content:
        return odds
    try:
        root = ET.fromstring(content)
    except ET.ParseError:
        return odds

    for node in root.findall(".//m"):
        parts = [part.strip() for part in (node.text or "").split(",")]
        if len(parts) < 11 or not parts[0]:
            continue
        odds[parts[0]] = {"handicap": parts[2], "goal_line": parts[10]}
    return odds


def fetch_finished_data_raw() -> Tuple[Optional[str], Dict[str, Dict[str, str]]]:
    """Descarga la lista completa de /football/results unificando principales y secundarias con cuotas."""
    session = get_requests_session()
    bf_endpoints = (
        "/gf/data/finish/bf_en-idn.js",
        "/gf/data/finish/bf_en-idn1.js",
    )
    for host in NOWGOAL_BASE_HOSTS:
        results_url = f"{host}{NOWGOAL_RESULTS_PATH}"
        try:
            _set_english_cookie(session, host)
            page_resp = session.get(results_url, timeout=8, verify=False)
            if page_resp.status_code != 200:
                continue

            parsed_results = urlparse(page_resp.url)
            effective_host = f"{parsed_results.scheme}://{parsed_results.netloc}" if parsed_results.netloc else host.rstrip("/")
            _set_english_cookie(session, effective_host)

            headers = {
                "Accept": "*/*",
                "Referer": page_resp.url,
                "Sec-Fetch-Dest": "script",
                "Sec-Fetch-Mode": "no-cors",
                "Sec-Fetch-Site": "same-origin",
            }
            combined_texts = []
            for endpoint in bf_endpoints:
                try:
                    bf_resp = session.get(
                        f"{effective_host}{endpoint}",
                        params={"_": int(time.time() * 1000)},
                        timeout=5,
                        verify=False,
                        headers=headers,
                    )
                    if bf_resp.status_code == 200 and "A[" in bf_resp.text:
                        combined_texts.append(bf_resp.text)
                except Exception as exc:
                    LOGGER.debug("Error fetching finished endpoint %s on %s: %s", endpoint, effective_host, exc)

            if combined_texts:
                odds: Dict[str, Dict[str, str]] = {}
                for cid in ("24", "14", "42", "31", "3", "8"):
                    try:
                        odds_resp = session.get(
                            f"{effective_host}/gf/data/finish/goal{cid}.xml",
                            params={"_": int(time.time() * 1000)},
                            timeout=5,
                            verify=False,
                            headers=headers,
                        )
                        if odds_resp.status_code != 200 or not odds_resp.text:
                            continue
                        for match_id, market in _parse_finished_odds_xml(odds_resp.text).items():
                            current = odds.setdefault(match_id, {})
                            if market.get("handicap") not in (None, ""):
                                current["handicap"] = market["handicap"]
                            if market.get("goal_line") not in (None, ""):
                                current["goal_line"] = market["goal_line"]
                    except Exception as exc:
                        LOGGER.debug("Error fetching finish goal%s.xml on %s: %s", cid, effective_host, exc)
                text_result = "\n".join(combined_texts)
                if _has_thai_script(text_result):
                    LOGGER.warning("Se descarta feed finish/bf_en-idn en tailandés de %s; probando siguiente host en inglés.", effective_host)
                    continue
                return text_result, odds
        except Exception as exc:
            LOGGER.debug("Error during results handshake on %s: %s", host, exc)
    LOGGER.warning("Ningún host de NowGoal devolvió un feed de terminados limpio en inglés.")
    return None, {}


def parse_matches_from_bf_content(
    content: str,
    status_filter: str = "all",
    handicap_filter: Optional[str] = None,
    goal_line_filter: Optional[str] = None,
    odds_by_match: Optional[Dict[str, Dict[str, str]]] = None,
    require_handicap: bool = True,
    require_goal_line: bool = False,
) -> List[Dict[str, Any]]:
    """Parsea el contenido de bf_en-idn.js y devuelve una lista de diccionarios normalizados."""
    if not content:
        return []

    leagues_map: Dict[str, str] = {}
    leagues_id_map: Dict[str, str] = {}
    league_pattern = re.compile(r"B\[(\d+)\]=\[(.*?)\];")
    for match in league_pattern.finditer(content):
        b_idx = str(match.group(1))
        row = _sanitize_js_row(match.group(2))
        if row and len(row) >= 2:
            lid = str(row[0])
            lname = str((row[2] if len(row) > 2 and row[2] else row[1]) or "")
            if lname:
                leagues_map[b_idx] = lname
                leagues_map[lid] = lname
                leagues_id_map[b_idx] = lid

    match_pattern = re.compile(r"A\[\d+\]=\[(.*?)\];")
    matches: List[Dict[str, Any]] = []
    seen_ids = set()
    now_spain = dt.datetime.now(SPAIN_TZ)

    for match in match_pattern.finditer(content):
        row = _sanitize_js_row(match.group(1))
        if not row or len(row) < 7:
            continue

        match_id = str(row[0])
        if not match_id or match_id in seen_ids:
            continue
        seen_ids.add(match_id)

        raw_lid = str(row[1]) if len(row) > 1 and row[1] is not None else ""
        league_id = leagues_id_map.get(raw_lid, raw_lid)
        league_name = leagues_map.get(raw_lid) or leagues_map.get(league_id) or (
            str(row[2]) if len(row) > 2 and row[2] and not str(row[2]).strip().isdigit() else "Unknown League"
        )

        home_team = _clean_team_name(row[4] if len(row) > 4 else None, "Local")
        away_team = _clean_team_name(row[5] if len(row) > 5 else None, "Visitante")

        if REGIONAL and any(_has_thai_script(val) for val in (home_team, away_team, league_name)):
            if _has_thai_script(home_team):
                translated_home = teams.get(str(row[2]))
                home_team = translated_home if (translated_home and not _has_thai_script(translated_home)) else _normalize_thai_markers(home_team)
            if _has_thai_script(away_team):
                translated_away = teams.get(str(row[3]))
                away_team = translated_away if (translated_away and not _has_thai_script(translated_away)) else _normalize_thai_markers(away_team)
            if _has_thai_script(league_name):
                translated_league = leagues.get(league_id)
                league_name = translated_league if (translated_league and not _has_thai_script(translated_league)) else _normalize_thai_markers(league_name)

        try:
            status_val = int(row[8]) if len(row) > 8 and row[8] is not None else 0
        except (ValueError, TypeError):
            status_val = 0

        # El feed marca cancelados y aplazados con estado negativo aunque su
        # fecha siga en el futuro. No son partidos programados ni finalizados.
        if status_val in (-10, -11, -14):
            continue

        home_score = str(row[9]) if len(row) > 9 and row[9] is not None else ""
        away_score = str(row[10]) if len(row) > 10 and row[10] is not None else ""

        if status_val == 0:
            score_str = None
        else:
            score_str = f"{home_score}-{away_score}" if (home_score != "" and away_score != "") else "-:-"

        match_dt = _parse_nowgoal_date_to_spain(row[6] if len(row) > 6 else None)
        if not match_dt:
            continue

        time_str = match_dt.strftime("%H:%M")
        date_str = match_dt.strftime("%m/%d/%Y")
        start_time_iso = match_dt.isoformat()

        # La columna 23 es country_id/region_id, nunca O/U. Las cuotas del XML
        # prevalecen porque son las mismas que se ven en la tabla All.
        ah_val = parse_handicap_numeric(row[21]) if len(row) > 21 else None
        ou_val = parse_goal_line_numeric(row[25]) if len(row) > 25 else None
        market = (odds_by_match or {}).get(match_id, {})
        xml_ah = parse_handicap_numeric(market.get("handicap"))
        xml_ou = parse_goal_line_numeric(market.get("goal_line"))
        if xml_ah is not None:
            ah_val = xml_ah
        if xml_ou is not None:
            ou_val = xml_ou

        ah_str = f"{ah_val:.2f}".rstrip("0").rstrip(".") if ah_val is not None else "N/A"
        ou_str = f"{ou_val:.2f}".rstrip("0").rstrip(".") if ou_val is not None else "N/A"
        if ah_str == "-0":
            ah_str = "0"

        # Descarte estricto: Todo partido sin línea de hándicap válida queda excluido
        if require_handicap and ah_val is None:
            continue
        if require_goal_line and ou_val is None:
            continue

        if status_filter == "finished" and odds_by_match is not None:
            # En el feed /finish: -1=FT; -10=cancelado, -11=pendiente y -14=aplazado.
            is_finished = status_val == -1
        else:
            is_finished = status_val in (-1, 13, 14, 15) or (
                score_str is not None
                and score_str != "-:-"
                and home_score != ""
                and away_score != ""
                and match_dt <= now_spain
            )
        is_upcoming = status_val == 0 or (status_val not in (-1, 13, 14, 15) and match_dt > now_spain)
        is_live = status_val > 0 and status_val not in (-1, 13, 14, 15)

        if status_filter == "upcoming" and not is_upcoming:
            continue
        if status_filter == "finished" and not is_finished:
            continue
        if status_filter == "live" and not is_live:
            continue

        if handicap_filter:
            try:
                ah_float = float(ah_str)
                target_ah = float(handicap_filter)
                if abs(ah_float - target_ah) > 0.05:
                    continue
            except Exception:
                pass

        if goal_line_filter:
            try:
                ou_float = float(ou_str)
                target_ou = float(goal_line_filter)
                if abs(ou_float - target_ou) > 0.05:
                    continue
            except Exception:
                pass

        match_dict = {
            "id": match_id,
            "match_id": match_id,
            "home_team": home_team,
            "away_team": away_team,
            "home_name": home_team,
            "away_name": away_team,
            "league": league_name,
            "league_name": league_name,
            "league_id": league_id,
            "time": time_str,
            "date": date_str,
            "match_date": date_str,
            "start_time": start_time_iso,
            "handicap": ah_str,
            "goal_line": ou_str,
            "score": score_str,
            "final_score": score_str if is_finished else None,
            "status": status_val,
            "main_match_odds": {
                "ah_linea": ah_str,
                "goals_linea": ou_str,
            },
            "specialist_picks": [],
        }
        matches.append(match_dict)

    if status_filter == "finished":
        matches.sort(key=lambda m: m.get("start_time") or "", reverse=True)
    else:
        matches.sort(key=lambda m: m.get("start_time") or "")

    return matches


def fetch_matches_with_playwright(status_filter: str = "all") -> List[Dict[str, Any]]:
    """Extrae partidos y cuotas evaluando los arrays JS de memoria mediante Chromium (Playwright) como fallback."""
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        LOGGER.warning("Playwright no está instalado.")
        return []

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(
                locale="en-US",
                extra_http_headers={"Accept-Language": "en-US,en;q=0.9"},
            )
            context.add_cookies([
                {"name": "localUICulture", "value": "1", "url": h}
                for h in NOWGOAL_BASE_HOSTS
            ])
            page = context.new_page()
            raw_data = {}
            try:
                for base_host in NOWGOAL_BASE_HOSTS:
                    try:
                        page.goto(f"{base_host}/", wait_until="domcontentloaded", timeout=25000)
                        page.wait_for_timeout(4000)

                        candidate_data = page.evaluate("""() => {
                            const matches = [];
                            const leagues = {};
                            if (typeof B !== 'undefined' && Array.isArray(B)) {
                                for (let i = 0; i < B.length; i++) {
                                    const row = B[i];
                                    if (row && row.length >= 2) {
                                        const name = String(row[2] || row[1] || '');
                                        leagues[String(i)] = name;
                                        leagues[String(row[0])] = name;
                                    }
                                }
                            }
                            if (typeof A !== 'undefined' && Array.isArray(A)) {
                                for (let i = 0; i < A.length; i++) {
                                    const row = A[i];
                                    if (row && row.length >= 7) {
                                        matches.push(row);
                                    }
                                }
                            }
                            const odds = {};
                            for (const tr of document.querySelectorAll('tr[id^="tr1_"]')) {
                                const id = tr.id.replace('tr1_', '');
                                const values = (tr.getAttribute('odds') || '').split(',');
                                if (values.length > 10) {
                                    odds[id] = { handicap: values[2], goal_line: values[10] };
                                }
                            }
                            return { matches, leagues, odds };
                        }""")
                        if candidate_data.get("matches"):
                            sample_text = " ".join(
                                str(item)
                                for row in candidate_data["matches"][:25]
                                for item in (row[4] if len(row) > 4 else "", row[5] if len(row) > 5 else "")
                            ) + " " + " ".join(str(v) for v in list(candidate_data.get("leagues", {}).values())[:25])
                            if _has_thai_script(sample_text):
                                LOGGER.warning("Playwright en %s devolvió nombres en tailandés; probando siguiente host.", base_host)
                                continue
                            raw_data = candidate_data
                            break
                    except Exception as nav_err:
                        LOGGER.warning("Fallo en Playwright para %s: %s", base_host, nav_err)
                        continue
            finally:
                context.close()
                browser.close()

        raw_matches = raw_data.get("matches", [])
        leagues_map = raw_data.get("leagues", {})
        odds_by_match = raw_data.get("odds", {})
        now_spain = dt.datetime.now(SPAIN_TZ)
        parsed_matches: List[Dict[str, Any]] = []
        seen_ids = set()

        for row in raw_matches:
            match_id = str(row[0])
            if not match_id or match_id in seen_ids:
                continue
            seen_ids.add(match_id)

            league_id = str(row[1]) if len(row) > 1 and row[1] is not None else ""
            league_name = leagues_map.get(league_id) or (str(row[2]) if len(row) > 2 and row[2] else "Unknown League")
            home_team = str(row[4]) if len(row) > 4 and row[4] is not None else "Local"
            away_team = str(row[5]) if len(row) > 5 and row[5] is not None else "Visitante"

            try:
                status_val = int(row[8]) if len(row) > 8 and row[8] is not None else 0
            except Exception:
                status_val = 0
            if status_val in (-10, -11, -14):
                continue

            home_score = str(row[9]) if len(row) > 9 and row[9] is not None else ""
            away_score = str(row[10]) if len(row) > 10 and row[10] is not None else ""

            if status_val == 0:
                score_str = None
            else:
                score_str = f"{home_score}-{away_score}" if (home_score != "" and away_score != "") else "-:-"

            match_dt = _parse_nowgoal_date_to_spain(row[6] if len(row) > 6 else None) or now_spain
            time_str = match_dt.strftime("%H:%M")
            date_str = match_dt.strftime("%m/%d/%Y")
            start_time_iso = match_dt.isoformat()

            row_odds = odds_by_match.get(match_id, {})
            ah_raw = row_odds.get("handicap")
            ou_raw = row_odds.get("goal_line")
            if not _is_valid_numeric_handicap(ah_raw):
                ah_raw = row[21] if len(row) > 21 and _is_valid_numeric_handicap(row[21]) else None
            if not _is_valid_numeric_goal_line(ou_raw):
                ou_raw = row[25] if len(row) > 25 and _is_valid_numeric_goal_line(row[25]) else None
            ah_str = str(ah_raw) if ah_raw is not None and str(ah_raw) != "" else "N/A"
            ou_str = str(ou_raw) if ou_raw is not None and str(ou_raw) != "" else "N/A"

            is_finished = status_val in (-1, 13, 14, 15) or (score_str is not None and score_str != "-:-" and home_score != "" and away_score != "" and match_dt <= now_spain)
            is_upcoming = status_val == 0 or (status_val not in (-1, 13, 14, 15) and match_dt > now_spain)
            is_live = status_val > 0 and status_val not in (-1, 13, 14, 15)

            if status_filter == "upcoming" and not is_upcoming:
                continue
            if status_filter == "finished" and not is_finished:
                continue
            if status_filter == "live" and not is_live:
                continue

            parsed_matches.append({
                "id": match_id,
                "match_id": match_id,
                "home_team": home_team,
                "away_team": away_team,
                "home_name": home_team,
                "away_name": away_team,
                "league": league_name,
                "league_name": league_name,
                "league_id": league_id,
                "date": date_str,
                "match_date": date_str,
                "time": time_str,
                "start_time": start_time_iso,
                "handicap": ah_str,
                "goal_line": ou_str,
                "score": score_str,
                "final_score": score_str if is_finished else None,
                "status": status_val,
                "main_match_odds": {
                    "ah_linea": ah_str,
                    "goals_linea": ou_str,
                },
                "specialist_picks": [],
            })

        if status_filter == "finished":
            parsed_matches.sort(key=lambda m: m.get("start_time") or "", reverse=True)
        else:
            parsed_matches.sort(key=lambda m: m.get("start_time") or "")

        return parsed_matches
    except Exception as exc:
        LOGGER.error("Error en extracción con Playwright: %s", exc)
        return []


def fetch_finished_matches_with_playwright() -> List[Dict[str, Any]]:
    """Fallback que lee exclusivamente las filas FT de /football/results."""
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        LOGGER.warning("Playwright no está instalado.")
        return []

    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            context = browser.new_context(
                locale="en-US",
                extra_http_headers={"Accept-Language": "en-US,en;q=0.9"},
            )
            context.add_cookies([
                {"name": "localUICulture", "value": "1", "url": h}
                for h in NOWGOAL_BASE_HOSTS
            ])
            page = context.new_page()
            rows = []
            try:
                for base_host in NOWGOAL_BASE_HOSTS:
                    try:
                        page.goto(
                            f"{base_host}{NOWGOAL_RESULTS_PATH}",
                            wait_until="domcontentloaded",
                            timeout=25000,
                        )
                        page.wait_for_selector('tr[id^="tr1_"]', timeout=15000)
                        candidate_rows = page.evaluate(r"""() => Array.from(document.querySelectorAll('tr[id^="tr1_"]')).map(tr => {
                            const id = tr.id.replace('tr1_', '');
                            const odds = (tr.getAttribute('odds') || '').split(',');
                            const status = (tr.querySelector(`#time_${id}`)?.textContent || '').trim();
                            const meta = (tr.querySelector('.toolimg')?.getAttribute('data-match') || '').split(',');
                            return {
                                id,
                                home_team: (tr.querySelector(`#team1_${id}`)?.textContent || '').trim(),
                                away_team: (tr.querySelector(`#team2_${id}`)?.textContent || '').trim(),
                                league: meta.slice(2).join(',').trim(),
                                date_raw: tr.querySelector(`#mt_${id}`)?.getAttribute('data-t') || '',
                                status,
                                score: (tr.querySelector('.f-b b')?.textContent || '').replace(/\s+/g, ''),
                                handicap: odds.length > 2 ? odds[2] : '',
                                goal_line: odds.length > 10 ? odds[10] : ''
                            };
                        }).filter(row => row.id && /^(FT|AET|Pen)/i.test(row.status))""")
                        if candidate_rows:
                            sample_text = " ".join(
                                f"{item.get('home_team', '')} {item.get('away_team', '')} {item.get('league', '')}"
                                for item in candidate_rows[:25]
                            )
                            if _has_thai_script(sample_text):
                                LOGGER.warning("Playwright resultados en %s devolvió tailandés; probando siguiente host.", base_host)
                                continue
                            rows = candidate_rows
                            break
                    except Exception as nav_err:
                        LOGGER.warning("Fallo en Playwright resultados para %s: %s", base_host, nav_err)
                        continue
            finally:
                context.close()
                browser.close()

        parsed = []
        for item in rows:
            match_dt = _parse_nowgoal_date_to_spain(item.get("date_raw"))
            if match_dt is None:
                continue
            score = item.get("score") or "-:-"
            handicap = str(item.get("handicap") or "N/A")
            goal_line = str(item.get("goal_line") or "N/A")
            parsed.append({
                "id": str(item["id"]),
                "match_id": str(item["id"]),
                "home_team": item.get("home_team") or "Local",
                "away_team": item.get("away_team") or "Visitante",
                "home_name": item.get("home_team") or "Local",
                "away_name": item.get("away_team") or "Visitante",
                "league": item.get("league") or "Unknown League",
                "league_name": item.get("league") or "Unknown League",
                "date": match_dt.strftime("%m/%d/%Y"),
                "match_date": match_dt.strftime("%m/%d/%Y"),
                "time": match_dt.strftime("%H:%M"),
                "start_time": match_dt.isoformat(),
                "handicap": handicap,
                "goal_line": goal_line,
                "score": score,
                "final_score": score,
                "status": -1,
                "main_match_odds": {"ah_linea": handicap, "goals_linea": goal_line},
                "specialist_picks": [],
            })
        parsed.sort(key=lambda match: match.get("start_time") or "", reverse=True)
        return parsed
    except Exception as exc:
        LOGGER.error("Error leyendo la página de resultados con Playwright: %s", exc)
        return []


def _fetch_english_names_from_live_life(finished: bool = False) -> Tuple[Dict[str, Dict[str, str]], Dict[str, str]]:
    """Doble validación: obtiene nombres oficiales en inglés desde live.nowgoal.life."""
    by_match: Dict[str, Dict[str, str]] = {}
    leagues_map: Dict[str, str] = {}
    endpoints = (
        ("/gf/data/finish/bf_en-idn.js", "/gf/data/finish/bf_en-idn1.js")
        if finished
        else ("/gf/data/bf_en-idn.js", "/gf/data/bf_en-idn1.js")
    )
    try:
        session = get_requests_session()
        _set_english_cookie(session, VALIDATION_ENGLISH_HOST)
        referer_path = NOWGOAL_RESULTS_PATH if finished else "/"
        session.get(f"{VALIDATION_ENGLISH_HOST}{referer_path}", timeout=6, verify=False)
        headers = {
            "Accept": "*/*",
            "Referer": f"{VALIDATION_ENGLISH_HOST}{referer_path}",
            "Sec-Fetch-Dest": "script",
            "Sec-Fetch-Mode": "no-cors",
            "Sec-Fetch-Site": "same-origin",
        }
        chunks: List[str] = []
        for ep in endpoints:
            try:
                resp = session.get(
                    f"{VALIDATION_ENGLISH_HOST}{ep}",
                    params={"_": int(time.time() * 1000)},
                    timeout=6,
                    verify=False,
                    headers=headers,
                )
                if resp.status_code == 200 and ("A[" in resp.text or "var A" in resp.text):
                    chunks.append(resp.text)
            except Exception:
                continue
        if not chunks:
            return by_match, leagues_map
        content = "\n".join(chunks)
        leagues_id_map: Dict[str, str] = {}
        for m in re.finditer(r"B\[(\d+)\]=\[(.*?)\];", content):
            b_idx = str(m.group(1))
            row = _sanitize_js_row(m.group(2))
            if row and len(row) >= 2:
                lid = str(row[0])
                lname = str((row[2] if len(row) > 2 and row[2] else row[1]) or "").strip()
                if lname and not _has_thai_script(lname):
                    leagues_map[b_idx] = lname
                    leagues_map[lid] = lname
                    leagues_id_map[b_idx] = lid
        for m in re.finditer(r"A\[\d+\]=\[(.*?)\];", content):
            row = _sanitize_js_row(m.group(1))
            if not row or len(row) < 6:
                continue
            mid = str(row[0]).strip()
            if not mid:
                continue
            raw_lid = str(row[1]) if len(row) > 1 and row[1] is not None else ""
            league_id = leagues_id_map.get(raw_lid, raw_lid)
            lname = leagues_map.get(raw_lid) or leagues_map.get(league_id) or ""
            ht = _clean_team_name(row[4] if len(row) > 4 else None, "")
            at = _clean_team_name(row[5] if len(row) > 5 else None, "")
            entry: Dict[str, str] = {}
            if ht and not _has_thai_script(ht):
                entry["home_team"] = ht
            if at and not _has_thai_script(at):
                entry["away_team"] = at
            if lname and not _has_thai_script(lname):
                entry["league"] = lname
            if entry:
                by_match[mid] = entry
    except Exception as exc:
        LOGGER.debug("Error en doble validación con %s: %s", VALIDATION_ENGLISH_HOST, exc)
    return by_match, leagues_map


def _validate_match_names_with_live_life(matches: List[Dict[str, Any]], finished: bool = False) -> List[Dict[str, Any]]:
    """Si algún partido quedó con texto en tailandés, lo repara usando live.nowgoal.life."""
    if not matches:
        return matches
    needs_validation = any(
        _has_thai_script(m.get("home_team"))
        or _has_thai_script(m.get("away_team"))
        or _has_thai_script(m.get("league"))
        or (m.get("league") in (None, "", "Unknown League"))
        for m in matches
    )
    if not needs_validation:
        return matches

    by_match, leagues_map = _fetch_english_names_from_live_life(finished=finished)
    if not by_match and not leagues_map:
        return matches

    for m in matches:
        mid = str(m.get("match_id") or m.get("id") or "").strip()
        ref = by_match.get(mid) or {}
        if (_has_thai_script(m.get("home_team")) or not m.get("home_team")) and ref.get("home_team"):
            m["home_team"] = ref["home_team"]
            m["home_name"] = ref["home_team"]
        if (_has_thai_script(m.get("away_team")) or not m.get("away_team")) and ref.get("away_team"):
            m["away_team"] = ref["away_team"]
            m["away_name"] = ref["away_team"]
        lid = str(m.get("league_id") or "").strip()
        clean_league = ref.get("league") or (leagues_map.get(lid) if lid else None)
        if (_has_thai_script(m.get("league")) or m.get("league") in (None, "", "Unknown League")) and clean_league:
            m["league"] = clean_league
            m["league_name"] = clean_league
    return matches


def fetch_main_page_matches_direct(
    status_filter: str = "upcoming",
    limit: Optional[int] = None,
    offset: int = 0,
    handicap_filter: Optional[str] = None,
    goal_line_filter: Optional[str] = None,
    require_handicap: bool = True,
    require_goal_line: bool = True,
) -> List[Dict[str, Any]]:
    """Descarga de forma ultrarrápida los partidos (HTTP directo con fallback a Playwright)."""
    # 1. Intentar vía HTTP directo (50-100ms)
    odds_by_match: Dict[str, Dict[str, str]] = {}
    if status_filter == "finished":
        content, odds_by_match = fetch_finished_data_raw()
    else:
        content, odds_by_match = fetch_bf_data_raw(return_odds=True)
    matches: List[Dict[str, Any]] = []
    if content:
        matches = parse_matches_from_bf_content(
            content,
            status_filter=status_filter,
            handicap_filter=handicap_filter,
            goal_line_filter=goal_line_filter,
            odds_by_match=odds_by_match,
            require_handicap=require_handicap,
            require_goal_line=require_goal_line,
        )

    # 2. Fallback a Playwright si HTTP directo falló o no devolvió partidos
    if not matches:
        matches = (
            fetch_finished_matches_with_playwright()
            if status_filter == "finished"
            else fetch_matches_with_playwright(status_filter=status_filter)
        )
        if require_handicap:
            matches = [m for m in matches if _is_valid_numeric_handicap(m.get("handicap"))]
        if require_goal_line:
            matches = [m for m in matches if _is_valid_numeric_goal_line(m.get("goal_line"))]
        if handicap_filter:
            try:
                target_ah = float(handicap_filter)
                matches = [m for m in matches if abs(float(m.get("handicap", 999)) - target_ah) < 0.05]
            except Exception:
                pass
        if goal_line_filter:
            try:
                target_ou = float(goal_line_filter)
                matches = [m for m in matches if abs(float(m.get("goal_line", 999)) - target_ou) < 0.05]
            except Exception:
                pass

    matches = _validate_match_names_with_live_life(matches, finished=(status_filter == "finished"))

    if offset > 0:
        matches = matches[offset:]
    if limit is not None and limit > 0:
        matches = matches[:limit]

    return matches


def fetch_main_page() -> str:
    """Función de compatibilidad que devuelve el contenido crudo de datos NowGoal."""
    content = fetch_bf_data_raw()
    return content or ""
