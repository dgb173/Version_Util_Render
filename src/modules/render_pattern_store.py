"""Gestor ligero de índices SQLite para Patrón 2.0 y Patrón 3.0 en Render.

Descarga bajo demanda (o en buildCommand) los índices `.sqlite.gz` desde Google Drive
en modo streaming (< 2 MB pico de RAM) y los descomprime a disco para consultas
de solo lectura sin cargar los 46.000+ partidos completos en memoria.
"""
from __future__ import annotations

import gzip
import os
import re
import shutil
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Dict, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# IDs públicos de solo lectura en Google Drive (se sobreescriben con env vars si existen)
DEFAULT_EXPLORER_CARDS_GDRIVE_ID = "1jLazF1pQhji9h8kXIpKpFEGKik5F3JsE"
DEFAULT_PV3_INDEX_GDRIVE_ID = "1qiiUN8MP-qDAE2g7Qw6zgdo_TDfAkUxV"

_PRIMARY_DIR = PROJECT_ROOT / "data" / ".precacheo_fast"
_FALLBACK_DIR = Path(tempfile.gettempdir()) / "nowgoal_patterns"

_CHUNK_BYTES = 256 * 1024
_MIN_SQLITE_BYTES = 100 * 1024
_FAIL_COOLDOWN_SECONDS = 60.0
_HTTP_TIMEOUT_SECONDS = 120.0
_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

_LOCK_CARDS = threading.Lock()
_LOCK_PV3 = threading.Lock()
_LAST_FAIL_TS: Dict[str, float] = {}


def _is_render_env() -> bool:
    return bool(os.getenv("RENDER")) or os.getenv("PREFETCH_RENDER_PATTERNS", "").strip().lower() in ("1", "true", "yes")


def _resolve_storage_dir() -> Path:
    for candidate in (_PRIMARY_DIR, _FALLBACK_DIR):
        try:
            candidate.mkdir(parents=True, exist_ok=True)
            probe = candidate / ".rw_probe"
            probe.write_bytes(b"ok")
            probe.unlink(missing_ok=True)
            return candidate
        except OSError:
            continue
    return _FALLBACK_DIR


def _is_valid_sqlite_file(path: Path) -> bool:
    try:
        if not path.is_file() or path.stat().st_size < _MIN_SQLITE_BYTES:
            return False
        with path.open("rb") as fh:
            return fh.read(16) == b"SQLite format 3\x00"
    except OSError:
        return False


def _download_url_to_gzip(url: str, gz_tmp: Path) -> bool:
    req = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    with urllib.request.urlopen(req, timeout=_HTTP_TIMEOUT_SECONDS) as resp:
        with gz_tmp.open("wb") as out_fh:
            first_chunk = resp.read(_CHUNK_BYTES)
            if not first_chunk:
                return False
            if first_chunk[:2] != b"\x1f\x8b":
                # Si Drive devolvió página HTML de confirmación (virus scan warning), extraer token/action si existe
                html_head = first_chunk.decode("utf-8", errors="ignore")
                m_uuid = re.search(r'name=["\']uuid["\'][^>]*value=["\']([^"\']+)["\']', html_head)
                m_confirm = re.search(r'confirm=([0-9A-Za-z_\-]+)', html_head)
                if m_uuid and "export=download" in url:
                    sep = "&" if "?" in url else "?"
                    retry_url = f"{url}{sep}confirm=t&uuid={m_uuid.group(1)}"
                    if retry_url != url:
                        return _download_url_to_gzip(retry_url, gz_tmp)
                if m_confirm and f"confirm={m_confirm.group(1)}" not in url:
                    sep = "&" if "?" in url else "?"
                    return _download_url_to_gzip(f"{url}{sep}confirm={m_confirm.group(1)}", gz_tmp)
                return False
            out_fh.write(first_chunk)
            while True:
                chunk = resp.read(_CHUNK_BYTES)
                if not chunk:
                    break
                out_fh.write(chunk)
    return True


def _download_gdrive_gzip_to_sqlite(file_id: str, target_path: Path) -> Optional[Path]:
    clean_id = str(file_id or "").strip()
    if not clean_id:
        return None

    target_path.parent.mkdir(parents=True, exist_ok=True)
    gz_tmp = target_path.with_suffix(".gz.tmp")
    sq_tmp = target_path.with_suffix(".sqlite.tmp")

    urls = (
        f"https://drive.usercontent.google.com/download?id={clean_id}&export=download&confirm=t",
        f"https://drive.google.com/uc?export=download&id={clean_id}&confirm=t",
    )

    try:
        downloaded = False
        for url in urls:
            try:
                if gz_tmp.exists():
                    gz_tmp.unlink(missing_ok=True)
                if _download_url_to_gzip(url, gz_tmp):
                    downloaded = True
                    break
            except (urllib.error.URLError, OSError, ValueError):
                continue

        if not downloaded or not gz_tmp.exists():
            return None

        with gzip.open(gz_tmp, "rb") as gz_in, sq_tmp.open("wb") as sq_out:
            shutil.copyfileobj(gz_in, sq_out, length=_CHUNK_BYTES)

        if not _is_valid_sqlite_file(sq_tmp):
            return None

        os.replace(sq_tmp, target_path)
        return target_path
    except Exception:
        return None
    finally:
        for tmp_p in (gz_tmp, sq_tmp):
            if tmp_p.exists():
                try:
                    tmp_p.unlink(missing_ok=True)
                except OSError:
                    pass


def _ensure_db_file(
    key: str,
    filename: str,
    file_id: str,
    lock: threading.Lock,
    force_download: bool = False,
) -> Optional[Path]:
    storage_dir = _resolve_storage_dir()
    target_path = storage_dir / filename
    if not force_download and _is_valid_sqlite_file(target_path):
        return target_path

    clean_id = str(file_id or "").strip()
    if not clean_id:
        return None

    with lock:
        if not force_download and _is_valid_sqlite_file(target_path):
            return target_path
        now = time.monotonic()
        last_fail = _LAST_FAIL_TS.get(key, 0.0)
        if not force_download and (now - last_fail) < _FAIL_COOLDOWN_SECONDS:
            return None

        res = _download_gdrive_gzip_to_sqlite(clean_id, target_path)
        if res is None:
            _LAST_FAIL_TS[key] = time.monotonic()
            return None
        _LAST_FAIL_TS.pop(key, None)
        return res


def ensure_explorer_cards_db(force_download: bool = False) -> Optional[Path]:
    """Garantiza localmente el índice SQLite de Patrón 2.0 (`explorer_cards_render.sqlite`)."""
    file_id = os.getenv("RENDER_EXPLORER_CARDS_GDRIVE_ID", DEFAULT_EXPLORER_CARDS_GDRIVE_ID)
    return _ensure_db_file(
        key="explorer_cards",
        filename="explorer_cards_render.sqlite",
        file_id=file_id,
        lock=_LOCK_CARDS,
        force_download=force_download,
    )


def ensure_pv3_index_db(force_download: bool = False) -> Optional[Path]:
    """Garantiza localmente el índice SQLite de Patrón 3.0 (`pv3_index_v6.sqlite`)."""
    file_id = os.getenv("RENDER_PV3_INDEX_GDRIVE_ID", DEFAULT_PV3_INDEX_GDRIVE_ID)
    return _ensure_db_file(
        key="pv3_index_v6",
        filename="pv3_index_v6.sqlite",
        file_id=file_id,
        lock=_LOCK_PV3,
        force_download=force_download,
    )


def prefetch_render_pattern_dbs() -> Dict[str, Optional[str]]:
    """Pre-descarga ambos índices en el build/arranque de Render."""
    cards_p = ensure_explorer_cards_db()
    pv3_p = ensure_pv3_index_db()
    return {
        "explorer_cards": str(cards_p) if cards_p else None,
        "pv3_index_v6": str(pv3_p) if pv3_p else None,
    }
