"""Disk-backed historical archive for stateless deployments."""
import gzip
import json
import os
import re
import shutil
import sqlite3
import tempfile
import threading
import unicodedata
import zlib
from pathlib import Path
from .explorer_movement_index import bucket as movement_bucket, index_row

DATA = Path(__file__).resolve().parents[2] / 'data'
ARCHIVE_PATH = DATA / 'explorer_recent.json'
FULL_PATH = DATA / 'explorer_full.sqlite.gz'
MOVEMENT_INDEX_PATH = DATA / 'explorer_movement_index.json.gz'
_lock = threading.Lock()
_db_path = None
_rows = None
_movement_index_available = False
_team_history_index_ready = False
_team_history_index_lock = threading.Lock()


def _database():
    global _db_path, _movement_index_available
    if _db_path is not None:
        return _db_path
    if not FULL_PATH.exists():
        return None
    with _lock:
        if _db_path is not None:
            return _db_path
        fd, name = tempfile.mkstemp(prefix='explorer-history-', suffix='.sqlite')
        os.close(fd)
        try:
            with gzip.open(FULL_PATH, 'rb') as source, open(name, 'wb') as dest:
                shutil.copyfileobj(source, dest)
            with sqlite3.connect(name) as conn:
                if MOVEMENT_INDEX_PATH.exists():
                    conn.execute('CREATE TABLE IF NOT EXISTS movement_index (match_id TEXT PRIMARY KEY, stadium_start REAL, stadium_end REAL, general_start REAL, general_end REAL)')
                    with gzip.open(MOVEMENT_INDEX_PATH, 'rt', encoding='utf-8') as source:
                        conn.executemany('INSERT OR REPLACE INTO movement_index VALUES (?,?,?,?,?)',
                                         (json.loads(line) for line in source))
                    conn.execute('CREATE INDEX IF NOT EXISTS movement_stadium ON movement_index(stadium_start,stadium_end)')
                    conn.execute('CREATE INDEX IF NOT EXISTS movement_general ON movement_index(general_start,general_end)')
                    _movement_index_available = True
            if ARCHIVE_PATH.exists():
                with ARCHIVE_PATH.open(encoding='utf-8') as handle:
                    recent = json.load(handle)
                with sqlite3.connect(name) as conn:
                    for row in recent:
                        if not isinstance(row, dict) or not row.get('match_id'):
                            continue
                        raw = json.dumps(row, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
                        conn.execute('INSERT OR REPLACE INTO matches VALUES (?,?,?,?)', (
                            str(row['match_id']), row.get('_explorer_bucket'),
                            row.get('match_date') or row.get('date'), zlib.compress(raw)))
                        if _movement_index_available:
                            conn.execute('INSERT OR REPLACE INTO movement_index VALUES (?,?,?,?,?)', index_row(row))
            _db_path = name
        except Exception:
            os.unlink(name)
            raise
    return _db_path


def load_page(bucket=None, limit=150, offset=0, movement_filters=None):
    global _rows
    path = _database()
    start = max(0, int(offset or 0))
    count = max(1, int(limit or 150))
    if path:
        use_index = bool(movement_filters and _movement_index_available)
        query = 'SELECT m.payload FROM matches m'
        if use_index:
            query += ' JOIN movement_index i ON i.match_id = m.match_id'
        params = []
        clauses = []
        if bucket:
            clauses.append('m.bucket = ?')
            params.append(bucket)
        if use_index:
            for section in ('stadium', 'general'):
                for part in ('start', 'end'):
                    requested = movement_filters.get(f'h2h_{section}_{part}_ah') or []
                    if not isinstance(requested, list):
                        requested = [requested]
                    conditions = []
                    for value in requested:
                        number = movement_bucket(value)
                        column = f'i.{section}_{part}'
                        operator = '>=' if number >= 2.5 else '<=' if number <= -2.5 else '='
                        conditions.append(f'{column} {operator} ?')
                        params.append(number)
                    if conditions:
                        clauses.append('(' + ' OR '.join(conditions) + ')')
        if clauses:
            query += ' WHERE ' + ' AND '.join(clauses)
        query += ' ORDER BY m.match_date DESC, m.match_id DESC LIMIT ? OFFSET ?'
        params.extend([count, start])
        with sqlite3.connect(path) as conn:
            return [json.loads(zlib.decompress(row[0])) for row in conn.execute(query, params)]
    with _lock:
        if _rows is None:
            with ARCHIVE_PATH.open(encoding='utf-8') as handle:
                _rows = json.load(handle)
    candidates = [row for row in _rows if not bucket or row.get('_explorer_bucket') == bucket]
    return candidates[start:start + count]


def _team_key(value):
    text = unicodedata.normalize('NFKD', str(value or '').casefold())
    text = ''.join(char for char in text if not unicodedata.combining(char))
    return re.sub(r'[^a-z0-9]+', '', text)


def _ensure_team_history_index(conn):
    """Index archived finished matches by team once per unpacked archive."""
    global _team_history_index_ready
    if _team_history_index_ready:
        return
    with _team_history_index_lock:
        if _team_history_index_ready:
            return
        conn.execute(
            'CREATE TABLE IF NOT EXISTS team_history_index '
            '(team_key TEXT NOT NULL, match_date TEXT, match_id TEXT NOT NULL, '
            'team_name TEXT NOT NULL, role TEXT NOT NULL, PRIMARY KEY(team_key, match_id, role))'
        )
        conn.execute('CREATE INDEX IF NOT EXISTS team_history_recent ON team_history_index(team_key, match_date DESC)')
        if conn.execute('SELECT COUNT(*) FROM team_history_index').fetchone()[0] == 0:
            cursor = conn.execute('SELECT match_id, match_date, payload FROM matches')
            batch = []
            while True:
                rows = cursor.fetchmany(800)
                if not rows:
                    break
                for row in rows:
                    try:
                        payload = json.loads(zlib.decompress(row['payload']))
                    except Exception:
                        continue
                    match_id = str(row['match_id'] or payload.get('match_id') or '').strip()
                    date = str(payload.get('match_date') or payload.get('date') or row['match_date'] or '')[:10]
                    home = str(payload.get('home_team') or payload.get('home_name') or '').strip()
                    away = str(payload.get('away_team') or payload.get('away_name') or '').strip()
                    if not match_id:
                        continue
                    if home and _team_key(home):
                        batch.append((_team_key(home), date, match_id, home, 'home'))
                    if away and _team_key(away):
                        batch.append((_team_key(away), date, match_id, away, 'away'))
                if batch:
                    conn.executemany('INSERT OR IGNORE INTO team_history_index VALUES (?,?,?,?,?)', batch)
                    batch.clear()
            conn.commit()
        _team_history_index_ready = True


def load_team_recent_matches(team_name, before_date=None, limit=100):
    """Return recent finished archive rows for a team without contacting NowGoal."""
    key = _team_key(team_name)
    db_path = _database()
    if not key or not db_path:
        return []
    conn = sqlite3.connect(db_path, timeout=15.0)
    conn.row_factory = sqlite3.Row
    try:
        _ensure_team_history_index(conn)
        sql = (
            'SELECT m.payload FROM team_history_index i '
            'JOIN matches m ON m.match_id = i.match_id '
            'WHERE i.team_key = ?'
        )
        params = [key]
        cutoff = str(before_date or '')[:10]
        if re.fullmatch(r'\d{4}-\d{2}-\d{2}', cutoff):
            sql += ' AND i.match_date < ?'
            params.append(cutoff)
        sql += ' ORDER BY i.match_date DESC, i.match_id DESC LIMIT ?'
        params.append(max(1, min(int(limit or 100), 200)))
        result = []
        for row in conn.execute(sql, params):
            try:
                payload = json.loads(zlib.decompress(row['payload']))
            except Exception:
                continue
            odds = payload.get('main_match_odds') or {}
            score = str(payload.get('final_score') or payload.get('score') or '').replace('-', ':')
            ou_line = odds.get('goals_linea') or payload.get('goal_line')
            total = None
            try:
                left, right = (int(part) for part in score.split(':', 1))
                total = left + right
            except (TypeError, ValueError):
                pass
            ou_result = None
            try:
                line = float(str(ou_line).replace(',', '.'))
                if total is not None:
                    ou_result = 'OVER' if total > line else ('UNDER' if total < line else 'PUSH')
            except (TypeError, ValueError):
                pass
            result.append({
                'matchIndex': str(payload.get('match_id') or payload.get('id') or ''),
                'date': str(payload.get('match_date') or payload.get('date') or '')[:10],
                'home': payload.get('home_team') or payload.get('home_name') or '',
                'away': payload.get('away_team') or payload.get('away_name') or '',
                'score': score,
                'score_raw': score.replace(':', '-'),
                'ahLine': odds.get('ah_linea') or payload.get('handicap') or '-',
                'ouLine': ou_line or '-',
                'ou_result': ou_result or 'N/A',
                'league_id_hist': str(payload.get('league_id') or ''),
            })
        return result
    finally:
        conn.close()
