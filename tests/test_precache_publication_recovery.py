import datetime as dt
import json

import pytest

from scripts import cloud_refresh_precacheo as refresh
from src.modules import pending_results_query as query


def test_rejects_nonempty_but_degraded_snapshot(monkeypatch, tmp_path):
    snapshots = (tmp_path / 'root.json', tmp_path / 'copy.json')
    for path in snapshots:
        path.write_text(json.dumps({'upcoming_matches': [{'id': str(n)} for n in range(4)],
                                    'finished_matches': []}), encoding='utf-8')
    precache = tmp_path / 'precache.json'
    pending = tmp_path / 'pending.json'
    precache.write_text('[{"match_id":"1"}]', encoding='utf-8')
    pending.write_text('[]', encoding='utf-8')
    monkeypatch.setattr(refresh, 'SNAPSHOT_FILES', snapshots)
    monkeypatch.setattr(refresh, 'PRECACHE_FILE', precache)
    monkeypatch.setattr(refresh, 'PENDING_FILE', pending)
    monkeypatch.setenv('PRECACHEO_MIN_UPCOMING', '20')
    with pytest.raises(refresh.RefreshError, match='snapshot degradado'):
        refresh._validate_outputs(100000)


def test_snapshot_fills_missing_analysis_without_overwriting_complete_row(monkeypatch):
    now = dt.datetime(2026, 12, 12, tzinfo=dt.timezone.utc)
    base = {'match_date': '2026-12-12', 'start_time': '2026-12-12T18:00:00Z', 'score': '?:?'}
    complete = {**base, 'match_id': '1', 'home_name': 'Saved', 'recent_home_matches': [{'score': '1:0'}]}
    missing = {**base, 'match_id': '2', 'home_team': 'New', 'away_team': 'Away'}
    monkeypatch.setattr(query, '_fetch_candidates', lambda _: [complete])
    monkeypatch.setattr(query, '_fetch_snapshot_candidates', lambda _: {'1': {**base, 'match_id': '1'}, '2': missing})
    monkeypatch.setattr(query, '_fetch_payloads_by_ids', lambda _: {'1': complete})
    page = query.fetch_upcoming_page(now=now)
    assert page['total'] == 2
    rows = {r['match_id']: r for r in page['matches']}
    assert rows['1']['recent_home_matches'] == [{'score': '1:0'}]
    assert rows['2']['home_team'] == 'New'
