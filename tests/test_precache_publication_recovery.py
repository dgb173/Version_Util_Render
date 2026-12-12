import datetime as dt
import json
import asyncio
from pathlib import Path
from unittest.mock import Mock

import pytest

from scripts import cloud_refresh_precacheo as refresh
from src.modules import pending_results_query as query


@pytest.mark.parametrize('received', [0, 4, 30])
def test_cloud_scrape_failure_never_saves_reused_or_depleted_snapshot(monkeypatch, received):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'scripts'))
    from scripts import run_scraper as scraper

    async def upcoming(**kwargs):
        return [{'id': str(n)} for n in range(received)]

    async def finished(**kwargs):
        return []

    writer = Mock()
    monkeypatch.setenv('GITHUB_ACTIONS', 'true')
    monkeypatch.setenv('PRECACHEO_MIN_UPCOMING', '20')
    monkeypatch.setattr(scraper, '_saved_upcoming_snapshot', lambda: [{'id': str(n)} for n in range(733)])
    monkeypatch.setattr(scraper, 'cleanup_precacheo_stale', lambda *args: None)
    monkeypatch.setattr(scraper, 'get_main_page_matches_async', upcoming)
    monkeypatch.setattr(scraper, 'get_main_page_finished_matches_async', finished)
    monkeypatch.setattr(scraper.sql_store, 'set_json_state', writer)
    with pytest.raises(RuntimeError, match='DESCARGA'):
        asyncio.run(scraper.main())
    writer.assert_not_called()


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
