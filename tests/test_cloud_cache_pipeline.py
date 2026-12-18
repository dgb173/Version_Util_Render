import datetime as dt
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import cloud_cache_pipeline as cache
import backfill_finished_to_turso as turso_backfill
import sync_finished_to_turso as turso_sync


def row(i=1, **kw):
    value = dict(match_id=str(i), home_name='Home', away_name='Away', history_data_version=3,
        last_home_match={'match_id': '81'}, last_away_match={'match_id': '82'},
        recent_home_matches=[{}], recent_away_matches=[{}], h2h_col3=None,
        h2h_stadium={}, h2h_general={}, comparativas_indirectas={},
        recent_home_matches_same_league_specific=[{}], recent_away_matches_same_league_specific=[{}],
        summary_stats_status='complete', handicap='0', goal_line='2.5',
        main_match_odds={'ah_linea': '0', 'goals_linea': '2.5'})
    value.update(kw)
    return value


def test_finished_profile_requires_complete_statistics_without_inventing_history():
    valid = row(final_score='0:0')
    valid['summary_stats_status'] = 'deferred'
    assert cache.quality_error(valid, 'finished') == 'summary_not_downloaded'
    assert cache.quality_error(valid, 'upcoming') == 'summary_not_downloaded'
    valid['summary_stats_status'] = 'complete'
    valid['recent_away_matches_same_league_specific'] = []
    assert cache.quality_error(valid, 'finished') is None
    assert cache.quality_error(dict(valid, precache_placeholder=True), 'upcoming')


def test_reuse_never_accepts_legacy_placeholder_or_deferred_ficha():
    valid = row(cloud_cache_version=cache.VERSION)
    assert cache.reusable(valid, {'id': '1'}, 'upcoming')
    assert not cache.reusable(dict(valid, summary_stats_status='deferred'), {}, 'upcoming')
    assert not cache.reusable(dict(valid, precache_placeholder=True), {}, 'upcoming')


def test_windows_cap_render_without_truncating_archive(tmp_path):
    now = dt.datetime(2026, 9, 6, 10, tzinfo=dt.timezone.utc)
    for i in range(650):
        date = now + dt.timedelta(minutes=i - 249)
        cache.write_json(cache.archive_path(tmp_path, 'upcoming', str(i + 1)), row(i+1, start_time=date.isoformat()))
    counts = cache.build_windows(tmp_path, now)
    assert counts['upcoming'] == 400
    assert counts['pending'] == 200
    assert len(list((tmp_path / 'data/cache_archive/upcoming').glob('*.json'))) == 650
    future = cache.read_json(tmp_path / 'data/data_precacheo.json')
    assert [r['match_id'] for r in future][:2] == ['251', '252']
    assert cache.read_json(tmp_path / 'data/data_pending_results.json')[0]['match_id'] == '250'


def test_windows_exclude_legacy_rows_with_random_market_identifiers(tmp_path):
    now = dt.datetime(2026, 9, 6, 10, tzinfo=dt.timezone.utc)
    valid = row(1, start_time=(now + dt.timedelta(hours=1)).isoformat())
    invalid = row(2, start_time=(now + dt.timedelta(hours=2)).isoformat(),
        handicap='N/A', goal_line='66', main_match_odds={'ah_linea': 'N/A', 'goals_linea': '66'})
    cache.write_json(cache.archive_path(tmp_path, 'upcoming', '1'), valid)
    cache.write_json(cache.archive_path(tmp_path, 'upcoming', '2'), invalid)
    counts = cache.build_windows(tmp_path, now)
    assert counts['upcoming'] == 1
    assert [r['match_id'] for r in cache.read_json(tmp_path / 'data/data_precacheo.json')] == ['1']


def test_does_not_reuse_stats_for_another_historical_fixture():
    old = {'last_home_match': {'match_id': '11', 'stats_rows': [{'home': 5}]}}
    same = {'last_home_match': {'match_id': '11', 'stats_rows': []}}
    other = {'last_home_match': {'match_id': '12', 'stats_rows': []}}
    assert cache.preserve_stats(old, same)['last_home_match']['stats_rows']
    assert cache.preserve_stats(old, other)['last_home_match']['stats_rows'] == []


def test_merge_missing_shard_fails_before_mutating_data(tmp_path):
    prepared = tmp_path / 'prepared'
    cache.write_json(prepared / 'manifest.json', {'kind': 'upcoming', 'shards': 2})
    with pytest.raises(ValueError, match='Falta'):
        cache.merge(SimpleNamespace(root=tmp_path, prepared=prepared, results=tmp_path / 'results', kind='upcoming'))
    assert not (tmp_path / 'data').exists()


def test_archive_migration_skips_legacy_rows_without_numeric_id(tmp_path):
    cache.write_json(tmp_path / 'data/data_precacheo.json', [
        {'home_name': 'placeholder'},
        {'match_id': 'abc', 'home_name': 'invalid'},
        row(10),
    ])
    cache.migrate_archive(tmp_path)
    paths = list((tmp_path / 'data/cache_archive/upcoming').glob('*.json'))
    assert [path.name for path in paths] == ['10.json']


def test_prepare_unlimited_and_disjoint(monkeypatch, tmp_path):
    from modules import nowgoal_fetcher
    future = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)).isoformat()
    rows = [dict(id=str(i), start_time=future, status=0) for i in range(1001)]
    monkeypatch.setattr(nowgoal_fetcher, 'fetch_main_page_matches_direct', lambda **kw: rows)
    cache.prepare(SimpleNamespace(root=tmp_path, output=tmp_path / 'prepared', kind='upcoming',
        shards=8, max_jobs=0, force_full=False, handicap='all', ou='all'))
    jobs = [r for i in range(8) for r in cache.read_json(tmp_path / f'prepared/jobs_{i}.json')]
    assert len(jobs) == len({cache.mid(r) for r in jobs}) == 1001


def test_analyze_passes_correct_profile_and_removes_future_zero_score(monkeypatch):
    from modules import estudio_scraper
    calls = []
    def fake(mid, **kw):
        calls.append(kw)
        return row(final_score='0:0')
    monkeypatch.setattr(estudio_scraper, 'analizar_partido_completo', fake)
    result, error = cache.analyze({'id':'1', 'source_verified':True}, 'upcoming', attempts=1)
    assert not error and result['final_score'] is None
    assert calls[-1]['include_summary_stats'] is True
    result, error = cache.analyze({'id':'1', 'source_verified':True, 'final_score':'2:1'}, 'finished', attempts=1)
    assert not error and result['final_score'] == '2:1'
    assert calls[-1]['include_summary_stats'] is True
    assert result['cache_profile'] == 'full'


def test_verified_feed_cannot_overwrite_opening_line_and_its_price(monkeypatch):
    from modules import estudio_scraper
    opening = {'ah_linea':'0.25','goals_linea':'2.5','ah_home_cuota':'1.10',
               'ah_away_cuota':'0.75','odds_stage':'initial','price_format':'hongkong'}
    monkeypatch.setattr(estudio_scraper,'analizar_partido_completo',lambda *args,**kwargs:row(main_match_odds=opening.copy()))
    result,error = cache.analyze({'id':'1','source_verified':True,'handicap':'0','goal_line':'3'},'upcoming',attempts=1)
    assert error is None
    assert result['handicap'] == result['main_match_odds']['ah_linea'] == '0.25'
    assert result['goal_line'] == '2.5'
    assert result['main_match_odds']['ah_home_cuota'] == '1.10'
    assert result['main_match_odds']['odds_stage'] == 'initial'


def test_finished_merge_publishes_status_without_growing_git_data_files(tmp_path):
    prepared = tmp_path / 'prepared'
    results = tmp_path / 'results/cache-result-0'
    cache.write_json(prepared / 'manifest.json', {
        'kind': 'finished', 'shards': 1, 'jobs': 1, 'available': 1,
    })
    cache.write_json(prepared / 'jobs_0.json', [row(1, final_score='2:1')])
    cache.write_json(prepared / 'snapshot.json', {
        'kind': 'finished', 'at': dt.datetime.now(dt.timezone.utc).isoformat(), 'matches': [],
    })
    cache.write_json(results / 'result_0.json', {
        'kind': 'finished', 'shard': 0, 'rows': [row(1, final_score='2:1')],
        'failures': [], 'attempted': 1,
    })

    cache.merge(SimpleNamespace(
        root=tmp_path, prepared=prepared, results=tmp_path / 'results', kind='finished',
    ))

    assert not cache.archive_path(tmp_path, 'finished', '1').exists()
    assert not list((tmp_path / 'data').glob('data_ah_*.json'))
    status = cache.read_json(tmp_path / 'data/cache_control/finished_status.json')
    assert status['saved'] == 1 and status['status'] == 'complete'


def test_source_excludes_cancelled_and_live():
    from modules.nowgoal_fetcher import parse_matches_from_bf_content
    content = "B[0]=[30,'League'];" + ''.join(
        f"A[{i}]=[{100+i},30,1,2,'Home','Away','2026-09-01 10:00:00','',{status},0,0];"
        for i,status in enumerate([-1, -10, -11, -14, 1]))
    odds = {str(100+i):{'handicap':'0.5','goal_line':'2.5'} for i in range(5)}
    assert [r['id'] for r in parse_matches_from_bf_content(content, status_filter='finished', odds_by_match=odds)] == ['100']


def test_collect_finished_rows_validates_and_deduplicates(tmp_path):
    results = tmp_path / 'results'
    cache.write_json(results / 'cache-result-0/result_0.json', {
        'kind': 'finished', 'rows': [row(1, final_score='2:1')]
    })
    cache.write_json(results / 'cache-result-1/result_1.json', {
        'kind': 'finished', 'rows': [row(2, final_score='0:0')]
    })
    assert [item['match_id'] for item in turso_sync.collect_rows(results)] == ['1', '2']

    cache.write_json(results / 'cache-result-2/result_2.json', {
        'kind': 'finished', 'rows': [row(2, final_score='1:0')]
    })
    with pytest.raises(ValueError, match='duplicado'):
        turso_sync.collect_rows(results)


def test_finished_sync_uses_bounded_remote_transactions(monkeypatch):
    from modules import sql_store
    monkeypatch.setenv('LIBSQL_URL', 'libsql://example.turso.io')
    monkeypatch.setenv('LIBSQL_AUTH_TOKEN', 'test-token')
    batches = []
    monkeypatch.setattr(sql_store, 'upsert_matches', lambda entries, **kwargs: batches.append(list(entries)))
    rows = [row(i, final_score='1:0') for i in range(1, 24)]

    assert turso_sync.sync_rows(rows) == 23
    assert [len(batch) for batch in batches] == [10, 10, 3]
    assert all(entry[2] == 'historical' for batch in batches for entry in batch)


def test_backfill_streams_only_rows_with_match_ids(tmp_path):
    cache.write_json(tmp_path / 'data_ah_0.json', [
        row(1, handicap=0.25, home_ou_stats={'over_pct': 42.5}),
        {'home_name': 'missing id'},
    ])
    cache.write_json(tmp_path / 'data_minus_ah_0.5.json', [dict(row(2), match_id=None, id='22')])
    streamed = list(turso_backfill.iter_rows(tmp_path))
    assert [(item['match_id'], bucket) for item, bucket in streamed] == [
        ('1', 'data_ah_0.json'),
        ('22', 'data_minus_ah_0.5.json'),
    ]
    assert isinstance(streamed[0][0]['home_ou_stats']['over_pct'], float)


def test_quality_error_rejects_thai_in_primary_or_nested():
    thai_primary = row(1, league_name='พรีเมียร์ลีก อียิปต์', cloud_cache_version=cache.VERSION)
    assert cache.quality_error(thai_primary, 'upcoming') == 'thai_text_detected'
    assert not cache.reusable(thai_primary, {'id': '1'}, 'upcoming')

    thai_nested = row(
        2,
        last_home_match={'match_id': '99', 'home_team': 'อัล อาห์ลี'},
        cloud_cache_version=cache.VERSION,
    )
    assert cache.quality_error(thai_nested, 'finished') == 'thai_text_detected'
    assert not cache.reusable(thai_nested, {'id': '2'}, 'finished')


def test_analyze_sanitizes_primary_from_source_and_rejects_nested_thai(monkeypatch):
    from modules import estudio_scraper

    def fake_ok(mid, **kwargs):
        return row(
            10,
            league_name='พรีเมียร์ลีก อียิปต์',
            home_name='Al Masry',
            away_name='Ghazl El Mahallah',
            final_score='1:0',
        )

    monkeypatch.setattr(estudio_scraper, 'analizar_partido_completo', fake_ok)
    source = {
        'id': '10',
        'source_verified': True,
        'league_name': 'Egyptian Premier League',
        'home_name': 'Al Masry',
        'away_name': 'Ghazl El Mahallah',
        'final_score': '1:0',
        'handicap': '0',
        'goal_line': '2.5',
    }
    res, err = cache.analyze(source, 'finished', attempts=1)
    assert err is None
    assert res['league_name'] == 'Egyptian Premier League'

    def fake_nested_thai(mid, **kwargs):
        return row(
            11,
            league_name='Egyptian Premier League',
            last_home_match={'match_id': '99', 'home_team': 'ทีมไทย'},
            final_score='1:0',
        )

    monkeypatch.setattr(estudio_scraper, 'analizar_partido_completo', fake_nested_thai)
    res2, err2 = cache.analyze(dict(source, id='11'), 'finished', attempts=1)
    assert res2 is None
    assert err2 == 'thai_text_detected'


def test_collect_finished_rows_rejects_thai(tmp_path):
    results = tmp_path / 'results'
    cache.write_json(results / 'cache-result-0/result_0.json', {
        'kind': 'finished',
        'rows': [row(1, league_name='โกปาเดลเรย์', final_score='2:1')],
    })
    with pytest.raises(ValueError, match='tailandés'):
        turso_sync.collect_rows(results)
