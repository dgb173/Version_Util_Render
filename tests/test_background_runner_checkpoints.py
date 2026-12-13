import concurrent.futures
import json
import time

import background_runner as runner


def test_heartbeat_wait_keeps_waiting_and_does_not_drop_results(capsys):
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(lambda: (time.sleep(.06), 'saved')[1])
        results = list(runner._wait_for_results({future:'1'}, interval=.01))
    assert results == [future]
    assert results[0].result() == 'saved'
    assert 'En curso:' in capsys.readouterr().out


def test_checkpoint_replaces_valid_json_and_leaves_no_temporary_file(tmp_path):
    path = tmp_path / 'progress.json'
    runner._atomic_json(path, {'completed':5, 'status':'running'})
    assert json.loads(path.read_text(encoding='utf-8'))['completed'] == 5
    runner._atomic_json(path, {'completed':10, 'status':'complete'})
    assert json.loads(path.read_text(encoding='utf-8')) == {'completed':10,'status':'complete'}
    assert not path.with_name(path.name+'.tmp').exists()


def test_worker_preserves_the_real_scraper_error(monkeypatch):
    monkeypatch.setattr(runner, '_get_analizar_partido_completo',
        lambda: lambda *a,**k: {'error':'403 Forbidden from source'})
    success, mid, detail, payload = runner._process_match('123')
    assert not success and mid == '123' and detail == '403 Forbidden from source'
    assert payload is None
