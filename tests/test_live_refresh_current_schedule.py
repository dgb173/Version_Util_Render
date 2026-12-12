from unittest.mock import Mock
from modules import team_recent_history as history


def prepare(monkeypatch, schedule):
    row = {'matchIndex':'123','date':'2026-12-01','home':'Local','away':'Rival','score':'1:0','ahLine':'0','ouLine':'2.5'}
    monkeypatch.setattr(history,'_read_cache',lambda:{})
    writer=Mock();monkeypatch.setattr(history,'_write_cache',writer)
    monkeypatch.setattr(history,'_enrich_matches_ou',lambda rows:None)
    monkeypatch.setattr(history,'resolve_team_id',lambda *a,**k:'7')
    fetch=Mock(return_value=[row] if schedule else [])
    old=Mock(return_value=[row])
    monkeypatch.setattr(history,'fetch_live_team_matches',fetch)
    monkeypatch.setattr(history,'fetch_live_team_matches_via_h2h',old)
    return writer,fetch,old


def test_refresh_uses_current_schedule_before_old_h2h(monkeypatch):
    writer,fetch,old=prepare(monkeypatch,True)
    result=history.get_team_recent_history('Local',team_id='7',force_live=True,force_refresh=True)
    assert result['is_live'] is True
    assert result['refresh_status']=='updated'
    fetch.assert_called_once()
    old.assert_not_called()
    writer.assert_called_once()


def test_old_h2h_fallback_is_not_stamped_as_new_live_data(monkeypatch):
    writer,fetch,old=prepare(monkeypatch,False)
    result=history.get_team_recent_history('Local',team_id='7',force_live=True,force_refresh=True)
    assert result['matches']
    assert result['is_live'] is False
    assert result['refresh_status']=='unavailable'
    old.assert_called_once()
    writer.assert_not_called()
