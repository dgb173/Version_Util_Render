import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
SRC_DIR = ROOT_DIR / 'src'
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app as flask_app_mod
from modules import triangulation_analyst as ta
from modules.triangulation_analyst import (
    classify_causal_match,
    estimate_rival_strength_vs_dog,
    eval_team_cover,
    pair_reading,
    synthesize,
)


def match(code, ah=0, venue='home'):
    return {'ah_num': ah, 'team_exig': ah, 'venue': venue, 'ah_eval': {'code': code}, 'ou_res': 'UNDER'}


def hrow(mid, rival, gf, ga, ah_str, venue='home', date='2026-12-01', ou='2.5'):
    is_home = venue == 'home'
    hg, ag = (gf, ga) if is_home else (ga, gf)
    ah_num = float(ah_str) if ah_str not in (None, '', '-') else None
    team_exig = (ah_num if is_home else -ah_num) if ah_num is not None else None
    cov = eval_team_cover(hg, ag, ah_num, is_home)
    return {
        'match_id': mid,
        'date': date,
        'short_date': date[-5:],
        'date_iso': date,
        'venue': venue,
        'is_home': is_home,
        'home_team': 'Team' if is_home else rival,
        'away_team': rival if is_home else 'Team',
        'rival': rival,
        'rival_norm': ta.t.ps2._norm_team(rival),
        'score': f'{hg}:{ag}',
        'hg': hg,
        'ag': ag,
        'gf': gf,
        'ga': ga,
        'total_goals': hg + ag,
        'wdl': 'W' if gf > ga else ('L' if gf < ga else 'D'),
        'ah': ah_str or '-',
        'ah_num': ah_num,
        'team_exig': team_exig,
        'ah_eval': {'code': cov['code'], 'short': cov['short'], 'collapsed': 'COVER' if cov['code'] in ('COVER', 'HALF_WIN') else ('NO_COVER' if cov['code'] in ('NO_COVER', 'HALF_LOSS') else 'PUSH')},
        'ou': ou,
        'ou_num': float(ou) if ou else None,
        'ou_res': 'UNDER',
    }


def test_eval_team_cover_exact_splits_and_invalid_odds():
    assert eval_team_cover(2, 0, '0.75', True)['code'] == 'COVER'
    assert eval_team_cover(1, 0, '0.75', True)['code'] == 'HALF_WIN'
    assert eval_team_cover(1, 0, '1', True)['code'] == 'PUSH'
    assert eval_team_cover(1, 1, '0.25', True)['code'] == 'HALF_LOSS'
    assert eval_team_cover(0, 1, '0.25', True)['code'] == 'NO_COVER'
    assert eval_team_cover(0, 1, '-0.5', False)['code'] == 'COVER'
    assert eval_team_cover(1, 0, 's/d', True)['code'] == 'SIN_CUOTA_AH'
    assert eval_team_cover(1, 0, None, True)['has_valid_ah'] is False


def test_ordinal_coverage_and_no_fake_equal_without_odds():
    assert pair_reading(match('NO_COVER'), match('NO_COVER'))[0] == 'IGUALA'
    assert pair_reading(match('COVER'), match('COVER'))[0] == 'IGUALA'
    assert pair_reading(match('HALF_LOSS'), match('HALF_WIN'))[0] == 'MEJORA'
    assert pair_reading(match('NO_COVER'), match('HALF_LOSS'))[0] == 'MEJORA'
    assert pair_reading(match('COVER'), match('PUSH'))[0] == 'EMPEORA'
    assert pair_reading(match('COVER', None), match('COVER')) == ('SIN_AH', 'Sin cuota AH', None)


def test_venue_adjustment_only_changes_delta_for_opposite_venues():
    assert pair_reading(match('COVER', 0.5), match('COVER', 0.5))[2] == 0
    assert pair_reading(match('COVER', 0.5, 'away'), match('COVER', 0.5, 'home'))[2] == -0.8


def test_zero_handicap_has_no_favourite_labels_and_excludes_missing_odds():
    target = {'ah_num': 0, 'ou_num': 3, 'ou': '3', 'home': 'Local', 'away': 'Visitante'}
    pair = {'perf': 'MEJORA', 'delta_ah_adj': 0.5, 'ref_match': match('NO_COVER'), 'eval_match': match('COVER')}
    missing = {**pair, 'perf': 'SIN_AH', 'delta_ah_adj': None}
    anchor = {'team_exig': 0, 'ou_num': 3.25, 'ou_res': 'UNDER'}
    s = synthesize(anchor, [pair, missing], target, 'home', {})
    assert 'SEÑAL VISITANTE' in s['ah_label']
    assert 'FAVORITO' not in s['ah_label']
    assert s['counts']['IGUALA'] == 0
    assert s['excluded'] == 1
    assert s['delta_medio'] == 0.5


def test_estimate_rival_strength_priority_a_b_c():
    # Prioridad A: cruce directo reciente R en casa vs DOG con AH 2.0 y victoria 2:0
    r_rows_direct = [hrow('1', 'DogFC', 2, 0, '2')]
    res_a = estimate_rival_strength_vs_dog('RivalA', r_rows_direct, 'DogFC', [])
    assert res_a['source'] == 'DIRECT'
    assert res_a['rival_class'] == 'RIVAL_MAS_FUERTE'
    assert res_a['delta_nivel'] == 1.5

    # Prioridad B: rivales comunes con H!=V (+0.50) y exclusion de sin cuota AH
    r_rows_com = [
        hrow('2', 'Comun1', 2, 0, '1', venue='home'),      # R en casa da 1
        hrow('3', 'ComunSinAH', 1, 0, '-', venue='home'),  # sin cuota AH -> excluido
    ]
    d_rows_com = [
        hrow('4', 'Comun1', 0, 1, '0.25', venue='away'),   # DOG fuera recibe 0.25 (-0.25) -> H!=V: 1 - (-0.25 + 0.50) = 0.75
        hrow('5', 'ComunSinAH', 1, 1, '0', venue='away'),
    ]
    res_b = estimate_rival_strength_vs_dog('RivalB', r_rows_com, 'DogFC', d_rows_com)
    assert res_b['source'] == 'COMMON'
    assert res_b['common_count'] == 1
    assert res_b['excluded_no_ah'] == 1
    assert res_b['delta_nivel'] == 0.75
    assert res_b['rival_class'] == 'RIVAL_MAS_FUERTE'


def test_classify_causal_match_all_outcomes():
    m_cov_role = hrow('1', 'Strong', 2, 1, '0.5', venue='away')  # team_exig = -0.50, hoy fav +0.50 => role_change
    c1 = classify_causal_match(m_cov_role, 'RIVAL_MAS_FUERTE', 0.5)
    assert c1['code'] == 'PRUEBA_DE_FUERZA' and c1['role_change'] is True and c1['score'] == 1

    m_fail_strong = hrow('2', 'Strong', 0, 1, '0.25', venue='home')
    c2 = classify_causal_match(m_fail_strong, 'RIVAL_MAS_FUERTE', 0.5)
    assert c2['code'] == 'TROPIEZO_JUSTIFICADO' and c2['score'] == 0

    m_fail_weak = hrow('3', 'Weak', 0, 1, '0.25', venue='home')
    c3 = classify_causal_match(m_fail_weak, 'RIVAL_MAS_DEBIL', 0.5)
    assert c3['code'] == 'ALARMA_REAL' and c3['score'] == -2

    m_no_ah = hrow('4', 'NoAH', 1, 0, '-', venue='home')
    c4 = classify_causal_match(m_no_ah, 'RIVAL_SIMILAR', 0.5)
    assert c4['code'] == 'SIN_CUOTA_AH' and c4['score'] == 0


def test_real_venue_ou_quarter_line_and_drought():
    target = {'home': 'Local', 'away': 'Visitante', 'ou': '3.25', 'ou_num': 3.25}
    # Local en casa: 3 goles (diff=-0.25 en 3.25 -> UNDER), 2 goles -> UNDER
    h_ven = [hrow('1', 'A', 2, 1, '0.5', 'home', ou='2.5'), hrow('2', 'B', 1, 1, '0.5', 'home', ou='2.5')]
    # Visitante fuera: sequia (0 goles en 3 salidas) y partidos <= 3 goles
    a_ven = [
        hrow('3', 'C', 0, 2, '1', 'away', ou='2.5'),
        hrow('4', 'D', 0, 1, '1', 'away', ou='2.5'),
        hrow('5', 'E', 0, 3, '1', 'away', ou='2.5'),
    ]
    # Totales con goles altos en sede opuesta NO deben anular la señal de condicion real
    h_tot = h_ven + [hrow('6', 'F', 4, 2, '0', 'away')] * 4
    lenses = {'home': {'synthesis': {'anchor_priority': False}}, 'away': {'synthesis': {'anchor_priority': False}}}
    ou_res = ta._compute_real_venue_ou(target, h_ven, a_ven, h_tot, a_ven, lenses)
    assert ou_res['away_drought'] is True
    assert ou_res['verdict_label'] == 'SEÑAL UNDER 3.25'
    assert ou_res['venue']['over'] == 0 and ou_res['venue']['under'] == 5


def test_four_pillars_virgin_coladero_and_table_flags():
    target = {'match_id': '888', 'home': 'BKMA', 'away': 'Gandzasar', 'ah': '0.5', 'ah_num': 0.5, 'ou': '2.5', 'ou_num': 2.5}
    target_match = {'home_standings': {'ranking': '10', 'total_pj': '14', 'total_v': '3', 'total_e': '3', 'total_d': '8'},
                    'away_standings': {'ranking': '12', 'total_pj': '14', 'total_v': '2', 'total_e': '3', 'total_d': '9'}}
    # BKMA en casa nunca fue favorito (solo recibio +0.5/-0.25) -> FAVORITO_VIRGEN + TRAMPA_ZONA_BAJA
    h_ven = [hrow('1', 'TopTeam', 1, 2, '-0.5', 'home'), hrow('2', 'MidTeam', 1, 1, '-0.25', 'home')]
    a_ven = [
        hrow('3', 'TopTeam', 0, 3, '1.5', 'away'),
        hrow('4', 'MidTeam', 0, 2, '1', 'away'),
        hrow('5', 'Other', 1, 3, '1', 'away'),
    ]
    raw = {'home': h_ven, 'away': a_ven, 'TopTeam': [hrow('9', 'Gandzasar', 3, 0, '1.5', 'home')]}
    lenses = {'home': {'synthesis': {'ah_label': 'LÍNEA AJUSTADA'}}, 'away': {'synthesis': {'ah_label': 'LÍNEA AJUSTADA'}}}
    ou_real = ta._compute_real_venue_ou(target, h_ven, a_ven, h_ven, a_ven, lenses)
    ca, pillars, sp = ta._build_causal_pillars(target, target_match, raw, h_ven, a_ven, h_ven, a_ven, {}, 14, lenses, ou_real)
    assert pillars['fav_virgin'] is True
    assert pillars['dog_profile']['coladero_ah_alto'] is True
    assert pillars['standings_context']['trampa_zona_baja'] is True
    assert sp['handicap']['label'] == 'LÍNEA AJUSTADA · NO BET'


def test_dynamic_anchor_endpoint_zero_scrapes_and_pickem_guard(monkeypatch):
    def row(mid, home, away, day, ah='0'):
        return {'match_id': mid, 'home': home, 'away': away, 'date': day, 'score': '1:0', 'league_id': '10', 'ah': ah, 'ou': '2.5'}

    target = {
        'match_id': '999',
        'home_name': 'Alpha',
        'away_name': 'Beta',
        'league_id': '10',
        'time': '2026-12-10',
        'handicap': '0',
        'ou_line': '2.5',
        'recent_home_matches_all': [
            row('201', 'Alpha', 'MirrorOne', '2026-12-05', '0.25'),
            row('202', 'Alpha', 'MirrorTwo', '2026-11-28', '0'),
        ],
        'recent_away_matches_all': [
            row('203', 'CommonX', 'Beta', '2026-12-01', '-0.25'),
        ],
    }
    saved = {
        '201': {'match_id': '201', 'home_name': 'Alpha', 'away_name': 'MirrorOne', 'recent_away_matches_all': []},
        '202': {'match_id': '202', 'home_name': 'Alpha', 'away_name': 'MirrorTwo', 'recent_away_matches_all': [row('204', 'CommonX', 'MirrorTwo', '2026-11-20', '0')]},
        '203': {'match_id': '203', 'home_name': 'CommonX', 'away_name': 'Beta'},
    }

    def forbid_live(*args, **kwargs):
        raise AssertionError('No debe consultar NowGoal en carga normal')

    monkeypatch.setattr(ta, '_CACHE', {})
    monkeypatch.setattr(ta.trh, '_read_cache', lambda: {})
    monkeypatch.setattr(ta.t, '_saved_mirror_matches', lambda refs: {r['match_id']: saved[r['match_id']] for r in refs if r.get('match_id') in saved})
    monkeypatch.setattr(ta.t.ficha_completa, '_ensure_pre_match_context', forbid_live)
    monkeypatch.setattr(ta.t.trh, 'get_team_recent_history', forbid_live)
    monkeypatch.setattr(flask_app_mod, '_resolve_full_match_payload_v2', lambda mid: target)

    client = flask_app_mod.app.test_client()
    resp1 = client.get('/api/triangulacion/999?view=analyst&al_dia=1&scope=venue')
    assert resp1.status_code == 200
    d1 = resp1.get_json()
    assert d1['lenses']['home']['condition'] == 'Condición Fuera (V=V)'
    assert d1['lenses']['away']['condition'] == 'Condición Casa (H=H)'
    assert d1['lenses']['home']['anchor']['match_id'] == '201'
    assert 'FAVORITO' not in d1['structured_prediction']['handicap']['label']

    resp2 = client.get('/api/triangulacion/999?view=analyst&al_dia=1&scope=venue&anchor_home_match_id=202')
    assert resp2.status_code == 200
    d2 = resp2.get_json()
    assert d2['lenses']['home']['anchor']['match_id'] == '202'
    assert d2['lenses']['home']['left_name'] == 'MirrorTwo'
    assert len(d2['lenses']['home']['pairs']) == 1
    assert 'FAVORITO' not in d2['lenses']['home']['synthesis']['ah_label']
