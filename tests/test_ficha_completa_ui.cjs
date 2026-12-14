const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const jsCode = fs.readFileSync(
  path.join(__dirname, '..', 'src', 'static', 'js', 'ficha_completa.js'),
  'utf8'
);
const htmlCode = fs.readFileSync(
  path.join(__dirname, '..', 'src', 'templates', 'ficha_completa.html'),
  'utf8'
);
const cssCode = fs.readFileSync(
  path.join(__dirname, '..', 'src', 'static', 'css', 'ficha_completa.css'),
  'utf8'
);

// 1. Verificar estructura de template y separacion estricta de colores en CSS
assert.ok(!htmlCode.includes('id="fc-btn-tags"'), 'No debe existir boton Etiquetas en Ficha Completa');
assert.ok(!htmlCode.includes('id="fc-tags-slot"'), 'No debe existir fc-tags-slot en Ficha Completa');
assert.ok(!htmlCode.includes('id="fc-triangulation"'), 'No debe existir details fc-triangulation ni iframe');
assert.ok(!htmlCode.includes('<iframe'), 'No debe existir iframe en Ficha Completa');
assert.ok(htmlCode.includes('data-tab="triangulation"'), 'Falta pestana nativa Doble Trazabilidad');
assert.ok(htmlCode.includes('triangulation_analyst.js'), 'Debe cargar triangulation_analyst.js');
assert.ok(!jsCode.includes('handleTagsToggle'), 'handleTagsToggle debe haberse eliminado de ficha_completa.js');
assert.ok(htmlCode.includes('data-tab="h2h"'), 'Falta pestana H2H Anos Ant.');
assert.ok(htmlCode.includes('id="fc-tab-h2h-count"'), 'Falta contador #fc-tab-h2h-count');
assert.ok(htmlCode.includes('id="fc-inspector-clear-all"'), 'Falta boton #fc-inspector-clear-all');
assert.ok(htmlCode.indexOf('data-tab="teams"') < htmlCode.indexOf('data-tab="common"'), 'Comparar Equipos debe ir antes de Rivales Comunes');

assert.ok(cssCode.includes('.fc-ou-pill.is-OVER') && cssCode.includes('#115e59'), 'OVER debe usar verde azulado (Teal)');
assert.ok(cssCode.includes('.fc-ou-pill.is-UNDER') && cssCode.includes('#5b21b6'), 'UNDER debe usar violeta (no rojo)');
assert.ok(cssCode.includes('.fc-cell-cov.is-COVER') && cssCode.includes('#dcfce7'), 'Celda Cov cubierta debe pintarse en verde suave');
assert.ok(cssCode.includes('.fc-cell-cov.is-NO_COVER') && cssCode.includes('#fee2e2'), 'Celda Cov fallada debe pintarse en rojo suave');
assert.ok(cssCode.includes('.fc-cell-ou.is-OVER') && cssCode.includes('#ccfbf1'), 'Celda O/U Over debe pintarse en teal');
assert.ok(cssCode.includes('.fc-cell-ou.is-UNDER') && cssCode.includes('#ede9fe'), 'Celda O/U Under debe pintarse en violeta');
assert.ok(cssCode.includes('.fc-cell-res.is-W') && cssCode.includes('.fc-cell-res.is-D') && cssCode.includes('.fc-cell-res.is-L'), 'Celdas Res deben tener tintes W/D/L');

// 2. Ejecutar ficha_completa.js en VM aislada
const row0ContainerEl = { innerHTML: '' };
const windowObj = {
  FICHA_COMPLETA_MATCH_ID: '3114552',
  location: { search: '' },
};
const sandbox = {
  window: windowObj,
  URLSearchParams,
  document: {
    getElementById(id) {
      if (id === 'fc-row0-container') return row0ContainerEl;
      return null;
    },
    querySelectorAll: () => [],
    addEventListener: () => {},
  },
  localStorage: {
    getItem: () => null,
    setItem: () => {},
  },
  fetch: async () => ({ ok: true, json: async () => ({}) }),
  console,
  setTimeout,
  clearTimeout,
};
sandbox.globalThis = sandbox;
windowObj.window = windowObj;

vm.runInNewContext(jsCode, sandbox);

// 2b. Verificar triangulation_analyst.js (translator, verticalStats y clave de stats por ancla)
const taCode = fs.readFileSync(
  path.join(__dirname, '..', 'src', 'static', 'js', 'triangulation_analyst.js'),
  'utf8'
);
vm.runInNewContext(taCode, sandbox);
const TA = windowObj.FichaTriangulation;
assert.ok(TA && typeof TA.selectAnchor === 'function', 'FichaTriangulation debe exponer selectAnchor');
assert.ok(TA.translator({ ah_num: 0, ou_num: 2.75 }).includes('AH 0: Gana para cobrar'), 'Traductor AH 0');
assert.ok(TA.translator({ ah_num: 0.75, home: 'Local', ou_num: 2.75 }).includes('Over pide 3+ goles'), 'Traductor O/U 2.75');
const vHtml = TA.verticalStats({
  ou_line: '2.5',
  home_red: 0,
  away_red: 1,
  stats: [
    { label: 'Tiros totales', home: '12', away: '8' },
    { label: 'Tiros a puerta', home: '6', away: '3' },
    { label: 'Ataques totales', home: '95', away: '70' },
    { label: 'Ataques peligrosos', home: '54', away: '31' },
  ],
}, { home_team: 'Equipo A', away_team: 'Equipo B', score: '2:1', ou: '2.5' });
assert.ok(vHtml.includes('>95<') && vHtml.includes('>70<'), 'Debe mapear Ataques totales correctamente');
assert.ok(vHtml.includes('is-targets') && vHtml.includes('is-red-on'), 'Debe destacar tiros a puerta y rojas > 0');
assert.ok(!vHtml.includes('is-better">1<'), 'Una tarjeta roja nunca debe pintarse en verde');
assert.notEqual(
  TA.anchorStatsKey('home', { match_id: '101' }),
  TA.anchorStatsKey('home', { match_id: '102' }),
  'La clave de Stats Ancla debe cambiar al cambiar de rival ancla'
);

const causalHtml = TA.renderCausalForTest({
  target: { home: 'Local', away: 'Visitante', ah: '0.5', ah_num: 0.5, ou: '2.5', ou_num: 2.5 },
  metrics: {
    home: { ved_str: '2-1-0', gf_avg: 1.5, ga_avg: 0.5, ah_cover: 2, ah_decided: 3, ou_over_today: 1, ou_decided_today: 3, n: 3 },
    away: { ved_str: '0-0-3', gf_avg: 0.3, ga_avg: 2.3, ah_cover: 1, ah_decided: 3, ou_over_today: 1, ou_decided_today: 3, n: 3 },
  },
  lenses: {
    home: { left_name: 'EspejoA', right_name: 'Visitante', pairs: [], synthesis: { ah_label: 'LÍNEA AJUSTADA · NO BET' } },
    away: { left_name: 'EspejoB', right_name: 'Local', pairs: [], synthesis: { ah_label: 'LÍNEA AJUSTADA · NO BET' } },
    direct: { left_name: 'Local', right_name: 'Visitante', pairs: [] },
  },
  ou_real: {
    verdict_label: 'SEÑAL UNDER 2.5',
    tone: 'under',
    confidence: 'ALTA',
    combined_mean: 1.9,
    goal_gap: -0.6,
    venue: { over: 1, under: 5, decided: 6, str: '1/6', under_str: '5/6' },
  },
  pillars: {
    right_name: 'Visitante',
    fav_virgin: true,
    net_causal_score: 2,
    causal_counts: { PRUEBA_DE_FUERZA: 1, TROPIEZO_JUSTIFICADO: 1, ALARMA_REAL: 0 },
    dog_profile: { ved_str: '0-0-3', gf_avg: 0.3, ga_avg: 2.3, avg_ah_received: 1.0, badges: ['COLADERO AH ALTO', 'SEQUÍA OFENSIVA'] },
    standings_context: { home: { pos: 6, ppg: 1.6 }, away: { pos: 14, ppg: 0.8 }, badges: ['BRECHA DE TABLA'] },
  },
  causal_audit: {
    mode: 'FAV_HOME',
    left_side: 'home',
    right_side: 'away',
    left_name: 'Local',
    right_name: 'Visitante',
    fav_virgin: true,
    causal_counts: { PRUEBA_DE_FUERZA: 1, TROPIEZO_JUSTIFICADO: 1, ALARMA_REAL: 0 },
    left_rows: [{
      match_id: '55', short_date: '01/12', league_id: '10', venue: 'home', wdl: 'W', rival: 'Fuerte', rival_norm: 'fuerte',
      score: '2:0', ah: '0.25', ah_num: 0.25, ou: '2.5', ou_res: 'UNDER', ah_eval: { short: '✓', collapsed: 'COVER' },
      audit: { order_num: 1, causal_label: 'Prueba de fuerza', causal_tone: 'up', rival_label: 'Rival más fuerte', delta_nivel: 0.75, same_ah_tag: true, is_common_with_dog: true, role_change: false, triangulation_detail: {} },
    }],
    right_rows: [],
  },
  structured_prediction: {
    handicap: { label: 'SEÑAL FAVORITO · Local (-0.5)', confidence: 'MEDIA', tone: 'fav', factors: [{ pillar: 'Rol', text: 'Prueba de fuerza' }] },
    goals: { label: 'SEÑAL UNDER 2.5', confidence: 'ALTA', tone: 'under', real_freq_str: '1/6', real_under_str: '5/6', combined_mean: 1.9, goal_gap: -0.6, drought_note: 'Sequía', totals_note: 'Nota' },
    risk: 'Favorito virgen.',
  },
});
assert.ok(causalHtml.includes('PREDICCIÓN ESTRUCTURADA') && causalHtml.includes('Prueba de fuerza') && causalHtml.includes('COLADERO AH ALTO'), 'Debe renderizar auditoria causal y prediccion estructurada');
const H = windowObj.FichaCompletaHelpers;
assert.ok(H, 'window.FichaCompletaHelpers debe exponerse');
assert.equal(H.state.ahViewMode, 'nowgoal', 'Vista AH debe arrancar en nowgoal igual que Pre-Cacheo');
assert.equal(H.state.filters.sameLeagueOnly, true, 'Misma liga debe venir marcada por defecto en Tab 1');
assert.equal(H.state.comparator.sameLeagueOnly, true, 'Misma liga debe venir marcada por defecto en Tab 2 Comparador');
assert.equal(H.state.inlineHistory.A.sameLeagueOnly, true, 'Misma liga debe venir marcada por defecto en Historial Rival');

// 3. Test formatAhPerspective (limpio 1 linea: -X / +X / 0)
{
  const hFav = H.formatAhPerspective('0.5', true, 'team');
  assert.equal(hFav.role, 'FAV');
  assert.equal(hFav.label, '-0.5');
  assert.ok(hFav.html.includes('fc-ah-val is-FAV'));

  const aDog = H.formatAhPerspective('0.5', false, 'team');
  assert.equal(aDog.role, 'DOG');
  assert.equal(aDog.label, '+0.5');
  assert.ok(aDog.html.includes('fc-ah-val is-DOG') && aDog.html.includes('NowGoal visita: 0.5'));

  const aFav = H.formatAhPerspective('-0.25', false, 'team');
  assert.equal(aFav.role, 'FAV');
  assert.equal(aFav.label, '-0.25');
  assert.ok(aFav.html.includes('fc-ah-val is-FAV'));

  const pk = H.formatAhPerspective('0', true, 'team');
  assert.equal(pk.role, 'PK');
  assert.equal(pk.label, '0');
  assert.ok(pk.html.includes('fc-ah-val is-PK'));

  const ngMode = H.formatAhPerspective('-0.25', false, 'nowgoal');
  assert.equal(ngMode.label, '-0.25');
  assert.ok(ngMode.html.includes('Línea NowGoal: -0.25 · Favorito -0.25'));
}

// 4. Test formatOrientedScore (punto de color + X-Y limpio)
{
  const sHome = H.formatOrientedScore('3:1', true, 'W', 0, 1);
  assert.ok(sHome.includes('fc-score-dot is-W'));
  assert.ok(sHome.includes('fc-score-own">3</span>'));
  assert.ok(sHome.includes('fc-score-opp">1</span>'));
  assert.ok(sHome.includes('fc-red-card'));

  const sAway = H.formatOrientedScore('1:2', false, 'W');
  assert.ok(sAway.includes('fc-score-own">2</span>'));
  assert.ok(sAway.includes('fc-score-opp">1</span>'));

  const sMatchReal = H.formatMatchScore('4:1', 'L');
  assert.ok(sMatchReal.includes('fc-score-dot is-L') && sMatchReal.includes('4-1'));
}

// 5. Test formatMovBadge
{
  const up = H.formatMovBadge('0.25 → 0.5', 0.25, 'SUBE');
  assert.ok(up.includes('is-SUBE') && up.includes('▲'));

  const down = H.formatMovBadge('1 → 0.5', -0.5, '');
  assert.ok(down.includes('is-BAJA') && down.includes('▼'));

  const eq = H.formatMovBadge('0.5 → 0.5', 0, 'IGUAL');
  assert.ok(eq.includes('is-IGUAL') && eq.includes('='));
}

// 6. Test filterRowsByPerspectiveAndOutcome
{
  const rows = [
    { rival: 'A', is_home: true, ah: '0.5', team_ah: 0.5, team_role: 'FAV', ah_cover: 'COVER', ou_res: 'OVER', is_common_all: true, is_similar_ah: true },
    { rival: 'B', is_home: false, ah: '0.25', team_ah: -0.25, team_role: 'DOG', ah_cover: 'NO_COVER', ou_res: 'UNDER', is_common_all: false, is_similar_ah: false },
    { rival: 'C', is_home: true, ah: '1', team_ah: 1, team_role: 'FAV', ah_cover: 'NO_COVER', ou_res: 'UNDER', is_common_all: true, is_similar_ah: false },
  ];
  assert.equal(H.filterRowsByPerspectiveAndOutcome(rows, { roleFilter: 'FAV' }).length, 2);
  assert.equal(H.filterRowsByPerspectiveAndOutcome(rows, { roleFilter: 'DOG' }).length, 1);
  assert.equal(H.filterRowsByPerspectiveAndOutcome(rows, { outcomeFilter: 'COVER' }).length, 1);
  assert.equal(H.filterRowsByPerspectiveAndOutcome(rows, { outcomeFilter: 'NO_COVER' }).length, 2);
  assert.equal(H.filterRowsByPerspectiveAndOutcome(rows, { outcomeFilter: 'OVER' }).length, 1);
  assert.equal(H.filterRowsByPerspectiveAndOutcome(rows, { outcomeFilter: 'UNDER' }).length, 2);
}

// 7. Test findCommonBetweenSides, renderTabTeams & renderTabH2hHistory
{
  const matchesA = [
    { match_id: '1', date: '2026-11-16', league_id: '2872', venue: 'home', is_home: true, home_team: 'Gamba Osaka', away_team: 'Shimizu S-Pulse', rival: 'Shimizu S-Pulse', score: '4:0', wdl: 'W', ah: '2', team_ah: 2, team_role: 'FAV', ou: '3.5', ou_res: 'OVER', goals_for: 4, goals_against: 0, ah_eval: { code: 'COVER' } },
    { match_id: '2', date: '2026-11-01', league_id: '2872', venue: 'away', is_home: false, home_team: 'FC Tokyo', away_team: 'Gamba Osaka', rival: 'FC Tokyo', score: '2:2', wdl: 'D', ah: '0.25', team_ah: -0.25, team_role: 'DOG', ou: '3.25', ou_res: 'OVER', goals_for: 2, goals_against: 2, ah_eval: { code: 'COVER' } },
  ];
  const matchesB = [
    { match_id: '3', date: '2026-11-10', league_id: '2872', venue: 'away', is_home: false, home_team: 'Shimizu S-Pulse', away_team: 'Tokyo Verdy', rival: 'Shimizu S-Pulse', score: '2:1', wdl: 'L', ah: '0.25', team_ah: -0.25, team_role: 'DOG', ou: '3.25', ou_res: 'UNDER', goals_for: 1, goals_against: 2, ah_eval: { code: 'NO_COVER' } },
  ];
  const common = H.findCommonBetweenSides(matchesA, matchesB);
  assert.equal(common.pairs.length, 1);
  assert.equal(common.pairs[0].rival, 'Shimizu S-Pulse');

  H.setStateForTest({
    ahViewMode: 'team',
    data: {
      match_id: '3114552',
      target: {
        match_id: '3114552',
        home: 'Gamba Osaka',
        away: 'Tokyo Verdy',
        date: '2026-11-22',
        ah: '0.5',
        home_target_ah: 0.5,
        ou: '3.25',
        score: '?:?',
      },
      selectable_teams: [
        { name: 'Gamba Osaka', role: 'target_home', count: 2 },
        { name: 'Tokyo Verdy', role: 'target_away', count: 1 },
        { name: 'Shimizu S-Pulse', role: 'common_rival', count: 2 },
      ],
      common_rivals: [{ rival: 'Shimizu S-Pulse' }],
      h2h_history: [
        {
          match_id: '601',
          date: '2025-10-10',
          short_date: '10/10',
          year: '2025',
          league: 'J-League',
          home_team: 'Gamba Osaka',
          away_team: 'Tokyo Verdy',
          is_same_stadium: true,
          score: '2:1',
          wdl_local: 'W',
          ah: '0.25',
          home_persp_ah: 0.25,
          ah_delta_vs_today: 0.25,
          ah_mov_dir_vs_today: 'SUBE',
          ah_movement_vs_today: '0.25 → 0.5',
          ah_delta_vs_prev: 0.5,
          cover_own: 'COVER',
          cover_today: 'COVER',
          ou: '2.5',
          ou_delta_vs_today: 0.75,
          ou_mov_dir_vs_today: 'SUBE',
          ou_movement_vs_today: '2.5 → 3.25',
          ou_res: 'OVER',
          ou_res_vs_today: 'UNDER',
        },
        {
          match_id: '600',
          date: '2024-05-03',
          short_date: '03/05',
          year: '2024',
          league: 'J-League',
          home_team: 'Tokyo Verdy',
          away_team: 'Gamba Osaka',
          is_same_stadium: false,
          score: '1:0',
          wdl_local: 'L',
          ah: '0.25',
          home_persp_ah: -0.25,
          ah_delta_vs_today: 0.75,
          ah_mov_dir_vs_today: 'SUBE',
          ah_movement_vs_today: '-0.25 → 0.5',
          ah_delta_vs_prev: null,
          cover_own: 'NO_COVER',
          cover_today: 'NO_COVER',
          ou: '2.75',
          ou_delta_vs_today: 0.5,
          ou_mov_dir_vs_today: 'SUBE',
          ou_movement_vs_today: '2.75 → 3.25',
          ou_res: 'UNDER',
          ou_res_vs_today: 'UNDER',
        },
      ],
      row0: {
        candidate: { home: 'Gremio (W)', away: 'Brasil Farroupilha (W)', ah_real: '3.25', ou_line: '3.75' },
        prev_home: {
          date: '2026-10-24',
          home_team: 'Gremio (W)',
          away_team: 'EC Juventude (W)',
          score: '2:1',
          ah: '1.25',
          cover_result: 'HALF_LOSS',
          ou_movement: '2.5 → 3.75',
          ou_res: 'OVER',
        },
        prev_away: {
          date: '2026-10-18',
          home_team: 'EC Juventude (W)',
          away_team: 'Brasil Farroupilha (W)',
          score: '4:1',
          ah: '2',
          cover_result: 'NO_COVER',
          ou_movement: '3 → 3.75',
          ou_res: 'OVER',
        },
        h2h_stadium: { date: '2025-11-01', score: '1:0', movement: '2.5 → 3.25', ou: '3.5', ou_res: 'UNDER' },
        h2h_general: { date: '2025-10-31', score: '0:2', movement: '-2.5 → 3.25', ou: '3.25', ou_res: 'UNDER' },
        h2h_col3: null,
      },
      tables: {
        home_venue: [
          {
            match_id: '701',
            date: '2026-10-24',
            short_date: '24/10/26',
            league_id: '2072',
            same_league: true,
            is_home: true,
            rival: 'EC Juventude (W)',
            rival_norm: 'ec juventude w',
            score: '2:1',
            wdl: 'W',
            ah: '1.25',
            team_ah: 1.25,
            team_role: 'FAV',
            ah_cover: 'NO_COVER',
            ah_cover_detail: 'HALF_LOSS',
            ou: '2.5',
            ou_res: 'OVER',
            is_common_all: true,
          },
        ],
        home_all: [],
        away_venue: [
          {
            match_id: '702',
            date: '2026-10-18',
            short_date: '18/10/26',
            league_id: '2072',
            same_league: true,
            is_home: false,
            rival: 'EC Juventude (W)',
            rival_norm: 'ec juventude w',
            score: '4:1',
            wdl: 'L',
            ah: '2',
            team_ah: -2,
            team_role: 'DOG',
            ah_cover: 'NO_COVER',
            ah_cover_detail: 'NO_COVER',
            ou: '3',
            ou_res: 'OVER',
            is_common_all: true,
          },
        ],
        away_all: [],
      },
    },
    comparator: {
      A: { teamName: 'Gamba Osaka', venue: 'all', data: { matches: matchesA }, loading: false, error: null },
      B: { teamName: 'Tokyo Verdy', venue: 'all', data: { matches: matchesB }, loading: false, error: null },
      roleFilter: 'all',
      onlyCommonAB: false,
      searchTeam: '',
      showMirror: true,
      customCol3: null,
      customCol3Loading: false,
    },
  });

  // 7a. Resumen superior estilo Pre-Cacheo (11 columnas en fila unica + subfila Stats inline)
  H.renderRow0();
  assert.ok(row0ContainerEl.innerHTML.includes('fc-pc0-table'), 'Resumen debe usar tabla horizontal estilo Pre-Cacheo');
  const pc0ThCount = (row0ContainerEl.innerHTML.split('<tbody>')[0].match(/<th[\s>]/g) || []).length;
  assert.equal(pc0ThCount, 11, 'Tabla resumen estilo Pre-Cacheo debe tener 11 columnas');
  assert.ok(row0ContainerEl.innerHTML.includes('Prev Home') && row0ContainerEl.innerHTML.includes('H2H Col3') && row0ContainerEl.innerHTML.includes('Ind. Visitante'), 'Faltan cabeceras estilo Pre-Cacheo en resumen');
  assert.ok(row0ContainerEl.innerHTML.includes('4:1') && !row0ContainerEl.innerHTML.includes('1:4'), 'Marcador de EC Juventude vs Brasil Farroupilha debe ser 4:1 sin invertir');
  assert.ok(row0ContainerEl.innerHTML.includes('fc-pc0-score is-loss'), 'Brasil Farroupilha perdio 4:1 y no cubrio -> clase roja is-loss');
  assert.ok(row0ContainerEl.innerHTML.includes('fc-pc0-stats-row') && row0ContainerEl.innerHTML.includes('data-pc0-key="prev_home"'), 'Tabla resumen debe incluir botones Stats por celda y subfila inline');

  // 7b. Tab 1 estilo Pre-Cacheo: filas tintadas, 9 columnas, AH y O/U coloreados, botones masivos y 3 slots inline
  const tablesHtml = H.renderTabTables();
  assert.ok(tablesHtml.includes('fc-toolbar-clean'), 'Tab 1 debe usar barra limpia de filtros');
  assert.ok(tablesHtml.includes('id="fc-filter-role"') && tablesHtml.includes('id="fc-filter-outcome"'), 'Faltan selects limpios de rol y pick');
  assert.ok(/id="fc-filter-same-league"[^>]*checked/.test(tablesHtml), 'Checkbox #fc-filter-same-league debe estar checked por defecto');
  assert.ok(tablesHtml.includes('fc-pc-panel') && tablesHtml.includes('fc-pc-table'), 'Tab 1 debe usar paneles y tablas estilo Pre-Cacheo');
  assert.ok(tablesHtml.includes('fc-pc-result-W') && tablesHtml.includes('2:1'), 'Filas deben llevar tinte W/D/L y marcador real 2:1');
  assert.ok(tablesHtml.includes('fc-cell-cov is-HALF_LOSS') && tablesHtml.includes('fc-cell-ou is-OVER'), 'Celdas AH y O/U deben ir coloreadas segun superado/no superado');
  assert.ok(tablesHtml.includes('vs Vis') && tablesHtml.includes('vs Loc') && tablesHtml.includes('Ver Todo'), 'Deben existir acciones estilo Pre-Cacheo (vs Vis, vs Loc, Ver Todo)');
  assert.ok(tablesHtml.includes('fc-pc-detail-row') && tablesHtml.includes('match-stats-slot') && tablesHtml.includes('col3-slot') && tablesHtml.includes('mov-slot'), 'Tab 1 debe incluir subfila con los 3 slots inline Pre-Cacheo');
  assert.ok(tablesHtml.includes('fc-pc-summary') && tablesHtml.includes('V 1') && tablesHtml.includes('E 0') && tablesHtml.includes('D 0'), 'Pie de tabla debe mostrar resumen V/E/D estilo Pre-Cacheo');
  const thCount = (tablesHtml.split('<tbody>')[0].match(/<th[\s>]/g) || []).length;
  assert.equal(thCount, 9, 'Cada tabla principal estilo Pre-Cacheo debe tener exactamente 9 columnas');

  const teamsHtml = H.renderTabTeams();
  assert.ok(teamsHtml.includes('fc-vs-card'), 'Debe renderizar tarjeta VS');
  assert.ok(teamsHtml.includes('Espejo Directo: Frente a los Mismos Rivales'), 'Debe renderizar espejo A vs B');
  assert.ok(teamsHtml.includes('fc-ou-pill is-OVER') && teamsHtml.includes('fc-ou-pill is-UNDER'), 'O/U en comparador no debe ir fijo en is-SIN_DATO');
  assert.ok(teamsHtml.includes('fc-cell-cov is-COVER') && teamsHtml.includes('fc-cell-cov is-NO_COVER'), 'Comparador debe colorear celdas Cov');
  assert.ok(teamsHtml.includes('fc-cell-ou is-OVER') && teamsHtml.includes('fc-cell-ou is-UNDER'), 'Comparador debe colorear celdas O/U');
  assert.ok(/id="fc-comp-same-league"[^>]*checked/.test(teamsHtml), 'Checkbox #fc-comp-same-league debe estar checked por defecto');
  assert.ok(teamsHtml.includes('→A') && teamsHtml.includes('→B'), 'Deben existir micro-botones ->A y ->B');

  const commonMiniHtml = H.renderCommonSideMiniTable(matchesA, 'home', 'A');
  assert.ok(commonMiniHtml.includes('fc-cell-cov is-COVER') && commonMiniHtml.includes('fc-cell-ou is-OVER') && commonMiniHtml.includes('<tr class="fc-stats-subrow"'), 'Mini tabla de Comunes debe colorear celdas e incluir subfila stats');

  const h2hHtml = H.renderTabH2hHistory();
  assert.ok(h2hHtml.includes('fc-h2h-hero'), 'Debe renderizar tarjetas hero H2H');
  assert.ok(h2hHtml.includes('2025') && h2hHtml.includes('2024'), 'Debe mostrar anos historicos');
  assert.ok(h2hHtml.includes('Mismo Estadio') && h2hHtml.includes('Invertido'), 'Debe distinguir Mismo Estadio vs Invertido');
  assert.ok(h2hHtml.includes('0.25 → 0.5') && h2hHtml.includes('is-SUBE'), 'Debe renderizar movimientos AH vs hoy');
  assert.ok(h2hHtml.includes('fc-cell-cov is-COVER') && h2hHtml.includes('fc-cell-ou is-UNDER') && h2hHtml.includes('<tr class="fc-stats-subrow"'), 'Tabla H2H debe colorear celdas e incluir subfila stats');

  const movHtml = H.renderMovSlotHtml({
    stadium: { date: '2025-10-10', score: '2:1', ah: '0.25', ou: '2.5', movement: '0.25 → 0.5', movement_dir: 'SUBE', delta_ah: 0.25, ou_movement: '2.5 → 3.25', ou_dir: 'SUBE', delta_ou: 0.75, cover: true },
    history: [{ year: '2025', same_stadium: true, score: '2:1', ah: '0.25', delta_ah: 0.25, ou: '2.5' }],
  }, { homeTeam: 'Gamba Osaka', awayTeam: 'Tokyo Verdy' });
  assert.ok(movHtml.includes('fc-mov-slot-box') && movHtml.includes('Historial H2H año a año'));
}

// 8. Test filtro persistente Misma liga en Tab 1 (venue + all) y Comparador Tab 2
{
  const league2072Row = {
    match_id: '801', date: '2026-11-10', short_date: '10/11', league_id: '2072', same_league: true,
    is_home: true, home_team: 'Gremio (W)', away_team: 'Juventude (W)', rival: 'Juventude (W)',
    score: '2:0', wdl: 'W', ah: '1', team_ah: 1, team_role: 'FAV', ah_cover: 'COVER', ah_cover_detail: 'COVER', ou: '2.5', ou_res: 'UNDER',
  };
  const otherCupRow = {
    match_id: '802', date: '2026-11-01', short_date: '01/11', league_id: '9999', same_league: false,
    is_home: true, home_team: 'Gremio (W)', away_team: 'Equipo Copa Extranjera', rival: 'Equipo Copa Extranjera',
    score: '1:1', wdl: 'D', ah: '0.5', team_ah: 0.5, team_role: 'FAV', ah_cover: 'NO_COVER', ah_cover_detail: 'NO_COVER', ou: '2.5', ou_res: 'UNDER',
  };
  const compRowOtherLeague = {
    match_id: '803', date: '2026-10-20', league_id: '9999', venue: 'home', is_home: true,
    home_team: 'Gremio (W)', away_team: 'Rival Otra Copa', rival: 'Rival Otra Copa',
    score: '3:0', wdl: 'W', ah: '1', team_ah: 1, team_role: 'FAV', ou: '2.5', ou_res: 'OVER', ah_eval: { code: 'COVER' },
  };
  const compRowSameLeague = {
    match_id: '804', date: '2026-10-15', league_id: '2072', venue: 'home', is_home: true,
    home_team: 'Gremio (W)', away_team: 'Juventude (W)', rival: 'Juventude (W)',
    score: '2:1', wdl: 'W', ah: '0.75', team_ah: 0.75, team_role: 'FAV', ou: '2.5', ou_res: 'OVER', ah_eval: { code: 'HALF_WIN' },
  };

  H.setStateForTest({
    filters: { scope: 'venue', sameLeagueOnly: true },
    data: {
      match_id: '3115800',
      target: { match_id: '3115800', home: 'Gremio (W)', away: 'Brasil Farroupilha (W)', league_id: '2072', ah: '3.25', ou: '3.75', date: '2026-11-22', score: '?:?' },
      selectable_teams: [{ name: 'Gremio (W)', role: 'target_home', count: 2 }],
      common_rivals: [],
      h2h_history: [],
      tables: {
        home_venue: [league2072Row, otherCupRow],
        home_all: [league2072Row, otherCupRow],
        away_venue: [],
        away_all: [],
      },
    },
    comparator: {
      sameLeagueOnly: true,
      A: { teamName: 'Gremio (W)', venue: 'all', data: { matches: [compRowSameLeague, compRowOtherLeague] }, loading: false, error: null },
      B: { teamName: 'Brasil Farroupilha (W)', venue: 'all', data: { matches: [] }, loading: false, error: null },
    },
  });

  const htmlVenueSame = H.renderTabTables();
  assert.ok(htmlVenueSame.includes('Juventude (W)') && !htmlVenueSame.includes('Equipo Copa Extranjera'), 'Con Misma liga activa (Casa/Fuera) debe ocultar otras ligas');

  H.setStateForTest({ filters: { scope: 'all', sameLeagueOnly: true } });
  const htmlAllSame = H.renderTabTables();
  assert.ok(htmlAllSame.includes('Juventude (W)') && !htmlAllSame.includes('Equipo Copa Extranjera'), 'Cambiar a Todas NO debe desmarcar Misma liga ni mostrar otras ligas');

  H.setStateForTest({ filters: { scope: 'all', sameLeagueOnly: false } });
  const htmlAllUnchecked = H.renderTabTables();
  assert.ok(htmlAllUnchecked.includes('Equipo Copa Extranjera'), 'Solo cuando se desmarca manualmente Misma liga deben mostrarse otras ligas');
  assert.ok(!/id="fc-filter-same-league"[^>]*checked/.test(htmlAllUnchecked), 'Cuando se desmarca, el input debe renderizarse unchecked');

  const compSameHtml = H.renderTabTeams();
  assert.ok(compSameHtml.includes('Juventude (W)') && !compSameHtml.includes('Rival Otra Copa'), 'Comparador con Misma liga activa debe filtrar por league_id 2072');

  H.setStateForTest({ comparator: { sameLeagueOnly: false } });
  const compAllHtml = H.renderTabTeams();
  assert.ok(compAllHtml.includes('Rival Otra Copa'), 'Comparador debe mostrar otras ligas al desmarcar Misma liga');
}

// 9. Test tarjeta de Ataques Peligrosos y Estadisticas replicando estilo Pre-Cacheo
{
  const cardHtml = H.buildPreCacheoStatsCardHtml({
    statsList: [
      { label: 'Tiros totales', home: '14', away: '8' },
      { label: 'Tiros a puerta', home: '6', away: '3' },
      { label: 'Ataques totales', home: '98', away: '75' },
      { label: 'Ataques peligrosos', home: '62', away: '29' },
      { label: 'Córners', home: '7', away: '4' },
    ],
    homeTeam: 'Gremio (W)',
    awayTeam: 'EC Juventude (W)',
    date: '2026-10-24',
    score: '2:1',
    ah: '1.25',
    ou: '2.5',
    leagueId: '2072',
    homeRed: 0,
    awayRed: 1,
    showHideBtn: true,
    showDualBtn: true,
  });

  assert.ok(cardHtml.includes('fc-pc-stats-card') && cardHtml.includes('is-has-red'), 'Tarjeta stats debe incluir borde roja cuando hay expulsion');
  assert.ok(cardHtml.includes('ESTADÍSTICAS DEL PARTIDO'), 'Debe replicar cabecera de Pre-Cacheo');
  assert.ok(cardHtml.includes('LIGA 2072'), 'Debe mostrar pildora LIGA');
  assert.ok(cardHtml.includes('2 - 1') && cardHtml.includes('FT') && cardHtml.includes('AH') && cardHtml.includes('GOLES'), 'Debe replicar cajas centrales FT, AH y GOLES');
  assert.ok(cardHtml.includes('⚽') && cardHtml.includes('🎯') && cardHtml.includes('📊') && cardHtml.includes('⚡') && cardHtml.includes('🚩') && cardHtml.includes('🟥'), 'Debe incluir los 6 iconos Pre-Cacheo centrados');
  assert.ok(cardHtml.includes('fc-pc-stat-row is-danger') && cardHtml.includes('data-stat-name="Ataques peligrosos"'), 'Debe resaltar fila de Ataques peligrosos');
  assert.ok(cardHtml.includes('fc-pc-stat-val is-win">62</span>') && cardHtml.includes('fc-pc-stat-val is-loss">29</span>'), 'Debe colorear en verde al superior y en rojo al inferior igual que Pre-Cacheo');
  assert.ok(cardHtml.includes('🟥 ROJA (0-1)') && cardHtml.includes('is-red-on">1</span>'), 'Debe renderizar alerta y fila de tarjetas rojas');

  const dualSlotHtml = H.renderStatsSlotHtml({
    stats: [{ name: 'Dangerous Attacks', home: '55', away: '40' }],
    ou_line: '3.0',
    ah_line: '0.5',
  }, { homeTeam: 'A', awayTeam: 'B', score: '1:0', date: '2026-11-01', ah: '0.5', ou: '3.0' });
  assert.ok(dualSlotHtml.includes('fc-pc-stats-card') && dualSlotHtml.includes('Ataques peligrosos'), 'Inspector Dual debe usar el mismo formato Pre-Cacheo');
}

// 10. Test tarjetas Col3 / Mov / Comparador a la Carta / Historial Rival inline estilo Pre-Cacheo
{
  const col3Html = H.buildPreCacheoCol3CardHtml({
    h2h_col3: {
      status: 'found',
      condition: 'inversa',
      date: '2026-09-10',
      h2h_home_team_name: 'EC Juventude (W)',
      h2h_away_team_name: 'Rival Común FC',
      goles_home: 2,
      goles_away: 0,
      handicap: '0.5',
      ou: '2.5',
      league_id: '2072',
      direct_match: { date: '2026-04-01', h2h_home_team_name: 'Rival Común FC', h2h_away_team_name: 'EC Juventude (W)', goles_home: 1, goles_away: 1, handicap: '-0.25' },
    },
  }, { homeTeam: 'Gremio (W)', awayTeam: 'EC Juventude (W)', role: 'home' }, 'latest', 'k1');
  assert.ok(col3Html.includes('Rival de') && col3Html.includes('FT') && col3Html.includes('AH') && col3Html.includes('data-fc-col3-variant') && col3Html.includes('data-fc-nested-stats="1"'), 'Tarjeta Col3 debe replicar estilo Pre-Cacheo con variantes Directa/Inversa y boton stats');

  const movCardHtml = H.buildPreCacheoMovCardHtml({
    stadium: { date: '2025-11-01', score: '1:0', ah: '0.5', movement: 'SUBE', cover: true, ou_movement: '2.5 → 3.25', ou_res: 'OVER' },
    general: { date: '2025-05-10', score: '2:2', ah: '-0.25', movement: 'IGUAL', cover: false },
    history: [{ year: '2025', same_stadium: true, score: '1:0', ah: '0.5', delta_ah: 0.25, ou: '2.5' }],
  }, { homeTeam: 'Gremio (W)', awayTeam: 'EC Juventude (W)', ah: '1.25' });
  assert.ok(movCardHtml.includes('MISMO ESTADIO') && movCardHtml.includes('ESTADIO DIFERENTE') && movCardHtml.includes('↑ Sube HA'), 'Tarjeta Mov debe replicar bloques Pre-Cacheo');

  const pairHtml = H.buildCustomPairCardHtml({
    status: 'found', date: '2026-08-20', match_id: '9911',
    h2h_home_team_name: 'Juventude (W)', h2h_away_team_name: 'Brasil Farroupilha (W)',
    goles_home: 3, goles_away: 1, handicap: '1', ou: '3.0',
  }, 'Juventude (W)', 'Brasil Farroupilha (W)', 'Gremio (W)', 'Brasil Farroupilha (W)');
  assert.ok(pairHtml.includes('H2H DIRECTO') && pairHtml.includes('3:1') && pairHtml.includes('data-fc-nested-stats="1"'), 'Tarjeta Comparativa a la Carta debe incluir H2H DIRECTO y boton Stats');

  H.setStateForTest({
    inlineCompare: {
      open: true, teamA: 'Juventude (W)', teamB: 'Brasil Farroupilha (W)', loading: false, error: null,
      result: { h2h_col3: { status: 'found', date: '2026-08-20', h2h_home_team_name: 'Juventude (W)', h2h_away_team_name: 'Brasil Farroupilha (W)', goles_home: 3, goles_away: 1, handicap: '1' } },
    },
    inlineHistory: {
      open: true, compareMode: true,
      A: {
        teamName: 'Juventude (W)', oppName: 'Brasil Farroupilha (W)', venue: 'all', limit: 10, sameLeagueOnly: true, search: '', loading: false, error: null,
        data: { matches: [{ match_id: '501', date: '2026-10-10', league_id: '2072', is_home: true, home_team: 'Juventude (W)', away_team: 'Caxias', rival: 'Caxias', score: '2:0', wdl: 'W', ah: '0.5', team_ah: 0.5, ou: '2.5', ou_res: 'UNDER', ah_eval: { code: 'COVER' } }] },
      },
      B: {
        teamName: 'Brasil Farroupilha (W)', oppName: 'Juventude (W)', venue: 'all', limit: 10, sameLeagueOnly: true, search: '', loading: false, error: null,
        data: { matches: [{ match_id: '502', date: '2026-10-05', league_id: '2072', is_home: false, home_team: 'Caxias', away_team: 'Brasil Farroupilha (W)', rival: 'Caxias', score: '3:0', wdl: 'L', ah: '1.5', team_ah: -1.5, ou: '2.75', ou_res: 'OVER', ah_eval: { code: 'NO_COVER' } }] },
      },
    },
  });

  const zoneHtml = H.renderInlineCompareZone();
  assert.ok(zoneHtml.includes('Comparar equipos · Col3') && zoneHtml.includes('id="fc-pc-sel-a"') && zoneHtml.includes('id="fc-pc-sel-b"'), 'Debe renderizar comparativa a la carta debajo de las tablas');
  assert.ok(zoneHtml.includes('HISTORIAL RIVAL') && zoneHtml.includes('fc-th-grid is-dual'), 'Debe renderizar Historial Rival en vista dual lado a lado');
  assert.ok(zoneHtml.includes('data-fc-th-league="A" checked') && zoneHtml.includes('data-fc-th-league="B" checked'), 'Misma liga debe estar marcada por defecto en ambos paneles de Historial Rival');
  assert.ok(zoneHtml.includes('fc-cell-cov is-COVER') && zoneHtml.includes('fc-cell-cov is-NO_COVER'), 'Tablas de Historial Rival deben colorear cobertura AH y O/U');
}

console.log('OK: test_ficha_completa_ui.cjs superado al 100%');
