(function () {
    'use strict';

    const cfg = window.TRIANGULACION_CONFIG || {};
    const state = {
        matchId: String(cfg.matchId || '').trim(),
        alDia: cfg.initialAlDia !== false,
        sameLeague: cfg.initialSameLeague !== false,
        wideWindow: Boolean(cfg.initialWideWindow),
        lens: cfg.initialLens || 'both',
        payload: null,
        loading: false,
        directLayer: 'totales',
        mirrorHomeLayer: 'totales',
        mirrorAwayLayer: 'totales',
        homeMatchTab: 'totales',
        awayMatchTab: 'totales',
    };

    function escHtml(v) {
        return String(v === undefined || v === null ? '' : v)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function fmtNum(v, decimals = 2) {
        if (v === undefined || v === null || Number.isNaN(Number(v))) return '-';
        return Number(v).toFixed(decimals);
    }

    function fmtSigned(v, decimals = 2, suffix = '') {
        if (v === undefined || v === null || Number.isNaN(Number(v))) return '-';
        const n = Number(v);
        const sign = n > 0 ? '+' : '';
        return `${sign}${n.toFixed(decimals)}${suffix}`;
    }

    function fmtPct(v) {
        if (v === undefined || v === null || Number.isNaN(Number(v))) return '-';
        return `${Number(v).toFixed(0)}%`;
    }

    function renderDots(score5) {
        const s = Math.max(0, Math.min(5, Number(score5) || 0));
        let dots = '';
        for (let i = 1; i <= 5; i += 1) {
            dots += `<span class="tri-dot ${i <= s ? 'is-on' : ''}"></span>`;
        }
        return `<span class="tri-score-dots" title="Puntuación ${s}/5">${dots}<span class="tri-score-num">${s}/5</span></span>`;
    }

    function renderAhChip(m) {
        if (!m || !m.ah || m.ah === '-') return '<span class="text-muted">—</span>';
        const code = (m.ah_eval && m.ah_eval.collapsed) || 'SIN_DATO';
        const short = (m.ah_eval && m.ah_eval.short) || '';
        const cls = code === 'COVER' ? 'is-cover' : (code === 'NO_COVER' ? 'is-nocover' : 'is-push');
        return `<span class="cr-ah-chip ${cls}"><span class="cr-ah-prefix">AH</span>${escHtml(m.ah)}${short ? ` <span>${escHtml(short)}</span>` : ''}</span>`;
    }

    function renderOuChip(m) {
        if (!m || !m.ou || m.ou === '-') {
            const g = (m && typeof m.total_goals === 'number') ? `${m.total_goals}g` : '—';
            return `<span class="cr-ou-chip">${escHtml(g)}</span>`;
        }
        const res = m.ou_res || 'SIN_DATO';
        const cls = res === 'OVER' ? 'is-over' : (res === 'UNDER' ? 'is-under' : 'is-push');
        const mark = { OVER: ' Over', UNDER: ' Under', PUSH: ' Nulo' }[res] || ' s/d';
        return `<span class="cr-ou-chip ${cls}">${escHtml(m.ou)}${mark}</span>`;
    }

    function renderMatchCell(m) {
        if (!m) return '<td class="cr-td-team text-center text-muted">—</td>';
        const isHome = m.venue === 'home' || m.is_home;
        const venueCls = isHome ? 'is-home' : 'is-away';
        const venueChar = isHome ? 'H' : 'V';
        const wdlCls = m.wdl === 'W' ? 'is-W' : (m.wdl === 'D' ? 'is-D' : (m.wdl === 'L' ? 'is-L' : 'is-N'));
        const hTeam = m.home_team || '-';
        const aTeam = m.away_team || '-';
        return `
            <td class="cr-td-team">
                <div class="cr-match-cell">
                    <div class="cr-match-scoreboard">
                        <span class="cr-match-team is-home-side ${isHome ? 'is-focus' : ''}" title="${escHtml(hTeam)}">${escHtml(hTeam)}</span>
                        <span class="cr-score-pill ${wdlCls}">${escHtml(m.score || '-')}</span>
                        <span class="cr-match-team is-away-side ${!isHome ? 'is-focus' : ''}" title="${escHtml(aTeam)}">${escHtml(aTeam)}</span>
                    </div>
                    <div class="cr-match-sub">
                        <div class="cr-meta">
                            <span class="cr-venue ${venueCls}" title="${isHome ? 'Casa' : 'Fuera'}">${venueChar}</span>
                            <span class="cr-date">${escHtml(m.short_date || m.date || '-')}</span>
                        </div>
                        <div class="cr-ah-wrap" style="gap:4px;">
                            ${renderOuChip(m)}
                            ${renderAhChip(m)}
                        </div>
                    </div>
                </div>
            </td>
        `;
    }

    // -----------------------------------------------------------------------
    // Actualización de cabecera y controles
    // -----------------------------------------------------------------------
    function applyLens(lens) {
        state.lens = lens;
        document.body.classList.remove('tri-lens-ah', 'tri-lens-ou');
        if (lens === 'ah') document.body.classList.add('tri-lens-ah');
        else if (lens === 'ou') document.body.classList.add('tri-lens-ou');

        document.querySelectorAll('[data-tri-lens]').forEach((btn) => {
            btn.classList.toggle('is-active', btn.dataset.triLens === lens);
        });
    }

    function updateFilterControls(payload) {
        const aldiaBtn = document.getElementById('tri-toggle-aldia');
        const aldiaLbl = document.getElementById('tri-aldia-label');
        if (aldiaBtn && aldiaLbl) {
            aldiaBtn.classList.toggle('is-live', state.alDia);
            aldiaBtn.classList.toggle('is-live-off', !state.alDia);
            aldiaLbl.textContent = state.alDia ? '🔄 Al día: ACTIVO' : '📷 Foto histórica';
        }

        const leagueBtn = document.getElementById('tri-toggle-league');
        const leagueLbl = document.getElementById('tri-league-label');
        if (leagueBtn && leagueLbl) {
            leagueBtn.classList.toggle('is-active', state.sameLeague);
            leagueLbl.textContent = state.sameLeague ? 'Liga actual: SÍ' : 'Todas las ligas';
        }

        const wideBtn = document.getElementById('tri-toggle-wide');
        const wideLbl = document.getElementById('tri-wide-label');
        const anyLow = Boolean(payload && payload.filters && payload.filters.any_low_sample);
        if (wideBtn && wideLbl) {
            wideBtn.classList.toggle('is-active', state.wideWindow);
            wideBtn.classList.toggle('is-needed', !state.wideWindow && anyLow);
            wideLbl.textContent = state.wideWindow ? 'Ventana: Ampliada (>6m)' : (anyLow ? '⚠️ Ampliar ventana (>6m)' : 'Ventana: ≤6 meses');
        }

        const copyBtn = document.getElementById('tri-btn-copy');
        if (copyBtn) {
            copyBtn.disabled = !(payload && payload.clipboard_text);
        }
    }

    function updateTopHeader(payload) {
        const t = (payload && payload.target) || {};
        const f = (payload && payload.filters) || {};

        const titleEl = document.getElementById('tri-teams-title');
        if (titleEl) {
            const hRank = t.home_rank ? `<span class="tri-rank-tag">#${escHtml(t.home_rank)}</span>` : '';
            const aRank = t.away_rank ? `<span class="tri-rank-tag">#${escHtml(t.away_rank)}</span>` : '';
            titleEl.innerHTML = `${escHtml(t.home || 'Local')} ${hRank} <span style="color:#64748b;font-weight:500;">vs</span> ${escHtml(t.away || 'Visitante')} ${aRank}`;
        }

        const metaEl = document.getElementById('tri-match-meta');
        if (metaEl) {
            const modeChip = f.al_dia
                ? `<span style="color:#6ee7b7;font-weight:700;">Corte Al día (${escHtml(f.cutoff_date || 'hoy')})</span>`
                : `<span style="color:#fcd34d;font-weight:700;">Foto histórica</span>`;
            metaEl.innerHTML = `
                <span><i class="fa-solid fa-trophy me-1"></i>${escHtml(t.league_name || '-')}</span>
                <span>·</span>
                <span><i class="fa-regular fa-calendar me-1"></i>${escHtml(t.date || '-')}</span>
                <span>·</span>
                <span>ID ${escHtml(t.match_id || state.matchId)}</span>
                <span>·</span>
                ${modeChip}
            `;
        }

        const oddsEl = document.getElementById('tri-odds-pills');
        if (oddsEl) {
            const favLbl = t.fav_side === 'home' ? 'Fav Local' : (t.fav_side === 'away' ? 'Fav Vis.' : 'PK');
            oddsEl.innerHTML = `
                <span class="tri-odd-pill is-ah" title="${escHtml(favLbl)}">AH ${escHtml(t.ah || '-')} <small style="opacity:.8">(${escHtml(favLbl)})</small></span>
                <span class="tri-odd-pill is-ou">O/U ${escHtml(t.ou || '-')}</span>
            `;
        }

        document.title = `🧠 ${t.home || 'Local'} vs ${t.away || 'Visitante'} · Triangulación`;
    }

    // -----------------------------------------------------------------------
    // Fila 1: Panel de Veredicto Automático (Hándicap | Goles O/U)
    // -----------------------------------------------------------------------
    function renderVerdictPanel(payload) {
        const ah = payload.verdict_ah || {};
        const ou = payload.verdict_ou || {};
        const t = payload.target || {};

        const renderBadges = (badges) => {
            if (!Array.isArray(badges) || !badges.length) return '';
            return `<div class="tri-badges-row">${badges.map((b) => (
                `<span class="tri-badge ${escHtml(b.cls || 'is-blue')}" title="${escHtml(b.title || '')}">${escHtml(b.text)}</span>`
            )).join('')}</div>`;
        };

        const criteriaHtml = (ah.criteria || []).map((c) => `
            <div class="tri-crit-item ${c.passed ? 'is-pass' : 'is-fail'}">
                <span>${c.passed ? '✓' : '✗'} ${escHtml(c.label)}</span>
                <span class="tri-crit-val">${escHtml(c.value)}</span>
            </div>
        `).join('');

        const ouTot = ou.totales || {};
        const ouVen = ou.venue || {};

        return `
            <section class="tri-verdict-grid">
                <!-- Tarjeta izquierda: Hándicap -->
                <article class="tri-verdict-card tri-verdict-card--ah tri-ah-only ${escHtml(ah.tone || '')}">
                    <div class="tri-verdict-head">
                        <div class="tri-verdict-title">
                            <span>⚖️ Hándicap</span>
                            <span style="color:#64748b;font-weight:700;font-size:.76rem;">(${escHtml(t.ah || '-')})</span>
                        </div>
                        <div class="tri-verdict-right">
                            ${renderDots(ah.score_5)}
                            <span class="tri-verdict-pill ${escHtml(ah.pill_cls || 'is-neutral')}">${escHtml(ah.verdict_label || 'NO BET')}</span>
                        </div>
                    </div>

                    ${renderBadges(ah.badges)}

                    <div class="tri-reasons-box">
                        <div>• ${escHtml((ah.reasons && ah.reasons[0]) || '-')}</div>
                        <div>• ${escHtml((ah.reasons && ah.reasons[1]) || '-')}</div>
                    </div>

                    <div style="font-size:.69rem;font-weight:800;color:#475569;margin-top:2px;">
                        Checklist Col3 No Favorito (${escHtml(ah.dog_name || '-')}): ${Number(ah.dog_criteria_met || 0)}/4 criterios
                    </div>
                    <div class="tri-criteria-grid">${criteriaHtml}</div>
                </article>

                <!-- Tarjeta derecha: Goles O/U -->
                <article class="tri-verdict-card tri-verdict-card--ou tri-ou-only ${escHtml(ou.tone || '')}">
                    <div class="tri-verdict-head">
                        <div class="tri-verdict-title">
                            <span>⚽ Goles O/U</span>
                            <span style="color:#64748b;font-weight:700;font-size:.76rem;">(Línea ${escHtml(t.ou || '-')})</span>
                        </div>
                        <div class="tri-verdict-right">
                            ${renderDots(ou.score_5)}
                            <span class="tri-verdict-pill ${escHtml(ou.pill_cls || 'is-neutral')}">${escHtml(ou.verdict_label || 'NEUTRO')}</span>
                        </div>
                    </div>

                    ${renderBadges(ou.badges)}

                    <div class="tri-reasons-box">
                        <div>• ${escHtml((ou.reasons && ou.reasons[0]) || '-')}</div>
                        <div>• ${escHtml((ou.reasons && ou.reasons[1]) || '-')}</div>
                    </div>

                    <div class="tri-ou-mini-compare">
                        <div class="tri-ou-mini-box">
                            <span style="font-size:.65rem;font-weight:800;color:#64748b;text-transform:uppercase;">Últimos 10 Totales</span>
                            <div><strong>Supera &gt;${escHtml(t.ou || '-')}:</strong> ${escHtml(ouTot.str || '0/0')} (${fmtPct(ouTot.pct)})</div>
                            <div><strong>Media:</strong> ${fmtNum(ouTot.mean)}g · <strong>Mediana:</strong> ${fmtNum(ouTot.median)}g${ou.outlier_filtered ? ` · <strong>Recortada:</strong> ${fmtNum(ouTot.trimmed_mean)}g` : ''}</div>
                        </div>
                        <div class="tri-ou-mini-box">
                            <span style="font-size:.65rem;font-weight:800;color:#64748b;text-transform:uppercase;">Local / Visitante</span>
                            <div><strong>Supera &gt;${escHtml(t.ou || '-')}:</strong> ${escHtml(ouVen.str || '0/0')} (${fmtPct(ouVen.pct)})</div>
                            <div><strong>Media:</strong> ${fmtNum(ouVen.mean)}g · <strong>Mediana:</strong> ${fmtNum(ouVen.median)}g${ou.outlier_filtered ? ` · <strong>Recortada:</strong> ${fmtNum(ouVen.trimmed_mean)}g` : ''}</div>
                        </div>
                    </div>
                </article>
            </section>
        `;
    }

    // -----------------------------------------------------------------------
    // Fila 2: Radiografía Dual en Paralelo (Totales vs Local/Visitante)
    // -----------------------------------------------------------------------
    function renderTeamMiniRows(rows, targetOu) {
        if (!Array.isArray(rows) || !rows.length) {
            return '<div class="tri-empty-msg">Sin partidos en esta ventana/liga.</div>';
        }
        const body = rows.map((r) => {
            const vCls = r.venue === 'home' ? 'is-home' : 'is-away';
            const vChr = r.venue === 'home' ? 'H' : 'V';
            const wdlCls = r.wdl === 'W' ? 'tri-tone-pos' : (r.wdl === 'L' ? 'tri-tone-neg' : 'tri-tone-warn');
            return `
                <tr>
                    <td>${escHtml(r.short_date || r.date || '-')}</td>
                    <td><span class="cr-venue ${vCls}">${vChr}</span></td>
                    <td title="${escHtml(`${r.home_team} vs ${r.away_team}`)}">${escHtml(r.rival || '-')}</td>
                    <td class="${wdlCls}">${escHtml(r.score || '-')}</td>
                    <td class="tri-ah-only">${renderAhChip(r)}</td>
                    <td class="tri-ou-only">${renderOuChip(r)}</td>
                </tr>
            `;
        }).join('');
        return `
            <div style="overflow-x:auto;max-height:260px;overflow-y:auto;">
                <table class="tri-mini-matches-table">
                    <thead>
                        <tr>
                            <th>Fecha</th>
                            <th>C/F</th>
                            <th>Rival</th>
                            <th>Res</th>
                            <th class="tri-ah-only">AH</th>
                            <th class="tri-ou-only">O/U</th>
                        </tr>
                    </thead>
                    <tbody>${body}</tbody>
                </table>
            </div>
        `;
    }

    function renderTeamPanel(sideKey, teamObj, targetOu) {
        const isHome = sideKey === 'home';
        const venueTitle = isHome ? 'Solo Casa' : 'Solo Fuera';
        const activeTab = isHome ? state.homeMatchTab : state.awayMatchTab;

        const renderLayerRow = (label, m) => {
            const lowBadge = m.low_sample
                ? `<span class="tri-low-sample-inline">⚠️ Muestra baja (n=${m.n})${m.can_widen ? ` <button type="button" class="tri-widen-inline-btn" data-action="widen-window">+${m.wide_available_n - m.n} disp.</button>` : ''}</span>`
                : '';

            const ahPct = m.ah_cover_pct;
            const ahTone = ahPct === null ? '' : (ahPct >= 60 ? 'tri-tone-pos' : (ahPct <= 35 ? 'tri-tone-neg' : ''));
            const hoyTone = m.hoy_pct === null ? '' : (m.hoy_pct >= 60 ? 'tri-tone-pos' : (m.hoy_pct <= 35 ? 'tri-tone-neg' : ''));
            const ouTone = m.ou_over_today_pct === null ? '' : (m.ou_over_today_pct >= 60 ? 'tri-tone-pos' : (m.ou_over_today_pct <= 35 ? 'tri-tone-neg' : ''));
            const erDelta = m.exp_to_real_delta;
            const erTone = erDelta === null ? '' : (erDelta >= 0.4 ? 'tri-tone-pos' : (erDelta <= -0.4 ? 'tri-tone-neg' : ''));

            return `
                <tr>
                    <td>
                        <span>${escHtml(label)}</span>
                        ${lowBadge}
                        ${m.outlier_filtered ? `<span class="tri-low-sample-inline" title="Outlier filtrado: ${escHtml(m.outlier_match ? `${m.outlier_match.score} vs ${m.outlier_match.rival}` : '')}">⚠️ Outlier (${fmtNum(m.trimmed_mean_goals)}g)</span>` : ''}
                    </td>
                    <td><strong>${m.n}</strong></td>
                    <td><strong>${escHtml(m.ved_str || '0-0-0')}</strong></td>
                    <td>${fmtNum(m.gf_avg)} / ${fmtNum(m.ga_avg)}</td>
                    <td class="tri-ah-only ${ahTone}">${m.ah_cover}/${m.ah_decided}${m.ah_push ? ` (${m.ah_push}n)` : ''} · ${fmtPct(ahPct)}</td>
                    <td class="tri-ah-only ${hoyTone}">${m.hoy_cover}/${m.hoy_decided}${m.hoy_push ? ` (${m.hoy_push}n)` : ''} · ${fmtPct(m.hoy_pct)}</td>
                    <td class="tri-ou-only ${ouTone}">${m.ou_over_today}/${m.ou_decided_today} · ${fmtPct(m.ou_over_today_pct)}</td>
                    <td class="tri-ou-only">${fmtNum(m.avg_goals)}g</td>
                    <td class="tri-ou-only"><strong>${fmtNum(m.median_goals)}g</strong></td>
                    <td class="tri-ou-only ${erTone}">${fmtSigned(erDelta, 2, 'g')}</td>
                </tr>
            `;
        };

        const tot = teamObj.totales || {};
        const ven = teamObj.venue || {};
        const currentRows = activeTab === 'venue' ? (ven.rows || []) : (tot.rows || []);

        return `
            <div class="tri-team-panel ${isHome ? 'is-home' : 'is-away'}">
                <div class="tri-team-panel-head">
                    <div class="tri-team-name">
                        <span>${escHtml(teamObj.name || '-')}</span>
                        <span class="tri-venue-pill ${isHome ? 'is-home' : 'is-away'}">${isHome ? 'LOCAL' : 'VISITANTE'}</span>
                        ${teamObj.rank ? `<span style="font-size:.70rem;color:#64748b;font-weight:700;">#${escHtml(teamObj.rank)}</span>` : ''}
                    </div>
                    <span style="font-size:.70rem;color:#64748b;font-weight:600;">Totales: n=${tot.n || 0} · ${venueTitle}: n=${ven.n || 0}</span>
                </div>

                <div class="tri-summary-table-wrap">
                    <table class="tri-summary-table">
                        <thead>
                            <tr>
                                <th>Capa</th>
                                <th>N</th>
                                <th>V-E-D</th>
                                <th>GF / GC</th>
                                <th class="tri-ah-only">Cubre AH</th>
                                <th class="tri-ah-only">Hoy X/N</th>
                                <th class="tri-ou-only">Supera &gt;${escHtml(targetOu || '-')}</th>
                                <th class="tri-ou-only">Media</th>
                                <th class="tri-ou-only">Mediana</th>
                                <th class="tri-ou-only">Exp→Real</th>
                            </tr>
                        </thead>
                        <tbody>
                            ${renderLayerRow('Últ. 10 Totales', tot)}
                            ${renderLayerRow(venueTitle, ven)}
                        </tbody>
                    </table>
                </div>

                <details class="tri-matches-details">
                    <summary>
                        <span><i class="fa-solid fa-list-ul me-1"></i>Ver últimos partidos desglosados (${(tot.n || 0)} tot / ${(ven.n || 0)} ${isHome ? 'casa' : 'fuera'})</span>
                        <span style="font-size:.66rem;color:#64748b;">Clic para desplegar</span>
                    </summary>
                    <div class="tri-matches-body">
                        <div class="tri-subtabs">
                            <button type="button" class="tri-subtab-btn ${activeTab === 'totales' ? 'is-active' : ''}" data-match-side="${sideKey}" data-match-layer="totales">Totales (${tot.n || 0})</button>
                            <button type="button" class="tri-subtab-btn ${activeTab === 'venue' ? 'is-active' : ''}" data-match-side="${sideKey}" data-match-layer="venue">${venueTitle} (${ven.n || 0})</button>
                        </div>
                        <div data-match-list-container="${sideKey}">
                            ${renderTeamMiniRows(currentRows, targetOu)}
                        </div>
                    </div>
                </details>
            </div>
        `;
    }

    function renderRadiographySection(payload) {
        const rad = payload.radiography || {};
        const t = payload.target || {};
        return `
            <section class="tri-section-card">
                <div class="tri-section-head">
                    <div class="tri-section-title">
                        <i class="fa-solid fa-wave-square text-primary"></i>
                        <span>Radiografía Dual en Paralelo (Últimos 10 Totales vs Local/Visitante)</span>
                    </div>
                    <span style="font-size:.71rem;color:#64748b;">Cálculo simultáneo sin alternar filtros · Mediana y filtro anti-outlier incluidos</span>
                </div>
                <div class="tri-radio-grid">
                    ${renderTeamPanel('home', rad.home || {}, t.ou)}
                    ${renderTeamPanel('away', rad.away || {}, t.ou)}
                </div>
            </section>
        `;
    }

    // -----------------------------------------------------------------------
    // Fila 3A: Triangulación 1 — Rivales Comunes Directos (Regla de 3)
    // -----------------------------------------------------------------------
    function renderPairStats(pairs, sides, targetOu, overHits, overDecided) {
        if (!pairs?.length) return '';

        const rows = sides.map(([name, matchKey]) => {
            const matches = pairs.map(pair => pair[matchKey]);
            const count = (select, value) => matches.filter(match => select(match) === value).length;
            const sum = key => matches.reduce((total, match) => total + match[key], 0);
            const wdl = result => count(match => match.wdl, result);
            const ah = result => count(match => match.ah_eval?.collapsed, result);
            const ou = result => count(match => match.ou_res, result);
            const covers = ah('COVER');
            const misses = ah('NO_COVER');
            const pushes = ah('PUSH');
            const overs = ou('OVER');
            const unders = ou('UNDER');
            const ouPushes = ou('PUSH');
            const coverage = covers + misses ? fmtPct(100 * covers / (covers + misses)) : '—';

            return `<tr>
                <th scope="row">${escHtml(name)}</th>
                <td>${wdl('W')} / ${wdl('D')} / ${wdl('L')}</td>
                <td>${sum('gf')} : ${sum('ga')}</td>
                <td>${fmtNum(sum('total_goals') / matches.length)}</td>
                <td class="tri-ah-only">${covers} / ${misses} / ${pushes} <small>(${coverage})</small></td>
                <td class="tri-ou-only">${overs} / ${unders} / ${ouPushes}</td>
            </tr>`;
        }).join('');

        return `<div class="tri-pair-stats">
            <div class="cr-table-wrap">
                <table class="tri-summary-table">
                    <caption>Estadísticas de los cruces mostrados · ${pairs.length} por equipo</caption>
                    <thead><tr>
                        <th scope="col">Equipo</th>
                        <th scope="col">Victorias / Empates / Derrotas</th>
                        <th scope="col">Goles a favor : en contra</th>
                        <th scope="col">Goles totales / partido</th>
                        <th scope="col" class="tri-ah-only">AH propio · Cubre / Falla / Nulo</th>
                        <th scope="col" class="tri-ou-only">Línea histórica · Over / Under / Nulo</th>
                    </tr></thead>
                    <tbody>${rows}</tbody>
                </table>
            </div>
            ${targetOu && targetOu !== '-' ? `
                <p class="tri-ou-only">Contra la línea objetivo <strong>${escHtml(targetOu)}</strong>
                    · Over <strong>${overHits || 0}</strong> · Under <strong>${(overDecided || 0) - (overHits || 0)}</strong>
                    · Nulos <strong>${pairs.length * 2 - (overDecided || 0)}</strong></p>
            ` : ''}
        </div>`;
    }

    function renderDirectCommonSection(payload) {
        const tris = payload.triangulations || {};
        const t = payload.target || {};
        const dataTot = tris.direct_totales || { count: 0, pairs: [] };
        const dataVen = tris.direct_venue || { count: 0, pairs: [] };
        const data = (state.directLayer === 'venue') ? dataVen : dataTot;

        const rowsHtml = (data.pairs || []).map((p, idx) => {
            const rowCls = p.winner === 'HOME'
                ? 'tri-cr-row-home-up'
                : (p.winner === 'AWAY' ? 'tri-cr-row-away-up' : 'tri-cr-row-eq');
            const badgeCls = p.winner === 'HOME'
                ? 'is-up'
                : (p.winner === 'AWAY' ? 'is-down' : 'is-eq');

            return `
                <tr class="cr-row ${rowCls}">
                    <td>
                        <div class="cr-rival-name">
                            <span class="cr-rival-idx">${idx + 1}.</span>
                            <span>${escHtml(p.rival)}</span>
                            <span class="cr-mini-flag">${escHtml(p.venue_rel)}</span>
                        </div>
                    </td>
                    ${renderMatchCell(p.home_match)}
                    ${renderMatchCell(p.away_match)}
                    <td class="cr-td-col3">
                        <div class="cr-col3-box">
                            <span class="cr-verdict ${badgeCls}">${escHtml(p.label)}</span>
                            <div class="cr-col3-metric ${p.winner === 'HOME' ? 'is-up' : (p.winner === 'AWAY' ? 'is-down' : 'is-eq')}">
                                ΔGol ${fmtSigned(p.delta_gol, 2, 'g')} · Net vs AH ${fmtSigned(p.net_eval, 2, 'g')}
                            </div>
                            <div class="cr-ah-delta ${p.delta_ah > 0.01 ? 'is-higher' : (p.delta_ah < -0.01 ? 'is-lower' : 'is-same')}">
                                ΔAH ${p.delta_ah !== null ? fmtSigned(p.delta_ah, 2) : 's/d'}
                            </div>
                        </div>
                    </td>
                </tr>
            `;
        }).join('');

        return `
            <section class="cr-panel" id="tri-block-direct">
                <div class="cr-head">
                    <div class="cr-head-title">
                        <span>🤝 Triangulación 1 · Rivales Comunes Directos (Regla de 3)</span>
                        <span class="cr-count-pill">${data.count || 0}</span>
                        <div class="tri-subtabs ms-2">
                            <button type="button" class="tri-subtab-btn ${state.directLayer === 'totales' ? 'is-active' : ''}" data-direct-layer="totales">Totales (${dataTot.count || 0})</button>
                            <button type="button" class="tri-subtab-btn ${state.directLayer === 'venue' ? 'is-active' : ''}" data-direct-layer="venue">Casa vs Fuera (${dataVen.count || 0})</button>
                        </div>
                    </div>
                    <div class="cr-summary-pills">
                        <span class="cr-sum-pill is-up">▲ +${escHtml(t.home || 'Local')}: ${data.home_better || 0}</span>
                        <span class="cr-sum-pill is-eq">● Iguala: ${data.equal || 0}</span>
                        <span class="cr-sum-pill is-down">▼ +${escHtml(t.away || 'Visitante')}: ${data.away_better || 0}</span>
                        <span class="cr-sum-pill" style="background:#eff6ff;color:#1d4ed8;border:1px solid #bfdbfe;">ΔAH Ø ${data.avg_delta_ah !== null ? fmtSigned(data.avg_delta_ah, 2) : '-'} · ΔGol Ø ${data.avg_delta_gol !== null ? fmtSigned(data.avg_delta_gol, 2, 'g') : '-'}</span>
                    </div>
                </div>
                ${renderPairStats(data.pairs, [[t.home || 'Local', 'home_match'], [t.away || 'Visitante', 'away_match']], t.ou, data.over_today_hits, data.over_today_total)}
                ${(data.pairs && data.pairs.length)
                    ? `
                        <div class="cr-table-wrap">
                            <table class="cr-table">
                                <thead>
                                    <tr>
                                        <th style="width:18%;">Rival Común</th>
                                        <th class="cr-th-left" style="width:30%;">${escHtml(t.home || 'Local')}</th>
                                        <th class="cr-th-right" style="width:30%;">${escHtml(t.away || 'Visitante')}</th>
                                        <th class="cr-th-col3" style="width:22%;">Regla de 3 · Diferencial</th>
                                    </tr>
                                </thead>
                                <tbody>${rowsHtml}</tbody>
                            </table>
                        </div>
                    `
                    : '<div class="tri-empty-msg">No hay rivales comunes directos en esta ventana/capa. Prueba cambiando a Totales o ampliando la ventana (&gt;6m).</div>'}
            </section>
        `;
    }

    // -----------------------------------------------------------------------
    // Fila 3B y 3C: Triangulaciones Espejo Col3 (Local y Visitante)
    // -----------------------------------------------------------------------
    function renderMirrorCol3Section(mirrorKey, blockTitle, badgeRole, payload) {
        const tris = payload.triangulations || {};
        const mirrorBundle = tris[mirrorKey] || {};
        const layerKey = (mirrorKey === 'mirror_home') ? state.mirrorHomeLayer : state.mirrorAwayLayer;
        const dataTot = mirrorBundle.totales || {};
        const dataVen = mirrorBundle.venue || {};
        const data = (layerKey === 'venue') ? dataVen : dataTot;

        const mm = data.mirror_match || dataTot.mirror_match || {};
        const refSum = data.ref_summary || {};
        const evalSum = data.eval_summary || {};

        const anchorStatus = mm.covered_ah === true
            ? '<span class="tri-badge is-warn">🔥 Cubrió AH (Ancla)</span>'
            : (mm.covered_ah === false ? '<span class="tri-badge is-blue">No cubrió AH</span>' : '');

        const pairsHtml = (data.pairs || []).map((p, idx) => `
            <tr class="cr-row">
                <td>
                    <div class="cr-rival-name">
                        <span class="cr-rival-idx">${idx + 1}.</span>
                        <span>${escHtml(p.rival)}</span>
                    </div>
                </td>
                ${renderMatchCell(p.ref_match)}
                ${renderMatchCell(p.eval_match)}
                <td class="cr-td-col3">
                    <div class="cr-col3-box">
                        <div class="cr-col3-top">
                            <span class="cr-verdict ${escHtml(p.verdict_cls)}">${escHtml(p.verdict_label)}</span>
                            ${!p.same_venue ? `<span class="cr-mini-flag">${escHtml(p.venue_rel)}</span>` : ''}
                        </div>
                        <div class="cr-col3-metric ${p.perf === 'MEJORA' ? 'is-up' : (p.perf === 'EMPEORA' ? 'is-down' : 'is-eq')}">
                            ΔMargen ${fmtSigned(p.margin_diff, 2, 'g')} · ΔGol ${fmtSigned(p.gol_diff, 2, 'g')}
                        </div>
                        <div class="cr-ah-delta ${p.ah_diff > 0.01 ? 'is-higher' : (p.ah_diff < -0.01 ? 'is-lower' : 'is-same')}">
                            ${p.ah_diff !== null ? (Math.abs(p.ah_diff) < 0.01 ? '= Mismo AH' : (p.ah_diff > 0 ? `↑ AH ${fmtSigned(p.ah_diff, 2)}` : `↓ AH ${fmtSigned(p.ah_diff, 2)}`)) : 'AH s/d'}
                            ${p.ou_compare ? ` · ${escHtml(p.ou_compare)}` : ''}
                        </div>
                    </div>
                </td>
            </tr>
        `).join('');

        return `
            <section class="cr-panel" id="tri-block-${escHtml(mirrorKey)}">
                <div class="cr-head">
                    <div class="cr-head-title">
                        <span>🪞 ${escHtml(blockTitle)}</span>
                        <span class="cr-count-pill">${data.common_count || 0}</span>
                        <span class="cr-head-sub">
                            <strong>${escHtml(data.ref_name || '-')}</strong> vs <strong>${escHtml(data.eval_name || '-')}</strong>
                            ${mm.score && mm.score !== '-' ? ` · Último partido espejo: <strong>${escHtml(mm.score)}</strong> (AH ${escHtml(mm.ah || '-')})` : ''}
                        </span>
                        ${anchorStatus}
                        <div class="tri-subtabs ms-2">
                            <button type="button" class="tri-subtab-btn ${layerKey === 'totales' ? 'is-active' : ''}" data-mirror-key="${escHtml(mirrorKey)}" data-mirror-layer="totales">Totales (${dataTot.common_count || 0})</button>
                            <button type="button" class="tri-subtab-btn ${layerKey === 'venue' ? 'is-active' : ''}" data-mirror-key="${escHtml(mirrorKey)}" data-mirror-layer="venue">${escHtml(badgeRole)} (${dataVen.common_count || 0})</button>
                        </div>
                    </div>
                    <div class="cr-summary-pills">
                        <span class="cr-sum-pill is-up">▲ ${data.mejora || 0} Mejora</span>
                        <span class="cr-sum-pill is-eq">● ${data.iguala || 0} Iguala</span>
                        <span class="cr-sum-pill is-down">▼ ${data.empeora || 0} Empeora</span>
                    </div>
                </div>

                ${renderPairStats(data.pairs, [[data.ref_name, 'ref_match'], [data.eval_name, 'eval_match']], payload.target?.ou, data.over_common_hits, data.over_common_total)}

                <div class="tri-mirror-cards">
                    <div class="tri-mirror-stat-card tri-ah-only">
                        <span class="k">Cobertura AH en todo el historial de la capa</span>
                        <span class="v">
                            ${escHtml(data.ref_name)}: <strong>${refSum.ah_cover || 0}/${refSum.ah_decided || 0}</strong> (${fmtPct(refSum.ah_cover_pct)}) ·
                            ${escHtml(data.eval_name)}: <strong>${evalSum.ah_cover || 0}/${evalSum.ah_decided || 0}</strong> (${fmtPct(evalSum.ah_cover_pct)})
                            <span class="${(data.delta_cover_pct || 0) >= 10 ? 'tri-tone-pos' : ((data.delta_cover_pct || 0) <= -10 ? 'tri-tone-neg' : '')}">
                                (${fmtSigned(data.delta_cover_pct, 1, ' pp')})
                            </span>
                        </span>
                    </div>
                    <div class="tri-mirror-stat-card tri-ah-only">
                        <span class="k">Margen vs AH en todo el historial de la capa</span>
                        <span class="v">
                            ${escHtml(data.ref_name)} ${fmtSigned(refSum.avg_residual, 2, 'g')} ·
                            ${escHtml(data.eval_name)} ${fmtSigned(evalSum.avg_residual, 2, 'g')} ·
                            <span class="${(data.delta_margin || 0) >= 0.5 ? 'tri-tone-pos' : ((data.delta_margin || 0) <= -0.5 ? 'tri-tone-neg' : '')}">
                                Δ ${fmtSigned(data.delta_margin, 2, 'g')}
                            </span>
                        </span>
                    </div>
                    <div class="tri-mirror-stat-card tri-ou-only">
                        <span class="k">Goles esperados y reales en todo el historial de la capa</span>
                        <span class="v">
                            ${escHtml(data.ref_name)} ${fmtNum(refSum.avg_exp_ou)}→${fmtNum(refSum.avg_goals)}g ·
                            ${escHtml(data.eval_name)} ${fmtNum(evalSum.avg_exp_ou)}→${fmtNum(evalSum.avg_goals)}g
                            (${fmtSigned(data.delta_exp_real, 2, 'g')})
                        </span>
                    </div>
                </div>

                ${(data.pairs && data.pairs.length)
                    ? `
                        <div class="cr-table-wrap">
                            <table class="cr-table">
                                <thead>
                                    <tr>
                                        <th style="width:18%;">Rival Común</th>
                                        <th class="cr-th-left" style="width:30%;">
                                            <div class="cr-th-team-inner">
                                                <span class="cr-th-team-name">${escHtml(data.ref_name)} <small style="opacity:.7">(Espejo)</small></span>
                                                <span class="cr-cover-chip">Cubre ${refSum.ah_cover || 0}/${refSum.ah_decided || 0}</span>
                                            </div>
                                        </th>
                                        <th class="cr-th-right" style="width:30%;">
                                            <div class="cr-th-team-inner">
                                                <span class="cr-th-team-name">${escHtml(data.eval_name)} <span class="cr-actual-tag">ACTUAL</span></span>
                                                <span class="cr-cover-chip">Cubre ${evalSum.ah_cover || 0}/${evalSum.ah_decided || 0}</span>
                                            </div>
                                        </th>
                                        <th class="cr-th-col3" style="width:22%;">Col3 · ${escHtml(data.eval_name)}</th>
                                    </tr>
                                </thead>
                                <tbody>${pairsHtml}</tbody>
                            </table>
                        </div>
                    `
                    : '<div class="tri-empty-msg">Sin rivales comunes en esta capa entre el rival espejo y el equipo actual.</div>'}
            </section>
        `;
    }

    // -----------------------------------------------------------------------
    // Fila 3D: H2H Directo (Mismo estadio y Estadio diferente)
    // -----------------------------------------------------------------------
    function renderH2hColumn(title, badgeCls, rows) {
        if (!Array.isArray(rows) || !rows.length) {
            return `
                <div class="tri-h2h-col">
                    <div class="tri-h2h-col-head">
                        <span>${escHtml(title)}</span>
                        <span class="cr-count-pill">0</span>
                    </div>
                    <div class="tri-empty-msg">Sin enfrentamientos registrados en esta categoría.</div>
                </div>
            `;
        }
        const body = rows.map((r) => {
            const ahJumpCls = r.ah_mov_dir === 'SUBE' ? 'is-up' : (r.ah_mov_dir === 'BAJA' ? 'is-down' : 'is-eq');
            const ouJumpCls = r.ou_mov_dir === 'SUBE' ? 'is-up' : (r.ou_mov_dir === 'BAJA' ? 'is-down' : 'is-eq');
            const covCls = r.cover_own === 'COVER' ? 'is-cover' : (r.cover_own === 'NO_COVER' ? 'is-nocover' : 'is-push');
            const wdlCls = r.wdl_local === 'W' ? 'is-W' : (r.wdl_local === 'L' ? 'is-L' : 'is-D');
            return `
                <tr>
                    <td>${escHtml(r.short_date || r.date || '-')}</td>
                    <td style="text-align:left;">
                        <strong>${escHtml(r.home_team)}</strong> <span class="cr-score-pill ${wdlCls}" style="font-size:.74rem;padding:1px 5px;min-width:36px;">${escHtml(r.score)}</span> ${escHtml(r.away_team)}
                    </td>
                    <td class="tri-ah-only">
                        ${r.ah && r.ah !== '-' ? `<span class="cr-ah-chip ${covCls}">${escHtml(r.ah)}${r.cover_own && r.cover_own !== 'SIN_DATO' ? ` (${escHtml(r.cover_own)})` : ''}</span>` : '<span class="text-muted">—</span>'}
                        <div class="mt-1"><span class="tri-jump-pill ${ahJumpCls}">${escHtml(r.ah_jump || '-')}</span></div>
                    </td>
                    <td class="tri-ou-only">
                        ${r.ou && r.ou !== '-' ? `<span class="cr-ou-chip ${r.ou_res === 'OVER' ? 'is-over' : (r.ou_res === 'UNDER' ? 'is-under' : 'is-push')}">${escHtml(r.ou)}${r.ou_res && r.ou_res !== 'SIN_DATO' ? ` (${escHtml(r.ou_res)})` : ''}</span>` : '<span class="text-muted">—</span>'}
                        <div class="mt-1"><span class="tri-jump-pill ${ouJumpCls}">${escHtml(r.ou_jump || '-')}</span></div>
                    </td>
                </tr>
            `;
        }).join('');

        return `
            <div class="tri-h2h-col">
                <div class="tri-h2h-col-head">
                    <span>${escHtml(title)}</span>
                    <span class="cr-count-pill ${escHtml(badgeCls)}">${rows.length}</span>
                </div>
                <div style="overflow-x:auto;">
                    <table class="tri-h2h-table">
                        <thead>
                            <tr>
                                <th>Fecha</th>
                                <th style="text-align:left;">Partido y Marcador</th>
                                <th class="tri-ah-only">AH · Salto línea</th>
                                <th class="tri-ou-only">O/U · Salto línea</th>
                            </tr>
                        </thead>
                        <tbody>${body}</tbody>
                    </table>
                </div>
            </div>
        `;
    }

    function renderH2hDirectSection(payload) {
        const h2h = payload.h2h_direct || {};
        return `
            <section class="tri-section-card" id="tri-block-h2h">
                <div class="tri-section-head">
                    <div class="tri-section-title">
                        <i class="fa-solid fa-clock-rotate-left text-primary"></i>
                        <span>H2H Directo (Mismo estadio y Estadio diferente · Salto de línea histórico → hoy)</span>
                        <span class="cr-count-pill">${h2h.total || 0}</span>
                    </div>
                </div>
                <div class="tri-h2h-grid">
                    ${renderH2hColumn('🏟️ Mismo Estadio', '', h2h.same_stadium || [])}
                    ${renderH2hColumn('🔁 Estadio Diferente', '', h2h.other_stadium || [])}
                </div>
            </section>
        `;
    }

    // -----------------------------------------------------------------------
    // Renderizado completo y eventos
    // -----------------------------------------------------------------------
    function renderAll() {
        const root = document.getElementById('triRoot');
        if (!root || !state.payload) return;

        const p = state.payload;
        updateTopHeader(p);
        updateFilterControls(p);

        root.innerHTML = [
            p.filters?.snapshot_only ? `<p class="alert alert-info py-2 mb-0" role="status">
                Datos guardados. Si faltan cruces espejo o cuotas históricas, pulsa <strong>Completar en vivo</strong>.
            </p>` : '',
            renderVerdictPanel(p),
            renderDirectCommonSection(p),
            renderMirrorCol3Section('mirror_home', 'Triangulación 2 · Rival previo del local vs. visitante actual', 'Solo fuera', p),
            renderMirrorCol3Section('mirror_away', 'Triangulación 3 · Rival previo del visitante vs. local actual', 'Solo casa', p),
            renderH2hDirectSection(p),
            renderRadiographySection(p),
        ].join('');

        applyLens(state.lens);
    }

    async function loadData(forceRefresh = false) {
        if (!state.matchId || state.loading) return;
        state.loading = true;
        const loadingChip = document.getElementById('tri-loading-chip');
        const requestButtons = document.querySelectorAll('#tri-toggle-aldia, #tri-toggle-league, #tri-toggle-wide, #tri-btn-refresh, #tri-btn-copy, [data-action="widen-window"]');
        requestButtons.forEach(btn => { btn.disabled = true; });
        if (loadingChip) loadingChip.classList.remove('d-none');

        try {
            const params = new URLSearchParams({
                al_dia: state.alDia ? '1' : '0',
                same_league: state.sameLeague ? '1' : '0',
                wide_window: state.wideWindow ? '1' : '0',
                refresh: forceRefresh ? '1' : '0',
                snapshot: !state.alDia && !forceRefresh ? '1' : '0',
            });
            const resp = await fetch(`/api/triangulacion/${encodeURIComponent(state.matchId)}?${params.toString()}`);
            const data = await resp.json();
            if (!resp.ok || data.status !== 'ok') {
                throw new Error(data.error || `Error HTTP ${resp.status}`);
            }
            state.payload = data;
            const tris = data.triangulations || {};
            if ((tris.direct_totales?.count || 0) === 0 && (tris.direct_venue?.count || 0) > 0) {
                state.directLayer = 'venue';
            }
            if ((tris.mirror_home?.totales?.common_count || 0) === 0 && (tris.mirror_home?.venue?.common_count || 0) > 0) {
                state.mirrorHomeLayer = 'venue';
            }
            if ((tris.mirror_away?.totales?.common_count || 0) === 0 && (tris.mirror_away?.venue?.common_count || 0) > 0) {
                state.mirrorAwayLayer = 'venue';
            }
            renderAll();
        } catch (err) {
            state.payload = null;
            const root = document.getElementById('triRoot');
            if (root) {
                root.innerHTML = `
                    <div class="alert alert-danger" role="alert">
                        <strong>No se pudo generar la triangulación automática:</strong> ${escHtml(err.message || err)}
                    </div>
                `;
            }
        } finally {
            state.loading = false;
            requestButtons.forEach(btn => { btn.disabled = btn.id === 'tri-btn-copy' && !state.payload?.clipboard_text; });
            updateFilterControls(state.payload);
            if (loadingChip) loadingChip.classList.add('d-none');
        }
    }

    function copyDiagnostics() {
        const txt = state.payload && state.payload.clipboard_text;
        if (!txt) return;
        const btn = document.getElementById('tri-btn-copy');
        const lbl = document.getElementById('tri-copy-label');

        const markCopied = () => {
            if (btn) btn.classList.add('is-copied');
            if (lbl) lbl.textContent = '✅ Diagnóstico copiado';
            setTimeout(() => {
                if (btn) btn.classList.remove('is-copied');
                if (lbl) lbl.textContent = '📋 Copiar diagnóstico completo';
            }, 2200);
        };

        if (navigator.clipboard && navigator.clipboard.writeText) {
            navigator.clipboard.writeText(txt).then(markCopied).catch(() => {
                fallbackCopy(txt);
                markCopied();
            });
        } else {
            fallbackCopy(txt);
            markCopied();
        }
    }

    function fallbackCopy(text) {
        const ta = document.createElement('textarea');
        ta.value = text;
        ta.style.position = 'fixed';
        ta.style.left = '-9999px';
        document.body.appendChild(ta);
        ta.select();
        try {
            document.execCommand('copy');
        } finally {
            document.body.removeChild(ta);
        }
    }

    function bindEvents() {
        const aldiaBtn = document.getElementById('tri-toggle-aldia');
        if (aldiaBtn) {
            aldiaBtn.addEventListener('click', () => {
                state.alDia = !state.alDia;
                loadData(false);
            });
        }

        const leagueBtn = document.getElementById('tri-toggle-league');
        if (leagueBtn) {
            leagueBtn.addEventListener('click', () => {
                state.sameLeague = !state.sameLeague;
                loadData(false);
            });
        }

        const wideBtn = document.getElementById('tri-toggle-wide');
        if (wideBtn) {
            wideBtn.addEventListener('click', () => {
                state.wideWindow = !state.wideWindow;
                loadData(false);
            });
        }

        const refreshBtn = document.getElementById('tri-btn-refresh');
        if (refreshBtn) {
            refreshBtn.addEventListener('click', () => loadData(true));
        }

        const copyBtn = document.getElementById('tri-btn-copy');
        if (copyBtn) {
            copyBtn.addEventListener('click', copyDiagnostics);
        }

        document.querySelectorAll('[data-tri-lens]').forEach((btn) => {
            btn.addEventListener('click', () => applyLens(btn.dataset.triLens));
        });

        // Delegación para botones internos dinámicos (subtabs y botón 1-clic de ampliar muestra baja)
        const root = document.getElementById('triRoot');
        if (root) {
            root.addEventListener('click', (ev) => {
                const widenBtn = ev.target.closest('[data-action="widen-window"]');
                if (widenBtn) {
                    state.wideWindow = true;
                    loadData(false);
                    return;
                }

                const directBtn = ev.target.closest('[data-direct-layer]');
                if (directBtn) {
                    state.directLayer = directBtn.dataset.directLayer;
                    renderAll();
                    return;
                }

                const mirrorBtn = ev.target.closest('[data-mirror-key][data-mirror-layer]');
                if (mirrorBtn) {
                    if (mirrorBtn.dataset.mirrorKey === 'mirror_home') {
                        state.mirrorHomeLayer = mirrorBtn.dataset.mirrorLayer;
                    } else {
                        state.mirrorAwayLayer = mirrorBtn.dataset.mirrorLayer;
                    }
                    renderAll();
                    return;
                }

                const matchTabBtn = ev.target.closest('[data-match-side][data-match-layer]');
                if (matchTabBtn) {
                    const side = matchTabBtn.dataset.matchSide;
                    const layer = matchTabBtn.dataset.matchLayer;
                    if (side === 'home') state.homeMatchTab = layer;
                    else state.awayMatchTab = layer;

                    const rad = state.payload && state.payload.radiography;
                    const t = state.payload && state.payload.target;
                    const container = root.querySelector(`[data-match-list-container="${side}"]`);
                    if (container && rad && rad[side]) {
                        const rows = (rad[side][layer] && rad[side][layer].rows) || [];
                        container.innerHTML = renderTeamMiniRows(rows, t ? t.ou : '-');
                        matchTabBtn.parentElement.querySelectorAll('[data-match-layer]').forEach((b) => {
                            b.classList.toggle('is-active', b.dataset.matchLayer === layer);
                        });
                    }
                }
            });
        }
    }

    document.addEventListener('DOMContentLoaded', () => {
        applyLens(state.lens);
        updateFilterControls(null);
        bindEvents();
        loadData(false);
    });
})();
