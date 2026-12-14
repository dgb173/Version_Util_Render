(function () {
    'use strict';

    const MATCH_ID = String(window.FICHA_COMPLETA_MATCH_ID || '').trim();
    const IS_BLIND = (typeof window !== 'undefined')
        && (new URLSearchParams(window.location.search || '').get('blind') === '1');

    const state = {
        data: null,
        activeTab: 'tables',
        ahViewMode: 'nowgoal',   // 'nowgoal' | 'team' (NowGoal por defecto estilo Pre-Cacheo)
        h2hFilter: 'all',        // 'all' | 'stadium' | 'inverted'
        filters: {
            scope: 'venue',       // 'venue' | 'all'
            sameLeagueOnly: true, // Siempre marcado por defecto; solo se desmarca manualmente
            limit: '20',          // '5' | '10' | '20'
            onlyCommon: false,
            onlySimAh: false,
            roleFilter: 'all',    // 'all' | 'FAV' | 'DOG'
            outcomeFilter: 'all', // 'all' | 'COVER' | 'NO_COVER' | 'OVER' | 'UNDER'
            search: '',
        },
        inlineCompare: {
            open: false,
            teamA: '',
            teamB: '',
            loading: false,
            result: null,
            error: null,
            pointer: 0,
        },
        inlineHistory: {
            open: false,
            compareMode: false,
            A: { teamName: '', oppName: '', matchId: '', teamId: '', venue: 'all', limit: 10, sameLeagueOnly: true, search: '', data: null, loading: false, error: null },
            B: { teamName: '', oppName: '', matchId: '', teamId: '', venue: 'all', limit: 10, sameLeagueOnly: true, search: '', data: null, loading: false, error: null },
        },
        standings: null,
        standingsView: 'total',
        standingsGroup: '',
        standingsSeason: '',
        standingsCurrentSeason: '',
        standingsAvailableSeasons: [],
        standingsCacheBySeason: new Map(),
        inspectorTarget: 'auto',  // 'auto' | 'A' | 'B'
        inspectorNextAuto: 'A',
        inspectorSlots: {
            A: null,
            B: null,
        },
        comparator: {
            A: { teamName: '', venue: 'all', data: null, loading: false, error: null },
            B: { teamName: '', venue: 'all', data: null, loading: false, error: null },
            sameLeagueOnly: true, // Siempre marcado por defecto también en Comparador
            roleFilter: 'all',    // 'all' | 'FAV' | 'DOG'
            onlyCommonAB: false,
            searchTeam: '',
            showMirror: true,
            customCol3: null,
            customCol3Loading: false,
        },
        caches: {
            stats: new Map(),
            col3: new Map(),
            mov: new Map(),
            teamHistory: new Map(),
            customCompare: new Map(),
        },
    };

    const $ = (id) => (typeof document !== 'undefined' ? document.getElementById(id) : null);

    function esc(v) {
        return String(v == null ? '' : v)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function normTeam(name) {
        return String(name || '')
            .toLowerCase()
            .normalize('NFD')
            .replace(/[\u0300-\u036f]/g, '')
            .replace(/[^a-z0-9\s]/g, ' ')
            .replace(/\s+/g, ' ')
            .trim();
    }

    function sameTeam(a, b) {
        const na = normTeam(a);
        const nb = normTeam(b);
        if (!na || !nb) return false;
        if (na === nb) return true;
        return (na.length >= 4 && nb.length >= 4) && (na.includes(nb) || nb.includes(na));
    }

    function normLeagueId(raw) {
        const s = String(raw == null ? '' : raw).trim().replace(/^L\.?\s*/i, '').toLowerCase();
        if (!s || s === '-' || s === 'n/a') return '';
        return s;
    }

    function rowMatchesTargetLeague(row, targetLeagueId) {
        if (!row || typeof row !== 'object') return true;
        if (typeof row.same_league === 'boolean') {
            return row.same_league;
        }
        const tNorm = normLeagueId(targetLeagueId);
        if (!tNorm) return true;
        const rNorm = normLeagueId(row.league_id || row.league);
        return rNorm !== '' && rNorm === tNorm;
    }

    function normalizeTeamKeyForTable(name) {
        return String(name || '')
            .toLowerCase()
            .normalize('NFD')
            .replace(/[\u0300-\u036f]/g, '')
            .replace(/\b(fc|cf|sc|afc|club|deportivo|futbol|football|futebol)\b/g, ' ')
            .replace(/\b(w|women|woman|f|femenino|femenina|ladies)\b/g, ' ')
            .replace(/[^a-z0-9]+/g, ' ')
            .replace(/\s+/g, ' ')
            .trim();
    }

    function isHistoricalSeasonActive() {
        const st = state.standings;
        if (!st || !st.available || st.partial) return false;
        const cur = String(state.standingsCurrentSeason || st.current_season || '').trim();
        const active = String(state.standingsSeason || st.season || '').trim();
        return Boolean(cur && active && cur !== active);
    }

    function lookupTeamStanding(teamName, teamId = '') {
        const st = state.standings;
        if (!st || !st.available || st.partial) return null;
        const tp = st.team_positions || {};
        const cleanId = String(teamId || '').trim();
        if (cleanId && tp.by_id && tp.by_id[cleanId]) {
            return { ...tp.by_id[cleanId], season: st.season || '' };
        }
        const normKey = normalizeTeamKeyForTable(teamName);
        if (normKey && tp.by_name && tp.by_name[normKey]) {
            return { ...tp.by_name[normKey], season: st.season || '' };
        }
        const rows = st.views?.total || [];
        if (!rows.length || !teamName) return null;
        const activeGrp = String(st.active_group || '');
        let match = rows.find((r) => activeGrp && String(r.group || '') === activeGrp && (sameTeam(r.team, teamName) || sameTeam(r.short_name, teamName)));
        if (!match) {
            match = rows.find((r) => sameTeam(r.team, teamName) || sameTeam(r.short_name, teamName));
        }
        if (!match || !match.position) return null;
        const grp = String(match.group || '');
        const grpTotal = grp ? rows.filter((r) => String(r.group || '') === grp).length : rows.length;
        const homeMatch = (st.views?.home || []).find((r) => String(r.team_id) === String(match.team_id) && (!grp || String(r.group || '') === grp));
        const awayMatch = (st.views?.away || []).find((r) => String(r.team_id) === String(match.team_id) && (!grp || String(r.group || '') === grp));
        return {
            pos: Number(match.position),
            home_pos: homeMatch?.position ? Number(homeMatch.position) : null,
            away_pos: awayMatch?.position ? Number(awayMatch.position) : null,
            pts: Number(match.points || 0),
            pj: Number(match.matches || 0),
            v: Number(match.wins || 0),
            e: Number(match.draws || 0),
            d: Number(match.losses || 0),
            gf: Number(match.scores_for || 0),
            gc: Number(match.scores_against || 0),
            dg: Number(match.goal_difference || 0),
            group: grp,
            team: match.team || teamName,
            total_teams: grpTotal || rows.length,
            season: st.season || '',
        };
    }

    function renderPosBadge(teamName, opts = {}) {
        if (opts.sameLeague === false) return '';
        const info = lookupTeamStanding(teamName, opts.teamId || '');
        if (!info || !info.pos) return '';
        const total = Number(info.total_teams) || 20;
        const topCut = Math.max(2, Math.ceil(total / 4));
        const lowCut = Math.max(topCut + 1, total - Math.floor(total / 4) + 1);
        const zoneCls = info.pos <= topCut ? 'is-top' : (info.pos >= lowCut ? 'is-low' : 'is-mid');
        const histCls = isHistoricalSeasonActive() ? ' is-hist-season' : '';
        const dgTxt = `${info.dg >= 0 ? '+' : ''}${info.dg}`;
        const splitPos = [
            info.home_pos ? `L:#${info.home_pos}` : '',
            info.away_pos ? `V:#${info.away_pos}` : '',
        ].filter(Boolean).join(' · ');
        const titleParts = [
            `#${info.pos}/${total}`,
            `${info.pts} pts`,
            `${info.pj} PJ (${info.v}V ${info.e}E ${info.d}D)`,
            `DG ${dgTxt}`,
            splitPos,
            info.season ? `Temp. ${info.season}` : '',
        ].filter(Boolean);
        return `<span class="fc-pos-badge ${zoneCls}${histCls}" title="${esc(titleParts.join(' · '))}">#${esc(info.pos)}${opts.showPoints ? ` · ${esc(info.pts)}p` : ''}</span>`;
    }

    function buildSeasonOptionsHtml() {
        const cur = String(state.standingsCurrentSeason || state.standings?.current_season || '').trim();
        const selected = String(state.standingsSeason || cur || '').trim();
        const seasons = Array.isArray(state.standingsAvailableSeasons) && state.standingsAvailableSeasons.length
            ? [...state.standingsAvailableSeasons]
            : (cur ? [cur] : []);
        if (selected && !seasons.includes(selected)) {
            seasons.unshift(selected);
        }
        if (!seasons.length) {
            return '<option value="">Actual</option>';
        }
        return seasons.map((s) => {
            const label = (cur && s === cur) ? `${s} (Actual)` : s;
            const isSel = selected ? (s === selected) : (s === cur);
            return `<option value="${esc(s)}" ${isSel ? 'selected' : ''}>${esc(label)}</option>`;
        }).join('');
    }

    function syncSeasonBarDom() {
        if (typeof document === 'undefined') return;
        const sel = $('fc-season-select');
        const statusEl = $('fc-season-status');
        const btn = $('fc-btn-refresh-table');
        const st = state.standings;

        if (sel) {
            sel.innerHTML = buildSeasonOptionsHtml();
            sel.disabled = Boolean(st?.loading);
        }
        if (btn) {
            btn.disabled = Boolean(st?.loading);
            btn.classList.toggle('is-spinning', Boolean(st?.loading));
        }
        if (statusEl) {
            statusEl.className = 'fc-season-status';
            if (!st || st.loading) {
                statusEl.innerHTML = '<i class="fa-solid fa-spinner fa-spin me-1"></i>Cargando...';
            } else if (st.available && !st.partial) {
                const count = (st.views?.total || []).length;
                const hist = isHistoricalSeasonActive();
                if (hist) statusEl.classList.add('is-hist');
                statusEl.textContent = `${st.season || 'Actual'}${hist ? ' (Hist.)' : ''} · ${count} eq.`;
            } else if (st.reason === 'season_not_available') {
                statusEl.classList.add('is-warn');
                statusEl.textContent = `Sin tabla ${state.standingsSeason || ''}`;
            } else {
                statusEl.textContent = 'Sin tabla liga';
            }
        }
    }

    function fmtNum(v, fallback = '-') {
        if (v === null || v === undefined || v === '' || Number.isNaN(Number(v))) return fallback;
        return String(v);
    }

    function parseAhNum(raw) {
        if (typeof raw === 'number' && Number.isFinite(raw)) return raw;
        const txt = String(raw ?? '').trim().replace(',', '.');
        if (!txt || txt === '-' || txt === 'N/A' || txt === '?') return null;
        if (txt.includes('/')) {
            const parts = txt.split('/').map((p) => Number.parseFloat(p.trim())).filter((n) => Number.isFinite(n));
            if (parts.length === 2) {
                let a = parts[0];
                let b = parts[1];
                if (txt.trim().startsWith('-') && b > 0) b = -b;
                return Math.round(((a + b) / 2) * 100) / 100;
            }
        }
        const n = Number.parseFloat(txt);
        return Number.isFinite(n) ? Math.round(n * 100) / 100 : null;
    }

    function formatNumClean(n) {
        if (n === null || n === undefined || Number.isNaN(Number(n))) return '-';
        const rounded = Math.round(Number(n) * 100) / 100;
        if (Object.is(rounded, -0)) return '0';
        return String(rounded);
    }

    function resolveRowTeamRole(row) {
        if (!row || typeof row !== 'object') return 'N/D';
        if (row.team_role === 'FAV' || row.team_role === 'DOG' || row.team_role === 'PK') {
            return row.team_role;
        }
        const tAh = (row.team_ah !== null && row.team_ah !== undefined && Number.isFinite(Number(row.team_ah)))
            ? Number(row.team_ah)
            : (() => {
                const rawN = parseAhNum(row.ah);
                if (rawN === null) return null;
                return row.is_home === false ? -rawN : rawN;
            })();
        if (tAh === null) return 'N/D';
        if (tAh > 0.01) return 'FAV';
        if (tAh < -0.01) return 'DOG';
        return 'PK';
    }

    function formatAhPerspective(rawAh, isHome = true, mode = 'team', opts = {}) {
        const hasTeamAh = opts.teamAh !== null && opts.teamAh !== undefined && Number.isFinite(Number(opts.teamAh));
        const rawNum = parseAhNum(rawAh);
        const teamGives = hasTeamAh
            ? Math.round(Number(opts.teamAh) * 100) / 100
            : (rawNum !== null ? Math.round((isHome ? rawNum : -rawNum) * 100) / 100 : null);

        if (teamGives === null) {
            return {
                role: 'ND',
                teamAh: null,
                label: '-',
                html: '<span class="fc-ah-val is-ND">-</span>',
            };
        }

        let role = 'PK';
        let teamLabel = '0';
        if (teamGives > 0.01) {
            role = 'FAV';
            teamLabel = `-${formatNumClean(Math.abs(teamGives))}`;
        } else if (teamGives < -0.01) {
            role = 'DOG';
            teamLabel = `+${formatNumClean(Math.abs(teamGives))}`;
        }

        const rawDisplay = rawNum !== null ? formatNumClean(rawNum) : esc(rawAh || '-');
        const mainText = mode === 'nowgoal' ? rawDisplay : teamLabel;
        const ringCls = opts.isExactToday ? ' is-exact-today' : (opts.isSimToday ? ' is-sim-today' : '');
        const roleWord = role === 'FAV' ? 'Favorito' : (role === 'DOG' ? 'No favorito' : 'Empate (PK)');
        const titleTxt = mode === 'nowgoal'
            ? `Línea NowGoal: ${rawDisplay} · ${roleWord} ${teamLabel}`
            : `${roleWord} ${teamLabel}${!isHome ? ` (NowGoal visita: ${rawDisplay})` : ''}`;

        const html = `<span class="fc-ah-val is-${role}${ringCls}" title="${esc(titleTxt)}">${esc(mainText)}</span>`;
        return { role, teamAh: teamGives, label: mainText, html };
    }

    function formatOrientedScore(scoreStr, isHome = true, wdl = '', homeRed = null, awayRed = null) {
        const clean = String(scoreStr || '').trim();
        const m = clean.match(/(\d+)\s*[:\-]\s*(\d+)/);
        if (!m) {
            return `<span class="fc-score-wrap"><span class="fc-score-dot is-SIN_DATO"></span><span class="fc-score-opp">${esc(clean || '-')}</span></span>`;
        }
        const hg = Number(m[1]);
        const ag = Number(m[2]);
        const ownG = isHome ? hg : ag;
        const oppG = isHome ? ag : hg;
        let resWdl = wdl;
        if (resWdl !== 'W' && resWdl !== 'D' && resWdl !== 'L') {
            resWdl = ownG > oppG ? 'W' : (ownG < oppG ? 'L' : 'D');
        }
        const ownRed = Number(isHome ? homeRed : awayRed) || 0;
        const oppRed = Number(isHome ? awayRed : homeRed) || 0;
        const redHtml = (ownRed > 0 || oppRed > 0)
            ? `<span class="fc-red-card" title="Rojas (${ownRed}:${oppRed})">🟥</span>`
            : '';

        return `<span class="fc-score-wrap" title="Desde perspectiva del equipo (${ownG} a favor, ${oppG} en contra)">
            <span class="fc-score-dot is-${resWdl}"></span>
            <span class="fc-score-own">${ownG}</span><span class="fc-score-sep">-</span><span class="fc-score-opp">${oppG}</span>
            ${redHtml}
        </span>`;
    }

    function formatMatchScore(scoreStr, focusWdl = 'SIN_DATO', homeRed = null, awayRed = null) {
        const clean = String(scoreStr || '').trim();
        const m = clean.match(/(\d+)\s*[:\-]\s*(\d+)/);
        if (!m) {
            return `<span class="fc-score-wrap"><span class="fc-score-dot is-SIN_DATO"></span><span class="fc-score-opp">${esc(clean || '-')}</span></span>`;
        }
        const hg = Number(m[1]);
        const ag = Number(m[2]);
        const resWdl = (focusWdl === 'W' || focusWdl === 'D' || focusWdl === 'L') ? focusWdl : 'SIN_DATO';
        const rH = Number(homeRed) || 0;
        const rA = Number(awayRed) || 0;
        const redHtml = (rH > 0 || rA > 0)
            ? `<span class="fc-red-card" title="Rojas (${rH}:${rA})">🟥</span>`
            : '';
        return `<span class="fc-score-wrap">
            ${resWdl !== 'SIN_DATO' ? `<span class="fc-score-dot is-${resWdl}"></span>` : ''}
            <span class="fc-score-own">${hg}-${ag}</span>
            ${redHtml}
        </span>`;
    }

    function formatMovBadge(movStr, deltaNum = null, dirHint = '') {
        let dir = String(dirHint || '').toUpperCase();
        if (dir !== 'SUBE' && dir !== 'BAJA' && dir !== 'IGUAL') {
            if (deltaNum !== null && deltaNum !== undefined && Number.isFinite(Number(deltaNum))) {
                const d = Number(deltaNum);
                dir = Math.abs(d) < 0.01 ? 'IGUAL' : (d > 0 ? 'SUBE' : 'BAJA');
            } else {
                const txt = String(movStr || '');
                const parts = txt.split(/→|->/).map((s) => parseAhNum(s));
                if (parts.length === 2 && parts[0] !== null && parts[1] !== null) {
                    const diff = parts[1] - parts[0];
                    dir = Math.abs(diff) < 0.01 ? 'IGUAL' : (diff > 0 ? 'SUBE' : 'BAJA');
                } else {
                    dir = 'IGUAL';
                }
            }
        }
        const arrow = dir === 'SUBE' ? '▲' : (dir === 'BAJA' ? '▼' : '=');
        const label = movStr || (deltaNum !== null && deltaNum !== undefined ? `${Number(deltaNum) > 0 ? '+' : ''}${formatNumClean(deltaNum)}` : dir);
        return `<span class="fc-mov-pill is-${dir}">${arrow} ${esc(label)}</span>`;
    }

    function buildQuickAbBtnsHtml(teamName, oppFallback = '') {
        if (!teamName || teamName === '-') return '';
        const isA = sameTeam(teamName, state.comparator?.A?.teamName);
        const isB = sameTeam(teamName, state.comparator?.B?.teamName);
        return `<span class="fc-quick-ab-btns">
            <button type="button" class="fc-ab-btn is-a ${isA ? 'is-active' : ''}" data-fc-select-team="${esc(teamName)}" data-fc-side="A" data-fc-opp="${esc(oppFallback)}" title="Fijar ${esc(teamName)} en Lado A">→A</button>
            <button type="button" class="fc-ab-btn is-b ${isB ? 'is-active' : ''}" data-fc-select-team="${esc(teamName)}" data-fc-side="B" data-fc-opp="${esc(oppFallback)}" title="Fijar ${esc(teamName)} en Lado B">→B</button>
        </span>`;
    }

    function coverLabel(code) {
        if (code === 'COVER') return 'Cubre';
        if (code === 'HALF_WIN') return '½✓';
        if (code === 'NO_COVER') return 'Falla';
        if (code === 'HALF_LOSS') return '½✕';
        if (code === 'PUSH') return 'Nulo';
        return '-';
    }

    function resolveRowCovCode(row) {
        if (!row || typeof row !== 'object') return 'SIN_DATO';
        return row.ah_cover_detail || row.ah_cover || row.ah_eval?.code || 'SIN_DATO';
    }

    function coverCssClass(code) {
        if (code === 'COVER' || code === 'HALF_WIN' || code === 'NO_COVER' || code === 'HALF_LOSS' || code === 'PUSH') {
            return `is-${code}`;
        }
        return 'is-SIN_DATO';
    }

    function resCellClass(wdl) {
        if (wdl === 'W' || wdl === 'D' || wdl === 'L') {
            return `fc-cell-colored fc-cell-res is-${wdl}`;
        }
        return '';
    }

    function covCellClass(code) {
        const cls = coverCssClass(code);
        if (cls === 'is-SIN_DATO') return 'fc-cell-cov is-SIN_DATO';
        return `fc-cell-colored fc-cell-cov ${cls}`;
    }

    function ouCellClass(ouRes) {
        if (ouRes === 'OVER' || ouRes === 'UNDER' || ouRes === 'PUSH') {
            return `fc-cell-colored fc-cell-ou is-${esc(ouRes)}`;
        }
        return 'fc-cell-ou is-SIN_DATO';
    }

    function ouArrowHtml(ouStr, ouRes) {
        const cleanOu = esc(ouStr || '-');
        if (!ouRes || ouRes === 'SIN_DATO') {
            return `<span class="fc-ou-pill is-SIN_DATO">${cleanOu}</span>`;
        }
        const tag = ouRes === 'OVER' ? '↑O' : (ouRes === 'UNDER' ? '↓U' : '=P');
        return `<span class="fc-ou-pill is-${esc(ouRes)}">${cleanOu} ${tag}</span>`;
    }

    function calcSummaryFromRows(rows) {
        const list = Array.isArray(rows) ? rows : [];
        let w = 0, d = 0, l = 0, cw = 0, cl = 0, cp = 0, ov = 0, un = 0, op = 0;
        let gfSum = 0, gaSum = 0, scoredN = 0;
        let favN = 0, favCw = 0, favDec = 0, dogN = 0, dogCw = 0, dogDec = 0;

        list.forEach((r) => {
            if (r.wdl === 'W') w += 1;
            else if (r.wdl === 'D') d += 1;
            else if (r.wdl === 'L') l += 1;

            const covRaw = r.ah_cover || r.ah_eval?.code || 'SIN_DATO';
            const isCw = covRaw === 'COVER' || covRaw === 'HALF_WIN';
            const isCl = covRaw === 'NO_COVER' || covRaw === 'HALF_LOSS';
            if (isCw) cw += 1;
            else if (isCl) cl += 1;
            else if (covRaw === 'PUSH') cp += 1;

            if (r.ou_res === 'OVER') ov += 1;
            else if (r.ou_res === 'UNDER') un += 1;
            else if (r.ou_res === 'PUSH') op += 1;

            if (typeof r.goals_for === 'number' && typeof r.goals_against === 'number') {
                gfSum += r.goals_for;
                gaSum += r.goals_against;
                scoredN += 1;
            }

            const role = resolveRowTeamRole(r);
            if (role === 'FAV') {
                favN += 1;
                if (isCw) { favCw += 1; favDec += 1; }
                else if (isCl) favDec += 1;
            } else if (role === 'DOG') {
                dogN += 1;
                if (isCw) { dogCw += 1; dogDec += 1; }
                else if (isCl) dogDec += 1;
            }
        });
        const ahDec = cw + cl;
        const ouDec = ov + un;
        return {
            total: list.length,
            wins: w, draws: d, losses: l,
            cover_wins: cw, cover_losses: cl, cover_push: cp,
            cover_pct: ahDec ? Math.round((cw * 1000) / ahDec) / 10 : null,
            overs: ov, unders: un, ou_push: op,
            over_pct: ouDec ? Math.round((ov * 1000) / ouDec) / 10 : null,
            goals_for_avg: scoredN ? Math.round((gfSum * 100) / scoredN) / 100 : null,
            goals_against_avg: scoredN ? Math.round((gaSum * 100) / scoredN) / 100 : null,
            fav_n: favN, fav_cover_wins: favCw,
            fav_cover_pct: favDec ? Math.round((favCw * 1000) / favDec) / 10 : null,
            dog_n: dogN, dog_cover_wins: dogCw,
            dog_cover_pct: dogDec ? Math.round((dogCw * 1000) / dogDec) / 10 : null,
        };
    }

    function summaryPillsHtml(sum) {
        if (!sum) return '';
        const coverTxt = sum.cover_pct !== null && sum.cover_pct !== undefined ? `${sum.cover_pct}%` : '-';
        const overTxt = sum.over_pct !== null && sum.over_pct !== undefined ? `${sum.over_pct}%` : '-';
        const favBit = sum.fav_n > 0 ? `<span class="fc-kpi-sep">·</span><span class="is-fav" title="AH cubierto como Favorito (${sum.fav_cover_wins}/${sum.fav_n})">Fav ${sum.fav_cover_pct != null ? `${sum.fav_cover_pct}%` : `${sum.fav_cover_wins}/${sum.fav_n}`}</span>` : '';
        const dogBit = sum.dog_n > 0 ? `<span class="fc-kpi-sep">·</span><span class="is-dog" title="AH cubierto como No Favorito (${sum.dog_cover_wins}/${sum.dog_n})">Dog ${sum.dog_cover_pct != null ? `${sum.dog_cover_pct}%` : `${sum.dog_cover_wins}/${sum.dog_n}`}</span>` : '';
        const gfBit = sum.goals_for_avg != null ? `<span class="fc-kpi-sep">·</span><span title="Goles favor / contra por partido">${sum.goals_for_avg}/${sum.goals_against_avg ?? '-'} g/p</span>` : '';
        return `<div class="fc-kpi-line">
            <strong>${sum.total} PJ</strong>
            <span class="fc-kpi-sep">·</span>
            <span class="is-green">${sum.wins}V</span>
            <span class="is-amber">${sum.draws}E</span>
            <span class="is-red">${sum.losses}D</span>
            <span class="fc-kpi-sep">·</span>
            <span title="AH (${sum.cover_wins}C / ${sum.cover_losses}NC / ${sum.cover_push}P)">AH <strong>${coverTxt}</strong></span>
            ${favBit}
            ${dogBit}
            <span class="fc-kpi-sep">·</span>
            <span class="is-teal" title="Over/Under (${sum.overs}O / ${sum.unders}U)">Over ${overTxt}</span>
            ${gfBit}
        </div>`;
    }

    async function fetchJson(url, options = {}) {
        const resp = await fetch(url, options);
        const body = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            throw new Error(body.error || body.message || `HTTP ${resp.status}`);
        }
        return body;
    }

    function preSeedCachesFromCard(card) {
        if (!card || typeof card !== 'object') return;
        ['prev_home', 'prev_away', 'h2h_stadium', 'h2h_general', 'h2h_col3', 'ind_local', 'ind_visitante'].forEach((k) => {
            const n = card[k];
            if (!n || typeof n !== 'object') return;
            if (Array.isArray(n.stats_rows) && n.stats_rows.length) {
                const mid = String(n.match_id || '').replace(/\D/g, '');
                const payload = {
                    status: 'success',
                    match_id: mid,
                    stats: n.stats_rows,
                    home_red: n.home_red,
                    away_red: n.away_red,
                    ou_line: n.ou || n.ou_line || '',
                    ah_line: n.ah || n.ah_line || n.handicap || '',
                };
                if (mid) state.caches.stats.set(`id:${mid}`, payload);
                const homeT = n.home_team || '';
                const awayT = n.away_team || '';
                if (homeT || awayT) {
                    state.caches.stats.set(`meta:${homeT}|${awayT}|${n.date || ''}|${n.score || ''}`, payload);
                }
            }
        });
    }

    function parseDateComparable(raw) {
        const txt = String(raw || '').trim();
        if (!txt || txt === '-' || txt === 'N/A') return null;
        const mIso = txt.match(/(\d{4})[-/](\d{1,2})[-/](\d{1,2})/);
        if (mIso) {
            return `${mIso[1].padStart(4, '0')}-${mIso[2].padStart(2, '0')}-${mIso[3].padStart(2, '0')}`;
        }
        const mLat = txt.match(/(\d{1,2})[-/](\d{1,2})[-/](\d{4})/);
        if (mLat) {
            return `${mLat[3].padStart(4, '0')}-${mLat[2].padStart(2, '0')}-${mLat[1].padStart(2, '0')}`;
        }
        return null;
    }

    function parseTargetBlindCutoff() {
        const t = state.data?.target || {};
        const txt = String(t.date || '').trim();
        const mIso = txt.match(/(\d{4})[-/](\d{1,2})[-/](\d{1,2})/);
        if (mIso) {
            return `${mIso[1].padStart(4, '0')}-${mIso[2].padStart(2, '0')}-${mIso[3].padStart(2, '0')}`;
        }
        const mMdy = txt.match(/^(\d{1,2})[-/](\d{1,2})[-/](\d{4})/);
        if (mMdy) {
            const p1 = Number(mMdy[1]);
            const p2 = Number(mMdy[2]);
            const mo = p1 > 12 ? p2 : p1;
            const dy = p1 > 12 ? p1 : p2;
            return `${mMdy[3].padStart(4, '0')}-${String(mo).padStart(2, '0')}-${String(dy).padStart(2, '0')}`;
        }
        return null;
    }

    function filterBlindHistoryResponse(resp) {
        if (!resp || typeof resp !== 'object') return resp;
        if (!(IS_BLIND || state.data?.target?.is_blind)) return resp;
        const cutoff = parseTargetBlindCutoff();
        const targetId = String(state.data?.target?.match_id || MATCH_ID || '').replace(/\D/g, '');
        const keepRow = (r) => {
            if (!r || typeof r !== 'object') return false;
            const rMid = String(r.match_id || r.matchIndex || r.id || '').replace(/\D/g, '');
            if (targetId && rMid && rMid === targetId) return false;
            if (cutoff) {
                const rDate = parseDateComparable(r.date || r.match_date || r.date_txt);
                if (rDate && rDate >= cutoff) return false;
            }
            return true;
        };
        const out = { ...resp };
        if (Array.isArray(out.matches)) out.matches = out.matches.filter(keepRow);
        if (Array.isArray(out.venue_matches)) out.venue_matches = out.venue_matches.filter(keepRow);
        if (Array.isArray(out.all_matches)) out.all_matches = out.all_matches.filter(keepRow);
        return out;
    }

    function updateTopbar() {
        const t = state.data?.target || {};
        const blindActive = IS_BLIND || Boolean(t.is_blind);
        const blindBadge = $('fc-blind-badge');
        if (blindBadge) blindBadge.classList.toggle('d-none', !blindActive);
        if (blindActive) {
            $('fc-btn-estudio')?.classList.add('d-none');
            $('fc-btn-refresh')?.classList.add('d-none');
            $('fc-btn-patron2')?.classList.add('d-none');
        }
        const titleEl = $('fc-title-teams');
        const metaEl = $('fc-title-meta');
        if (titleEl) {
            titleEl.innerHTML = `<span class="text-info">${esc(t.home || 'Local')}</span> <span class="opacity-50 mx-1">vs</span> <span class="text-warning">${esc(t.away || 'Visitante')}</span>`;
        }
        const ahNum = parseAhNum(t.ah);
        const favHint = ahNum === null ? '' : (ahNum > 0.01 ? 'Fav Local' : (ahNum < -0.01 ? 'Fav Visita' : 'Parejo'));
        if (metaEl) {
            metaEl.innerHTML = `
                <span class="fc-meta-chip">${esc(t.league_name || t.league_id || '-')}</span>
                <span class="fc-meta-sep">·</span>
                <span class="fc-meta-chip">${esc(t.date || '-')}</span>
                <span class="fc-meta-sep">·</span>
                <span class="fc-meta-chip" title="Línea NowGoal">${favHint ? `${favHint} ` : ''}AH ${esc(t.ah || '-')}</span>
                <span class="fc-meta-sep">·</span>
                <span class="fc-meta-chip">O/U ${esc(t.ou || '-')}</span>
                <span class="fc-meta-sep">·</span>
                <span class="fc-meta-chip">${esc(blindActive ? '?:? (Oculto)' : (t.score || '?:?'))}</span>
                ${state.data?.hydrated_from_live ? '<span class="fc-meta-sep">·</span><span class="fc-meta-chip is-live">En vivo ✓</span>' : ''}
            `;
        }
        const ccBadge = $('fc-tab-common-count');
        if (ccBadge) {
            ccBadge.textContent = String((state.data?.common_rivals || []).length);
        }
        const h2hBadge = $('fc-tab-h2h-count');
        if (h2hBadge) {
            h2hBadge.textContent = String((state.data?.h2h_history || []).length);
        }
    }

    function buildRowActionButtonsHtml(opts) {
        const attrs = [
            `data-mid="${esc(opts.matchId || '')}"`,
            `data-home="${esc(opts.homeTeam || '')}"`,
            `data-away="${esc(opts.awayTeam || '')}"`,
            `data-date="${esc(opts.date || '')}"`,
            `data-score="${esc(opts.score || '')}"`,
            `data-ah="${esc(opts.ah || '')}"`,
            `data-ou="${esc(opts.ou || '')}"`,
            `data-league="${esc(opts.leagueId || '')}"`,
            `data-home-red="${esc(opts.homeRed ?? '')}"`,
            `data-away-red="${esc(opts.awayRed ?? '')}"`,
            `data-role="${esc(opts.role || 'home')}"`,
            `data-slot="${esc(opts.preferredSlot || '')}"`,
            `data-home-id="${esc(opts.homeId || '')}"`,
            `data-away-id="${esc(opts.awayId || '')}"`,
        ].join(' ');

        const inlineAttr = opts.inlineStats === false ? 'data-inline-stats="0"' : 'data-inline-stats="1"';
        const statsTitle = opts.inlineStats === false
            ? 'Ver Ataques Peligrosos y Estadísticas en Inspector Dual'
            : 'Desplegar Ataques Peligrosos y Estadísticas estilo Pre-Cacheo';
        const statsBtn = `<button type="button" class="fc-act-btn is-stats" data-fc-action="stats" ${inlineAttr} ${attrs} title="${statsTitle}"><i class="fa-solid fa-chart-simple me-1"></i>Stats</button>`;
        if (opts.statsOnly) return `<div class="fc-row-actions">${statsBtn}</div>`;
        return `<div class="fc-row-actions">
            ${statsBtn}
            <button type="button" class="fc-act-btn is-col3" data-fc-action="col3" ${attrs} title="Cargar H2H Col3">C3</button>
            <button type="button" class="fc-act-btn is-mov" data-fc-action="mov" ${attrs} title="Cargar Mov. Histórico">⇄</button>
        </div>`;
    }

    function renderStandingsMini(st, isHome) {
        if (!st || typeof st !== 'object') return '';
        const rank = st.ranking ? `<div class="fw-bold text-dark">[#${esc(st.ranking)}]</div>` : '';
        const gen = st.total_pj ? `<div class="fc-row0-sub">G: ${esc(st.total_v)}-${esc(st.total_e)}-${esc(st.total_d)} (${esc(st.total_pj)}) · ${esc(st.total_gf)}:${esc(st.total_gc)}</div>` : '';
        const specPrefix = isHome ? 'L' : 'V';
        const spec = st.specific_pj ? `<div class="fc-row0-sub">${specPrefix}: ${esc(st.specific_v)}-${esc(st.specific_e)}-${esc(st.specific_d)} (${esc(st.specific_pj)})</div>` : '';
        return rank + gen + spec;
    }

    function pc0ParseScore(scoreStr) {
        const m = String(scoreStr || '').trim().match(/(\d+)\s*[:\-]\s*(\d+)/);
        if (!m) return null;
        const home = Number(m[1]);
        const away = Number(m[2]);
        if (!Number.isFinite(home) || !Number.isFinite(away)) return null;
        return { home, away, total: home + away, text: `${home}:${away}` };
    }

    function pc0AsianCat(teamGoals, oppGoals, ahValue) {
        if (teamGoals == null || oppGoals == null || ahValue == null || Number.isNaN(Number(ahValue))) return 'UNKNOWN';
        const finalDiff = (teamGoals - oppGoals) + Number(ahValue);
        if (finalDiff > 0.001) return 'HOME_WIN';
        if (finalDiff < -0.001) return 'AWAY_WIN';
        return 'DRAW';
    }

    function pc0CalcWdl(scoreStr, ahForTeam, isHomePersp) {
        const sc = pc0ParseScore(scoreStr);
        if (!sc) return null;
        return isHomePersp
            ? pc0AsianCat(sc.home, sc.away, ahForTeam)
            : pc0AsianCat(sc.away, sc.home, ahForTeam);
    }

    function pc0CoverResToWdl(cat) {
        if (cat === 'HOME_WIN') return 'WIN';
        if (cat === 'AWAY_WIN') return 'LOSS';
        if (cat === 'DRAW') return 'DRAW';
        return '';
    }

    function pc0GetPrevHomeWdl(scoreStr, currentAhNum) {
        const sc = pc0ParseScore(scoreStr);
        if (!sc) return '';
        if (currentAhNum !== null && Number.isFinite(currentAhNum)) {
            return pc0CoverResToWdl(pc0CalcWdl(scoreStr, -currentAhNum, true));
        }
        return sc.home > sc.away ? 'WIN' : (sc.home < sc.away ? 'LOSS' : 'DRAW');
    }

    function pc0GetPrevAwayWdl(scoreStr, currentAhNum) {
        const sc = pc0ParseScore(scoreStr);
        if (!sc) return '';
        if (currentAhNum !== null && Number.isFinite(currentAhNum)) {
            return pc0CoverResToWdl(pc0CalcWdl(scoreStr, currentAhNum, false));
        }
        return sc.away > sc.home ? 'WIN' : (sc.away < sc.home ? 'LOSS' : 'DRAW');
    }

    function pc0WdlTextClass(wdl) {
        if (wdl === 'WIN' || wdl === 'COVER') return 'is-win';
        if (wdl === 'LOSS' || wdl === 'NO_COVER') return 'is-loss';
        if (wdl === 'DRAW' || wdl === 'PUSH') return 'is-push';
        return 'is-neutral';
    }

    function pc0CalcH2hCover(scoreStr, currentAhNum, isInverted = false) {
        const sc = pc0ParseScore(scoreStr);
        if (!sc || currentAhNum === null || !Number.isFinite(currentAhNum)) return null;
        const favIsLocal = currentAhNum > 0;
        const absAh = Math.abs(currentAhNum);
        const diff = isInverted
            ? (favIsLocal ? (sc.away - sc.home) : (sc.home - sc.away))
            : (favIsLocal ? (sc.home - sc.away) : (sc.away - sc.home));
        const finalDiff = diff - absAh;
        if (finalDiff > 0.001) return 'COVER';
        if (finalDiff < -0.001) return 'NO_COVER';
        return 'PUSH';
    }

    function pc0GetIndCoverStatus(scoreStr, localia, isSubjectHome, currentAhNum) {
        const sc = pc0ParseScore(scoreStr);
        if (!sc || currentAhNum === null || !Number.isFinite(currentAhNum) || !localia) return null;
        const isSubjectLocalInInd = /^(L|H|LOCAL|HOME)$/i.test(String(localia).trim());
        const subjectAh = isSubjectHome ? currentAhNum : -currentAhNum;
        const wdl = isSubjectLocalInInd
            ? pc0CalcWdl(scoreStr, subjectAh, true)
            : pc0CalcWdl(scoreStr, -subjectAh, false);
        if (wdl === 'HOME_WIN') return 'COVER';
        if (wdl === 'AWAY_WIN') return 'NO_COVER';
        if (wdl === 'DRAW') return 'PUSH';
        return null;
    }

    function pc0WantsVal(v) {
        if (v === undefined || v === null) return false;
        const s = String(v).trim();
        return s !== '' && s !== 'undefined' && s !== 'null' && s !== 'N/A';
    }

    function pc0FormatTeamWithRed(teamName, redVal, isHome) {
        const r = (redVal !== null && redVal !== undefined && redVal !== '' && redVal !== 'null' && redVal !== '0')
            ? parseInt(redVal, 10)
            : 0;
        const cls = isHome ? 'fc-pc0-team-h' : 'fc-pc0-team-a';
        const redHtml = r > 0
            ? `<span class="fc-pc0-red-badge" title="${r} tarjeta(s) roja(s)">🟥${r > 1 ? r : ''}</span>`
            : '';
        return `<span class="${cls}">${esc(teamName)}</span>${redHtml}`;
    }

    function pc0MakeCellStatsBtn(opts) {
        if (!opts || !opts.score || opts.score === '-' || opts.score === '?:?' || opts.score === '?-?' || opts.score === '??') {
            return '';
        }
        const hR = (opts.homeRed !== null && opts.homeRed !== undefined && opts.homeRed !== '' && opts.homeRed !== 'null' && opts.homeRed !== '0')
            ? parseInt(opts.homeRed, 10)
            : 0;
        const aR = (opts.awayRed !== null && opts.awayRed !== undefined && opts.awayRed !== '' && opts.awayRed !== 'null' && opts.awayRed !== '0')
            ? parseInt(opts.awayRed, 10)
            : 0;
        const redDot = (hR > 0 || aR > 0)
            ? `<span class="fc-pc0-red-dot" title="Hubo tarjeta roja en este partido (${hR}-${aR})"></span>`
            : '';
        const cleanOu = pc0WantsVal(opts.ou) && String(opts.ou).trim() !== '-' ? String(opts.ou).trim() : '';
        return `<div class="fc-pc0-stats-wrap">
            <button type="button" class="fc-pc0-stats-btn"
                data-fc-action="stats"
                data-inline-stats="1"
                data-pc0-key="${esc(opts.pc0Key || '')}"
                data-mid="${esc(opts.matchId || '')}"
                data-home="${esc(opts.homeTeam || '')}"
                data-away="${esc(opts.awayTeam || '')}"
                data-date="${esc(opts.date || '')}"
                data-score="${esc(opts.score || '')}"
                data-ah="${esc(opts.ah || '')}"
                data-ou="${esc(cleanOu)}"
                data-league="${esc(opts.leagueId || '')}"
                data-home-red="${esc(hR || '')}"
                data-away-red="${esc(aR || '')}"
                data-role="${esc(opts.role || 'home')}"
                data-slot="${esc(opts.preferredSlot || '')}"
                title="Ver estadísticas en esta celda${cleanOu ? ` · O/U ${esc(cleanOu)}` : ''}">
                <i class="fa-solid fa-chart-simple"></i> Stats${redDot}
            </button>
        </div>`;
    }

    function pc0BuildFallbackTeamLeagueSummary(side, standings, tables, target) {
        const isNeutral = Boolean(target?.is_neutral_venue);
        const specificLabel = isNeutral ? 'N10' : (side === 'home' ? 'L' : 'V');
        const allRows = (side === 'home' ? tables?.home_all : tables?.away_all) || [];
        const venRows = (side === 'home' ? tables?.home_venue : tables?.away_venue) || [];
        const hasSameFlag = allRows.some((r) => typeof r?.same_league === 'boolean') || venRows.some((r) => typeof r?.same_league === 'boolean');
        const sameAll = hasSameFlag ? allRows.filter((r) => r?.same_league) : allRows;
        const sameVen = hasSameFlag ? venRows.filter((r) => r?.same_league) : venRows;

        const summarizeScope = (rows, prefix) => {
            const stPj = standings && pc0WantsVal(standings[`${prefix}_pj`]) ? Number(standings[`${prefix}_pj`]) : null;
            const stV = standings && pc0WantsVal(standings[`${prefix}_v`]) ? Number(standings[`${prefix}_v`]) : null;
            const stE = standings && pc0WantsVal(standings[`${prefix}_e`]) ? Number(standings[`${prefix}_e`]) : null;
            const stD = standings && pc0WantsVal(standings[`${prefix}_d`]) ? Number(standings[`${prefix}_d`]) : null;

            let w = 0, d = 0, l = 0, ov = 0, un = 0, pu = 0;
            rows.forEach((r) => {
                if (r.wdl === 'W') w += 1;
                else if (r.wdl === 'D') d += 1;
                else if (r.wdl === 'L') l += 1;
                if (r.ou_res === 'OVER') ov += 1;
                else if (r.ou_res === 'UNDER') un += 1;
                else if (r.ou_res === 'PUSH') pu += 1;
            });

            let formText = 'N/D';
            if (!(isNeutral && prefix === 'specific') && stV !== null && stE !== null && stD !== null && Number.isFinite(stV)) {
                formText = `${stV}-${stE}-${stD}${stPj ? ` (${stPj})` : ''}`;
            } else if (rows.length > 0) {
                formText = `${w}-${d}-${l} (${rows.length})`;
            }

            const ouDec = ov + un;
            const ouTotal = ov + un + pu;
            return {
                form_text: formText,
                over_pct: ouDec ? Math.round((ov * 100) / ouDec) : null,
                under_pct: ouDec ? Math.round((un * 100) / ouDec) : null,
                ou_total: ouTotal,
                matches_count: rows.length,
            };
        };

        const general = summarizeScope(sameAll, 'total');
        const specific = summarizeScope(isNeutral ? sameAll.slice(0, 10) : sameVen, 'specific');
        return {
            specific_label: specificLabel,
            general,
            specific,
            no_same_league_history: sameAll.length === 0 && allRows.length > 0 && general.form_text === 'N/D',
        };
    }

    function pc0RenderTeamCell(side, teamName, oppName, standings, leagueSummary) {
        const isHome = side === 'home';
        const t = state.data?.target || {};
        const teamId = isHome ? t.home_id : t.away_id;
        const liveInfo = lookupTeamStanding(teamName, teamId);
        const liveBadgeHtml = renderPosBadge(teamName, { teamId, sameLeague: true, showPoints: true });
        const fallbackRank = standings && pc0WantsVal(standings.ranking) ? `[${standings.ranking}]` : '';
        const specLabel = leagueSummary?.specific_label || (isHome ? 'L' : 'V');
        const renderOuHtml = (sc) => {
            const ov = sc?.over_pct;
            const un = sc?.under_pct;
            const tot = sc?.ou_total || 0;
            if (ov === null || ov === undefined || un === null || un === undefined || (ov + un) <= 0) {
                return '<span class="fc-pc0-ou-muted">N/D</span>';
            }
            const ovCls = ov > un ? 'fc-pc0-ou-over' : 'fc-pc0-ou-muted';
            const unCls = un > ov ? 'fc-pc0-ou-under' : 'fc-pc0-ou-muted';
            return `<span class="${ovCls}">O ${Math.round(ov)}%</span><span class="fc-pc0-ou-muted"> · </span><span class="${unCls}">U ${Math.round(un)}%</span> <span class="fc-pc0-ou-muted">(${tot})</span>`;
        };
        const gen = leagueSummary?.general || {};
        const spec = leagueSummary?.specific || {};
        const splitRankHtml = liveInfo
            ? `<div class="fc-pc0-rank d-flex align-items-center justify-content-center gap-1 flex-wrap">${liveBadgeHtml}${liveInfo.home_pos || liveInfo.away_pos ? `<span class="text-muted" style="font-size:.62rem;">(${isHome ? `L#${liveInfo.home_pos || '-'}` : `V#${liveInfo.away_pos || '-'}`})</span>` : ''}</div>`
            : (fallbackRank ? `<div class="fc-pc0-rank">${esc(fallbackRank)}</div>` : '');

        return `<td class="fc-pc0-td-team ${isHome ? 'is-home' : 'is-away'}">
            <div class="fc-pc0-team-head">
                <button type="button" class="fc-pc0-team-link ${isHome ? 'is-home' : 'is-away'}"
                    data-fc-open-inline-history="${esc(teamName)}"
                    data-opp="${esc(oppName)}"
                    data-team-id="${esc((isHome ? state.data?.target?.home_id : state.data?.target?.away_id) || '')}"
                    data-default-venue="all"
                    data-opp-venue="all"
                    title="Ver historial reciente de ${esc(teamName)}">
                    ${esc(teamName)}
                </button>
                ${buildQuickAbBtnsHtml(teamName, oppName)}
            </div>
            ${splitRankHtml}
            <div class="fc-pc0-league-stats">
                <div class="fc-pc0-league-row"><span class="fc-pc0-league-lbl">G:</span><span class="fc-pc0-league-val">${esc(gen.form_text || 'N/D')}</span></div>
                <div class="fc-pc0-league-row"><span class="fc-pc0-league-lbl">${esc(specLabel)}:</span><span class="fc-pc0-league-val">${esc(spec.form_text || 'N/D')}</span></div>
                <div class="fc-pc0-league-row"><span class="fc-pc0-league-lbl">O/U G:</span><span>${renderOuHtml(gen)}</span></div>
                <div class="fc-pc0-league-row"><span class="fc-pc0-league-lbl">O/U ${esc(specLabel)}:</span><span>${renderOuHtml(spec)}</span></div>
                ${leagueSummary?.no_same_league_history ? '<div class="fc-pc0-league-empty">Sin historial en esta liga</div>' : ''}
            </div>
        </td>`;
    }

    function pc0RenderPrevCell(node, side, target, currentAhNum) {
        const isHome = side === 'home';
        const focusTeam = isHome ? (target.home || 'Local') : (target.away || 'Visitante');
        if (!node || (!pc0WantsVal(node.score) && !pc0WantsVal(node.ah) && !node.home_team && !node.away_team)) {
            return '<td class="fc-pc0-td-prev"><span class="text-muted">-</span></td>';
        }
        let rHome = node.home_team || '';
        let rAway = node.away_team || '';
        if ((!rHome || !rAway) && node.rival) {
            const parts = String(node.rival).split(' vs ');
            if (parts.length > 1) {
                rHome = parts[0].trim();
                rAway = parts[1].trim();
            } else if (isHome) {
                rHome = focusTeam;
                rAway = node.rival;
            } else {
                rHome = node.rival;
                rAway = focusTeam;
            }
        }
        const ahDisp = pc0WantsVal(node.ah) ? formatNumClean(parseAhNum(node.ah) ?? node.ah) : '-';
        const wdl = isHome
            ? pc0GetPrevHomeWdl(node.score, currentAhNum)
            : pc0GetPrevAwayWdl(node.score, currentAhNum);
        const scoreCls = pc0WdlTextClass(wdl);
        const isDiff = Boolean(node.is_different_league || node.is_general_fallback);
        const statsBtn = pc0MakeCellStatsBtn({
            pc0Key: isHome ? 'prev_home' : 'prev_away',
            matchId: node.match_id || '',
            homeTeam: rHome,
            awayTeam: rAway,
            date: node.date || '',
            score: node.score || '',
            ah: ahDisp !== '-' ? ahDisp : '',
            ou: node.ou || node.ou_line || '',
            leagueId: node.league_id || node.league || '',
            homeRed: node.home_red,
            awayRed: node.away_red,
            role: side,
            preferredSlot: isHome ? 'A' : 'B',
        });

        return `<td class="fc-pc0-td-prev ${isDiff ? 'fc-pc0-diff-league' : ''}">
            <div class="fc-pc0-cell-col">
                ${pc0WantsVal(node.date) ? `<div class="fc-pc0-date">${esc(node.date)}</div>` : ''}
                ${node.is_general_fallback ? '<div><span class="badge bg-warning text-dark fc-pc0-mini-badge">GENERAL · MISMA LIGA</span></div>' : ''}
                <div class="fc-pc0-top-pair">
                    <span class="fc-pc0-ah">${esc(ahDisp)}</span>
                    <span class="fc-pc0-score ${scoreCls}">${esc(node.score || '-')}</span>
                </div>
                <div class="fc-pc0-teams-line" title="${esc(rHome)} vs ${esc(rAway)}">
                    ${pc0FormatTeamWithRed(rHome || '-', node.home_red, true)}
                    <span class="fc-pc0-vs">vs</span>
                    ${pc0FormatTeamWithRed(rAway || '-', node.away_red, false)}
                </div>
                ${statsBtn}
            </div>
        </td>`;
    }

    function pc0RenderH2hCell(node, isGeneral, target, currentAhNum) {
        if (!node || ((!pc0WantsVal(node.movement) || node.movement === 'N/A') && (!pc0WantsVal(node.score) || node.score === '?:?' || node.score === '?-?'))) {
            return '<td class="fc-pc0-td-h2h text-center"><span class="text-muted">-</span></td>';
        }
        const hasMov = pc0WantsVal(node.movement) && node.movement !== 'N/A';
        const hasScore = pc0WantsVal(node.score) && node.score !== '?:?' && node.score !== '?-?';
        const movDisplay = hasMov ? String(node.movement).replace(/->/g, '→') : (hasScore ? 'Histórico' : '-');
        const cov = hasScore ? pc0CalcH2hCover(node.score, currentAhNum, isGeneral) : null;
        const colorCls = (isGeneral && currentAhNum === 0) ? 'is-neutral' : pc0WdlTextClass(cov);
        const hTeam = node.home_team || (isGeneral ? (target.away || '') : (target.home || ''));
        const aTeam = node.away_team || (isGeneral ? (target.home || '') : (target.away || ''));
        const statsBtn = hasScore ? pc0MakeCellStatsBtn({
            pc0Key: isGeneral ? 'h2h_general' : 'h2h_stadium',
            matchId: node.match_id || '',
            homeTeam: hTeam,
            awayTeam: aTeam,
            date: node.date || '',
            score: node.score || '',
            ah: hasMov ? node.movement : (node.ah || ''),
            ou: node.ou || node.ou_line || '',
            leagueId: target.league_id || '',
            homeRed: node.home_red,
            awayRed: node.away_red,
            role: isGeneral ? 'away' : 'home',
            preferredSlot: isGeneral ? 'B' : 'A',
        }) : '';

        return `<td class="fc-pc0-td-h2h text-center ${node.is_different_league ? 'fc-pc0-diff-league' : ''}">
            <div class="fc-pc0-cell-col align-items-center">
                ${pc0WantsVal(node.date) && node.date !== 'N/A' ? `<div class="fc-pc0-date">${esc(node.date)}</div>` : ''}
                <div class="fc-pc0-mov ${colorCls}">${esc(movDisplay)}</div>
                ${hasScore ? `<div class="fc-pc0-h2h-score ${colorCls}">${esc(node.score)}</div>` : ''}
                ${statsBtn}
            </div>
        </td>`;
    }

    function pc0RenderCol3Cell(card, target, currentAhNum) {
        const col3 = card?.h2h_col3;
        if (!col3) {
            return '<td class="fc-pc0-td-col3 text-center"><span class="text-muted">-</span></td>';
        }
        const mirrorScore = pc0WantsVal(col3.score)
            ? String(col3.score)
            : (col3.goles_home !== undefined && col3.goles_away !== undefined ? `${col3.goles_home}:${col3.goles_away}` : '');
        const rawAh = col3.ah !== undefined && col3.ah !== null && col3.ah !== 'undefined'
            ? col3.ah
            : (col3.handicap !== undefined && col3.handicap !== 'undefined' ? col3.handicap : null);
        if (!pc0WantsVal(rawAh) && !pc0WantsVal(mirrorScore)) {
            return '<td class="fc-pc0-td-col3 text-center"><span class="text-muted">-</span></td>';
        }

        const homeTeam = col3.home_team || col3.h2h_home_team_name || '';
        const awayTeam = col3.away_team || col3.h2h_away_team_name || '';
        const h2hHomeL = homeTeam.toLowerCase().trim();
        const h2hAwayL = awayTeam.toLowerCase().trim();
        const targetHomeL = String(target.home || '').toLowerCase().trim();
        const targetAwayL = String(target.away || '').toLowerCase().trim();

        const wdlRank = (scStr, isH) => {
            const sc = pc0ParseScore(scStr);
            if (!sc) return null;
            const d = isH ? (sc.home - sc.away) : (sc.away - sc.home);
            return d > 0 ? 2 : (d === 0 ? 1 : 0);
        };

        const favIsVisitor = currentAhNum !== null ? currentAhNum <= 0 : true;
        let favWDL = null;
        let mirrorTeamName = '';
        if (!favIsVisitor && card?.prev_home?.score) {
            const phH = String(card.prev_home.home_team || '').toLowerCase().trim();
            const favPlayedH = phH.includes(targetHomeL) || targetHomeL.includes(phH);
            favWDL = wdlRank(card.prev_home.score, favPlayedH);
            if (card.prev_away) {
                const paH = String(card.prev_away.home_team || '').toLowerCase().trim();
                const paA = String(card.prev_away.away_team || '').toLowerCase().trim();
                const visInPaH = paH.includes(targetAwayL) || targetAwayL.includes(paH);
                mirrorTeamName = visInPaH ? paA : paH;
            }
        } else if (favIsVisitor && card?.prev_away?.score) {
            const paH = String(card.prev_away.home_team || '').toLowerCase().trim();
            const favPlayedH = paH.includes(targetAwayL) || targetAwayL.includes(paH);
            favWDL = wdlRank(card.prev_away.score, favPlayedH);
            if (card.prev_home) {
                const phH = String(card.prev_home.home_team || '').toLowerCase().trim();
                const phA = String(card.prev_home.away_team || '').toLowerCase().trim();
                const locInPhH = phH.includes(targetHomeL) || targetHomeL.includes(phH);
                mirrorTeamName = locInPhH ? phA : phH;
            }
        }

        let mirrorCompType = '';
        let mirrorWDL = null;
        if (mirrorTeamName) {
            const mIsH = h2hHomeL.includes(mirrorTeamName) || mirrorTeamName.includes(h2hHomeL);
            const mIsA = h2hAwayL.includes(mirrorTeamName) || mirrorTeamName.includes(h2hAwayL);
            const baseType = mIsH ? 'directa' : (mIsA ? 'inversa' : '');
            mirrorCompType = (favIsVisitor && baseType) ? (baseType === 'directa' ? 'inversa' : 'directa') : baseType;
            if (mirrorScore && (mIsH || mIsA)) {
                mirrorWDL = wdlRank(mirrorScore, mIsH);
            }
        }

        let perfStatus = '';
        if (favWDL !== null && mirrorWDL !== null) {
            perfStatus = favWDL > mirrorWDL ? 'MEJORA' : (favWDL === mirrorWDL ? 'IGUALA' : 'EMPEORA');
        }
        const perfCls = perfStatus === 'MEJORA' ? 'is-win' : (perfStatus === 'EMPEORA' ? 'is-loss' : (perfStatus === 'IGUALA' ? 'is-push' : 'is-neutral'));

        const mirrorAhNum = parseAhNum(rawAh);
        const mirrorSc = pc0ParseScore(mirrorScore);
        let mirrorCoverStatus = col3.cover_status || '';
        if (mirrorSc && mirrorAhNum !== null) {
            const margin = mirrorAhNum > 0 ? (mirrorSc.home - mirrorSc.away) : (mirrorSc.away - mirrorSc.home);
            const absAh = Math.abs(mirrorAhNum);
            mirrorCoverStatus = margin > absAh ? 'CUBIERTO' : (margin < absAh ? 'NO_CUBIERTO' : 'PUSH');
        }

        let ahMovement = '';
        if (currentAhNum !== null && mirrorAhNum !== null) {
            const normAh = (val) => {
                const absV = Math.abs(val);
                const sign = val >= 0 ? 1 : -1;
                const dec = absV % 1;
                return (dec >= 0.2 && dec <= 0.8) ? sign * (Math.floor(absV) + 0.5) : sign * Math.round(absV);
            };
            const diff = Math.abs(normAh(currentAhNum)) - Math.abs(normAh(mirrorAhNum));
            ahMovement = Math.abs(diff) < 0.01 ? 'IGUAL' : (diff > 0 ? 'SUBE' : 'BAJA');
        }

        const mirrorTypeBadge = mirrorCompType === 'directa'
            ? '<span class="badge bg-info fc-pc0-mini-badge">Directa</span>'
            : (mirrorCompType === 'inversa' ? '<span class="badge bg-warning text-dark fc-pc0-mini-badge">Inversa</span>' : '');
        const coverBadge = mirrorCoverStatus === 'CUBIERTO' || mirrorCoverStatus === 'COVER'
            ? '<span class="badge bg-success fc-pc0-mini-badge">✓ Cubrió</span>'
            : (mirrorCoverStatus === 'NO_CUBIERTO' || mirrorCoverStatus === 'NO_COVER'
                ? '<span class="badge bg-danger fc-pc0-mini-badge">✗ No Cubrió</span>'
                : (mirrorCoverStatus === 'PUSH' ? '<span class="badge bg-secondary fc-pc0-mini-badge">Push</span>' : ''));
        const movBadge = ahMovement === 'SUBE'
            ? '<span class="badge bg-primary fc-pc0-mini-badge">↑ Sube</span>'
            : (ahMovement === 'BAJA'
                ? '<span class="badge bg-warning text-dark fc-pc0-mini-badge">↓ Baja</span>'
                : (ahMovement === 'IGUAL' ? '<span class="badge bg-secondary fc-pc0-mini-badge">= Igual</span>' : ''));

        const statsBtn = pc0MakeCellStatsBtn({
            pc0Key: 'h2h_col3',
            matchId: col3.match_id || '',
            homeTeam,
            awayTeam,
            date: col3.date || '',
            score: mirrorScore || '',
            ah: rawAh !== null ? String(rawAh) : '',
            ou: col3.ou || col3.ou_line || '',
            leagueId: col3.league_id || '',
            homeRed: col3.home_red,
            awayRed: col3.away_red,
            role: 'home',
            preferredSlot: 'A',
        });

        return `<td class="fc-pc0-td-col3 text-center ${col3.is_different_league ? 'fc-pc0-diff-league' : ''}">
            <div class="fc-pc0-cell-col">
                ${(perfStatus || mirrorTypeBadge) ? `<div class="fc-pc0-col3-head ${perfCls}">${esc(perfStatus || 'H2H Col3')} ${mirrorTypeBadge}</div>` : ''}
                ${pc0WantsVal(col3.date) ? `<div class="fc-pc0-date">${esc(col3.date)}</div>` : ''}
                <div class="fc-pc0-top-pair">
                    <span class="fc-pc0-ah">${esc(rawAh ?? '-')}</span>
                    <span class="fc-pc0-score">${esc(mirrorScore || '-')}</span>
                </div>
                ${(homeTeam || awayTeam) ? `<div class="fc-pc0-teams-muted">${esc(homeTeam)} vs ${esc(awayTeam)}</div>` : ''}
                ${(coverBadge || movBadge) ? `<div class="fc-pc0-badges-wrap">${coverBadge}${movBadge}</div>` : ''}
                ${statsBtn}
            </div>
        </td>`;
    }

    function pc0RenderIndCell(node, isSubjectHome, currentAhNum) {
        const ahLine = node && (pc0WantsVal(node.ah_line) ? node.ah_line : (pc0WantsVal(node.ah) ? node.ah : null));
        const score = node && pc0WantsVal(node.score) ? String(node.score) : null;
        if (!node || (!ahLine && !score)) {
            return '<td class="fc-pc0-td-ind fc-pc0-no-data"></td>';
        }
        const homeTeam = pc0WantsVal(node.home_team) ? node.home_team : '';
        const awayTeam = pc0WantsVal(node.away_team) ? node.away_team : '';
        const localia = pc0WantsVal(node.localia) ? String(node.localia) : '';
        let cov = pc0GetIndCoverStatus(score, localia, isSubjectHome, currentAhNum);
        if (!cov && node.cover_status) {
            const rawC = String(node.cover_status).toUpperCase();
            if (rawC === 'CUBIERTO' || rawC === 'COVER') cov = 'COVER';
            else if (rawC === 'NO CUBIERTO' || rawC === 'NO_COVER') cov = 'NO_COVER';
            else if (rawC === 'PUSH') cov = 'PUSH';
        }
        const scoreCls = pc0WdlTextClass(cov);
        const isLocH = /^(L|H|LOCAL|HOME)$/i.test(localia.trim());
        const statsBtn = pc0MakeCellStatsBtn({
            pc0Key: isSubjectHome ? 'ind_local' : 'ind_visitante',
            matchId: node.match_id || '',
            homeTeam,
            awayTeam,
            date: node.date || '',
            score: score || '',
            ah: ahLine || '',
            ou: node.ou || node.ou_line || '',
            leagueId: node.league_id || '',
            homeRed: node.home_red,
            awayRed: node.away_red,
            role: isSubjectHome ? 'home' : 'away',
            preferredSlot: isSubjectHome ? 'A' : 'B',
        });

        return `<td class="fc-pc0-td-ind ${node.is_different_league ? 'fc-pc0-diff-league' : ''}">
            <div class="fc-pc0-cell-col">
                ${pc0WantsVal(node.date) ? `<div class="fc-pc0-date">${esc(node.date)}</div>` : ''}
                <div class="fc-pc0-top-pair">
                    <span class="fc-pc0-ah">${esc(ahLine ?? '-')}</span>
                    <span class="fc-pc0-score ${scoreCls}">${esc(score || '-')}</span>
                </div>
                ${(homeTeam || awayTeam) ? `<div class="fc-pc0-teams-muted">${esc(homeTeam)} vs ${esc(awayTeam)}</div>` : ''}
                ${localia ? `<div class="mt-1"><span class="badge ${isLocH ? 'bg-success' : 'bg-danger'} fc-pc0-loc-badge">${isLocH ? 'H' : 'A'}</span></div>` : ''}
                ${statsBtn}
            </div>
        </td>`;
    }

    function renderRow0() {
        const container = $('fc-row0-container');
        if (!container || !state.data) return;
        const card = state.data.row0 || {};
        const cand = card.candidate || {};
        const target = state.data.target || {};
        const homeName = target.home || cand.home || 'Local';
        const awayName = target.away || cand.away || 'Visitante';

        const ahRaw = pc0WantsVal(target.ah) && target.ah !== '-' ? target.ah : (cand.ah_real ?? '-');
        const currentAhNum = parseAhNum(ahRaw);
        const ouRaw = pc0WantsVal(target.ou) && target.ou !== '-' ? target.ou : (pc0WantsVal(cand.ou_line) ? cand.ou_line : '');

        const scoreRaw = String(target.score || cand.score || '?:?').trim();
        const hasFtScore = Boolean(scoreRaw && scoreRaw !== '-' && scoreRaw !== '?:?' && scoreRaw !== '?-?' && scoreRaw !== '??');
        const ftStatsBtn = hasFtScore ? pc0MakeCellStatsBtn({
            pc0Key: 'ft',
            matchId: target.match_id || card.match_id || MATCH_ID,
            homeTeam: homeName,
            awayTeam: awayName,
            date: target.date || card.date || '',
            score: scoreRaw,
            ah: ahRaw !== '-' ? String(ahRaw) : '',
            ou: ouRaw,
            leagueId: target.league_id || '',
            role: 'home',
            preferredSlot: 'A',
        }) : '';
        const ftHtml = hasFtScore
            ? `<div class="d-flex flex-column align-items-center"><span class="fc-pc0-ft-score is-win">${esc(scoreRaw)}</span>${ftStatsBtn}</div>`
            : `<span class="fc-pc0-ft-pending">${esc(scoreRaw || '?:?')}</span>`;

        const hStandings = (card.home_standings && Object.keys(card.home_standings).length) ? card.home_standings : (cand.home_standings || {});
        const aStandings = (card.away_standings && Object.keys(card.away_standings).length) ? card.away_standings : (cand.away_standings || {});
        const hSummary = card.team_league_summary?.home || pc0BuildFallbackTeamLeagueSummary('home', hStandings, state.data.tables, target);
        const aSummary = card.team_league_summary?.away || pc0BuildFallbackTeamLeagueSummary('away', aStandings, state.data.tables, target);

        const h2hSt = card.h2h_stadium;
        const h2hGen = card.h2h_general;
        const genSameAsSt = Boolean(h2hSt && h2hGen && h2hSt.date && h2hSt.date === h2hGen.date && h2hSt.score && h2hSt.score === h2hGen.score);

        container.innerHTML = `<div class="fc-pc0-table-wrap">
            <table class="fc-pc0-table">
                <thead>
                    <tr>
                        <th class="fc-pc0-th-team">Local</th>
                        <th class="fc-pc0-th-team">Visitante</th>
                        <th class="fc-pc0-th-ah">HA</th>
                        <th class="fc-pc0-th-ft">FT</th>
                        <th class="fc-pc0-th-prev">Prev Home</th>
                        <th class="fc-pc0-th-prev">Prev Away</th>
                        <th class="fc-pc0-th-h2h">H2H Estadio</th>
                        <th class="fc-pc0-th-h2h">H2H General</th>
                        <th class="fc-pc0-th-col3">H2H Col3</th>
                        <th class="fc-pc0-th-ind">Ind. Local</th>
                        <th class="fc-pc0-th-ind">Ind. Visitante</th>
                    </tr>
                </thead>
                <tbody>
                    <tr class="fc-pc0-main-row">
                        ${pc0RenderTeamCell('home', homeName, awayName, hStandings, hSummary)}
                        ${pc0RenderTeamCell('away', awayName, homeName, aStandings, aSummary)}
                        <td class="fc-pc0-td-ah text-center">
                            <div class="fc-pc0-main-ah">${esc(ahRaw)}</div>
                            ${pc0WantsVal(ouRaw) && ouRaw !== '-' ? `<div class="fc-pc0-main-ou">${esc(ouRaw)}</div>` : ''}
                        </td>
                        <td class="fc-pc0-td-ft text-center">${ftHtml}</td>
                        ${pc0RenderPrevCell(card.prev_home, 'home', target, currentAhNum)}
                        ${pc0RenderPrevCell(card.prev_away, 'away', target, currentAhNum)}
                        ${pc0RenderH2hCell(h2hSt, false, target, currentAhNum)}
                        ${genSameAsSt ? '<td class="fc-pc0-td-h2h text-center"><span class="text-muted">-</span></td>' : pc0RenderH2hCell(h2hGen, true, target, currentAhNum)}
                        ${pc0RenderCol3Cell(card, target, currentAhNum)}
                        ${pc0RenderIndCell(card.ind_local, true, currentAhNum)}
                        ${pc0RenderIndCell(card.ind_visitante, false, currentAhNum)}
                    </tr>
                    <tr class="fc-stats-subrow fc-pc0-stats-row" style="display:none;">
                        <td colspan="11" class="fc-stats-subcell fc-pc0-stats-cell"></td>
                    </tr>
                </tbody>
            </table>
        </div>`;
    }

    function filterRowsByPerspectiveAndOutcome(rows, opts = {}) {
        const f = opts || {};
        const q = normTeam(f.search || '');
        const roleFilter = f.roleFilter || 'all';
        const outcomeFilter = f.outcomeFilter || 'all';
        const limitNum = f.limit && f.limit !== '20' && f.limit !== 'all' ? Number(f.limit) : null;
        const targetLid = normLeagueId(f.targetLeagueId || state.data?.target?.league_id);
        const hasBoolFlag = (rows || []).some((x) => typeof x?.same_league === 'boolean');
        const enforceSameLeague = Boolean((f.sameLeagueOnly || f.scope === 'same_league') && (targetLid || hasBoolFlag));

        let out = (rows || []).filter((r) => {
            if (enforceSameLeague && !rowMatchesTargetLeague(r, targetLid)) return false;
            if (f.onlyCommon && !r.is_common_all && !r.has_common_rival) return false;
            if (f.onlySimAh && !r.is_similar_ah) return false;

            if (roleFilter === 'FAV' || roleFilter === 'DOG') {
                if (resolveRowTeamRole(r) !== roleFilter) return false;
            }

            if (outcomeFilter && outcomeFilter !== 'all') {
                const cov = r.ah_cover_detail || r.ah_cover || r.ah_eval?.code || 'SIN_DATO';
                const ouRes = r.ou_res || 'SIN_DATO';
                if (outcomeFilter === 'COVER' && cov !== 'COVER' && cov !== 'HALF_WIN') return false;
                if (outcomeFilter === 'NO_COVER' && cov !== 'NO_COVER' && cov !== 'HALF_LOSS') return false;
                if (outcomeFilter === 'OVER' && ouRes !== 'OVER') return false;
                if (outcomeFilter === 'UNDER' && ouRes !== 'UNDER') return false;
            }

            if (q && !normTeam(r.rival).includes(q) && !normTeam(r.league_id).includes(q)) return false;
            return true;
        });

        if (limitNum && Number.isFinite(limitNum) && limitNum > 0) {
            out = out.slice(0, limitNum);
        }
        return out;
    }

    function filterTableRows(rows) {
        return filterRowsByPerspectiveAndOutcome(rows, {
            ...state.filters,
            targetLeagueId: state.data?.target?.league_id || '',
        });
    }

    function renderPreCacheoTeamSection(teamName, sideRole, oppTeam, rows, sum, scopeTag) {
        const useAll = state.filters.scope === 'all';
        const roleCls = useAll ? 'is-all' : (sideRole === 'home' ? 'is-home' : 'is-away');
        const vsLabel = sideRole === 'home' ? 'vs Vis' : 'vs Loc';
        const defaultVenue = useAll ? 'all' : (sideRole === 'home' ? 'home' : 'away');
        const oppDefaultVenue = defaultVenue === 'home' ? 'away' : (defaultVenue === 'away' ? 'home' : 'all');
        const preferredSlot = sideRole === 'home' ? 'A' : 'B';

        const rowsHtml = rows.length ? rows.map((r) => {
            const wdlClass = (r.wdl === 'W' || r.wdl === 'D' || r.wdl === 'L') ? r.wdl : 'D';
            const commonCls = r.is_common_all ? 'fc-row-common' : '';
            const venueBadge = `<span class="fc-pc-venue-badge ${r.is_home ? 'is-h' : 'is-v'}" title="${r.is_home ? 'Jugó en Casa (Local)' : 'Jugó Fuera (Visitante)'}">${r.is_home ? 'H' : 'V'}</span>`;
            const isPicked = sideRole === 'home'
                ? sameTeam(state.inlineCompare.teamA, r.rival)
                : sameTeam(state.inlineCompare.teamB, r.rival);

            const covCode = resolveRowCovCode(r);
            const covMark = (covCode === 'COVER' || covCode === 'HALF_WIN')
                ? '<span class="fc-pc-ah-mark">✓</span>'
                : ((covCode === 'NO_COVER' || covCode === 'HALF_LOSS')
                    ? '<span class="fc-pc-ah-mark">✕</span>'
                    : (covCode === 'PUSH' ? '<span class="fc-pc-ah-mark">=</span>' : ''));
            const ahPersp = formatAhPerspective(r.ah, r.is_home, state.ahViewMode, {
                teamAh: r.team_ah,
                isExactToday: r.is_exact_ah,
                isSimToday: r.is_similar_ah,
            });
            const redCount = (Number(r.home_red) || 0) + (Number(r.away_red) || 0);
            const redTag = redCount > 0 ? `<span class="fc-red-card ms-1" title="Tarjetas rojas (${r.home_red || 0}:${r.away_red || 0})">🟥</span>` : '';
            const commonMark = r.is_common_all ? `<span class="fc-common-mark" title="${r.is_common_venue ? 'Rival común en esta sede' : 'Rival común en historial'}">★</span>` : '';

            const attrs = [
                `data-mid="${esc(r.match_id || '')}"`,
                `data-home="${esc(r.home_team || '')}"`,
                `data-away="${esc(r.away_team || '')}"`,
                `data-date="${esc(r.date || '')}"`,
                `data-score="${esc(r.score || '')}"`,
                `data-ah="${esc(r.ah || '')}"`,
                `data-ou="${esc(r.ou || '')}"`,
                `data-league="${esc(r.league_id || '')}"`,
                `data-home-red="${esc(r.home_red ?? '')}"`,
                `data-away-red="${esc(r.away_red ?? '')}"`,
                `data-role="${esc(sideRole)}"`,
                `data-slot="${preferredSlot}"`,
            ].join(' ');

            return `<tr class="fc-pc-row fc-pc-result-${wdlClass} ${commonCls}" data-rival-norm="${esc(r.rival_norm || '')}" data-row-side="${sideRole}">
                <td class="ctx-date" title="${esc(r.date || '-')}">
                    <span class="fc-pc-date-content">
                        <input type="checkbox" class="fc-pc-pick-cb" data-fc-pick-cb="1" data-role="${sideRole}" data-rival="${esc(r.rival)}" ${isPicked ? 'checked' : ''} title="Seleccionar '${esc(r.rival)}' en el comparador de abajo">
                        ${venueBadge}
                        <span>${esc(r.short_date || r.date || '-')}</span>
                    </span>
                </td>
                <td class="ctx-league">${esc(r.league_id || '-')}</td>
                <td class="ctx-rival" title="${esc(r.rival)}">
                    <div class="fc-pc-rival-cell">
                        <div class="fc-pc-rival-top">
                            <button type="button" class="fc-pc-rival-name" data-fc-open-inline-history="${esc(r.rival)}" data-opp="${esc(oppTeam)}" data-mid="${esc(r.match_id || '')}" data-team-id="${esc(r.rival_id || (r.is_home ? r.away_id : r.home_id) || '')}" data-role="${sideRole}" data-default-venue="all" data-opp-venue="all" title="Analizar historial completo de ${esc(r.rival)} debajo">${esc(r.rival)}</button>
                            ${renderPosBadge(r.rival, { teamId: r.rival_id, sameLeague: rowMatchesTargetLeague(r, state.data?.target?.league_id) })}
                            ${commonMark}
                        </div>
                        <div class="fc-pc-rival-actions">
                            <button type="button" class="fc-pc-vs-btn" data-fc-vs-opp="1" data-role="${sideRole}" data-rival="${esc(r.rival)}" title="Comparar '${esc(r.rival)}' vs ${esc(oppTeam)} en la tabla de abajo"><i class="fa-solid fa-code-compare me-1"></i>${vsLabel}</button>
                            ${r.match_id ? `<button type="button" class="fc-pc-vs-btn" data-fc-use-anchor="${sideRole}" data-mid="${esc(r.match_id)}" title="Fijar como Rival Ancla en Doble Trazabilidad">⚓ Ancla</button>` : ''}
                            <button type="button" class="fc-pc-mini-stats-btn" data-fc-row-action="stats" ${attrs} title="Ver Ataques Peligrosos y estadísticas debajo"><i class="fa-solid fa-chart-simple"></i></button>
                            <button type="button" class="fc-pc-both-btn" data-fc-row-action="both" ${attrs} title="Desplegar Stats + Col3 + Mov. de este partido"><i class="fa-solid fa-bolt"></i></button>
                        </div>
                    </div>
                </td>
                <td class="ctx-score">${esc(r.score || '-')}${redTag}</td>
                <td class="ctx-ah ${covCellClass(covCode)}" title="${esc(coverLabel(covCode))} · ${esc(ahPersp.label)}">${esc(ahPersp.label)}${covMark}</td>
                <td class="ctx-ou ${ouCellClass(r.ou_res)}">${ouArrowHtml(r.ou, r.ou_res)}</td>
                <td class="ctx-stats"><button type="button" class="fc-pc-stats-btn" data-fc-row-action="stats" ${attrs} title="Ver Ataques peligrosos y estadísticas"><i class="fa-solid fa-chart-simple me-1"></i>Stats</button></td>
                <td class="ctx-col3"><button type="button" class="fc-pc-col3-btn" data-fc-row-action="col3" ${attrs} title="Ver ficha H2H Col3 debajo"><i class="fa-regular fa-eye me-1"></i>Col3</button></td>
                <td class="ctx-mov"><button type="button" class="fc-pc-mov-btn" data-fc-row-action="mov" ${attrs} title="Ver Movimiento H2H histórico debajo"><i class="fa-solid fa-chart-line me-1"></i>Mov.</button></td>
            </tr>
            <tr class="fc-pc-detail-row" data-row-side="${sideRole}" style="display:none;">
                <td colspan="9" class="fc-pc-detail-cell">
                    <div class="fc-pc-detail-container">
                        <div class="fc-pc-detail-slot match-stats-slot" style="display:none;"></div>
                        <div class="fc-pc-detail-slot col3-slot" style="display:none;"></div>
                        <div class="fc-pc-detail-slot mov-slot" style="display:none;"></div>
                    </div>
                </td>
            </tr>`;
        }).join('') : `<tr><td colspan="9" class="text-center text-muted py-4">${state.filters.sameLeagueOnly ? 'Sin partidos en esta liga · desmarca "Misma liga" si quieres ver otras competiciones' : 'Sin partidos que cumplan los filtros actuales'}</td></tr>`;

        const extraPct = [
            sum.cover_pct != null ? `AH ${sum.cover_pct}%` : '',
            sum.over_pct != null ? `Over ${sum.over_pct}%` : '',
        ].filter(Boolean).join(' · ');

        return `<div class="fc-pc-team" data-side="${sideRole}">
            <div class="fc-pc-team-head">
                <div class="fc-pc-team-title-wrap">
                    <button type="button" class="fc-pc-team-name" data-fc-open-inline-history="${esc(teamName)}" data-opp="${esc(oppTeam)}" data-team-id="${esc((sideRole === 'home' ? state.data?.target?.home_id : state.data?.target?.away_id) || '')}" data-role="${sideRole}" data-default-venue="${defaultVenue}" data-opp-venue="${oppDefaultVenue}" title="Ver historial completo de ${esc(teamName)} debajo">${esc(teamName)}</button>
                    ${renderPosBadge(teamName, { teamId: sideRole === 'home' ? state.data?.target?.home_id : state.data?.target?.away_id, sameLeague: true, showPoints: true })}
                    <button type="button" class="fc-pc-pick-btn" data-fc-quick-pick-team="${esc(teamName)}" data-role="${sideRole}" title="Seleccionar '${esc(teamName)}' en el comparador de abajo"><i class="fa-regular fa-circle-dot me-1"></i>Comparar</button>
                    <span class="fc-pc-role ${roleCls}">${esc(scopeTag)}</span>
                </div>
                ${rows.length ? `<div class="fc-pc-team-actions">
                    <button type="button" class="fc-pc-team-stats-btn" data-fc-bulk="stats" data-bulk-side="${sideRole}" title="Desplegar todas las Stats de ${esc(teamName)}"><i class="fa-solid fa-chart-simple me-1"></i>Stats</button>
                    <button type="button" class="fc-pc-team-col3-btn" data-fc-bulk="col3" data-bulk-side="${sideRole}" title="Desplegar todos los H2H Col3 de ${esc(teamName)}"><i class="fa-solid fa-layer-group me-1"></i>Col3</button>
                    <button type="button" class="fc-pc-team-mov-btn" data-fc-bulk="mov" data-bulk-side="${sideRole}" title="Desplegar todos los Mov. Históricos de ${esc(teamName)}"><i class="fa-solid fa-clock-rotate-left me-1"></i>Mov.</button>
                    <button type="button" class="fc-pc-team-both-btn" data-fc-bulk="all" data-bulk-side="${sideRole}" title="Ver Todo (Stats + Col3 + Mov.) debajo de cada partido"><i class="fa-solid fa-bolt me-1"></i>Ver Todo</button>
                </div>` : ''}
            </div>
            <div class="fc-pc-table-wrap">
                <table class="fc-pc-table">
                    <thead>
                        <tr>
                            <th class="ctx-date">Fecha</th>
                            <th class="ctx-league">Liga</th>
                            <th class="ctx-rival">Rival</th>
                            <th class="ctx-score">Res</th>
                            <th class="ctx-ah">AH</th>
                            <th class="ctx-ou">O/U</th>
                            <th class="ctx-stats">Stats</th>
                            <th class="ctx-col3">H2H Col3</th>
                            <th class="ctx-mov">Mov. Histórico</th>
                        </tr>
                    </thead>
                    <tbody>${rowsHtml}</tbody>
                </table>
            </div>
            <div class="fc-pc-summary">
                <span class="is-win">V ${sum.wins}</span>
                <span class="is-draw">E ${sum.draws}</span>
                <span class="is-loss">D ${sum.losses}</span>
                ${extraPct ? `<span class="is-extra">· ${esc(extraPct)}</span>` : ''}
            </div>
        </div>`;
    }

    function renderInlineCustomCompareHtml() {
        const ic = state.inlineCompare;
        if (!ic.open) return '';
        const t = state.data?.target || {};
        const tables = state.data?.tables || {};
        const homeList = (tables.home_all && tables.home_all.length) ? tables.home_all : (tables.home_venue || []);
        const awayList = (tables.away_all && tables.away_all.length) ? tables.away_all : (tables.away_venue || []);

        const collectUniqueRivals = (list) => {
            const map = new Map();
            (list || []).forEach((m) => {
                if (!m || !m.rival) return;
                const k = normTeam(m.rival);
                if (!k || map.has(k)) return;
                map.set(k, { name: m.rival, ah: m.ah || '-', score: m.score || '-' });
            });
            return Array.from(map.values());
        };
        const homeRivals = collectUniqueRivals(homeList);
        const awayRivals = collectUniqueRivals(awayList);

        const buildOptions = (selectedName, preferHomeFirst) => {
            const isSel = (n) => sameTeam(selectedName, n) ? 'selected' : '';
            const actualGroup = `<optgroup label="⭐ Equipos Actuales">
                <option value="${esc(t.home || '')}" ${isSel(t.home)}>⭐ ${esc(t.home || 'Local')} (Local Actual)</option>
                <option value="${esc(t.away || '')}" ${isSel(t.away)}>⭐ ${esc(t.away || 'Visitante')} (Visitante Actual)</option>
            </optgroup>`;
            const hGroup = `<optgroup label="🟣 Rivales de ${esc(t.home || 'Local')}">
                ${homeRivals.map((r) => `<option value="${esc(r.name)}" ${isSel(r.name)}>${esc(r.name)} (AH ${esc(r.ah)} · ${esc(r.score)})</option>`).join('')}
            </optgroup>`;
            const aGroup = `<optgroup label="🟠 Rivales de ${esc(t.away || 'Visitante')}">
                ${awayRivals.map((r) => `<option value="${esc(r.name)}" ${isSel(r.name)}>${esc(r.name)} (AH ${esc(r.ah)} · ${esc(r.score)})</option>`).join('')}
            </optgroup>`;
            return `<option value="">-- Seleccionar equipo --</option>${actualGroup}${preferHomeFirst ? (hGroup + aGroup) : (aGroup + hGroup)}`;
        };

        let resultHtml = '';
        if (ic.loading) {
            resultHtml = `<div class="fc-loading-inline py-2"><i class="fa-solid fa-spinner fa-spin me-1 text-primary"></i>Buscando H2H entre ${esc(ic.teamA)} y ${esc(ic.teamB)}...</div>`;
        } else if (ic.error) {
            resultHtml = `<div class="alert alert-danger m-0 py-1 px-2 small">${esc(ic.error)}</div>`;
        } else if (ic.result) {
            resultHtml = buildCustomPairCardHtml(ic.result.h2h_col3 || {}, ic.teamA, ic.teamB, t.home || '', t.away || '');
        }

        return `<section class="fc-pc-custom-compare" id="fc-pc-custom-compare">
            <div class="d-flex justify-content-between align-items-center flex-wrap gap-2">
                <div>
                    <span style="font-size:0.78rem; font-weight:900; color:#1e293b;"><i class="fa-solid fa-table-columns me-1 text-primary"></i>Comparar equipos · Col3</span>
                    <span class="text-muted ms-2" style="font-size:0.68rem;">Elige dos equipos o pulsa vs Vis / vs Loc en la tabla</span>
                </div>
                <div class="d-flex align-items-center gap-1">
                    <button type="button" class="fc-pc-mini-btn" id="fc-pc-compare-clear"><i class="fa-solid fa-rotate-left me-1"></i>Limpiar</button>
                    <button type="button" class="fc-pc-hide-pill" id="fc-pc-compare-close" title="Cerrar comparativa">✕ Cerrar</button>
                </div>
            </div>
            <div class="d-flex align-items-center gap-2 flex-wrap">
                <select id="fc-pc-sel-a" class="fc-clean-select" style="flex:1 1 180px; font-weight:700; border-color:#c4b5fd; background:#f5f3ff;">${buildOptions(ic.teamA, true)}</select>
                <span class="fw-bold text-muted small">vs</span>
                <select id="fc-pc-sel-b" class="fc-clean-select" style="flex:1 1 180px; font-weight:700; border-color:#fde68a; background:#fffbeb;">${buildOptions(ic.teamB, false)}</select>
            </div>
            ${resultHtml ? `<div>${resultHtml}</div>` : ''}
        </section>`;
    }

    function filterInlineHistoryMatches(slot) {
        if (!slot?.data) return [];
        const raw = slot.data.matches || [];
        const q = normTeam(slot.search || '');
        const targetLid = normLeagueId(state.data?.target?.league_id);
        const hasBoolFlag = raw.some((x) => typeof x?.same_league === 'boolean');
        const enforceSameLeague = Boolean(slot.sameLeagueOnly && (targetLid || hasBoolFlag));
        let out = raw.filter((m) => {
            if (enforceSameLeague && !rowMatchesTargetLeague(m, targetLid)) return false;
            if (slot.venue === 'home' && !m.is_home) return false;
            if (slot.venue === 'away' && m.is_home) return false;
            if (q && !normTeam(m.rival).includes(q) && !normTeam(m.league_id).includes(q)) return false;
            return true;
        });
        if (slot.limit > 0) out = out.slice(0, slot.limit);
        return out;
    }

    function collectInlineHistoryCommonGroups(rowsA, rowsB, nameA, nameB) {
        const groups = [];
        (rowsA || []).forEach((m) => {
            const rival = String(m?.rival || '').trim();
            if (!rival || sameTeam(rival, nameA) || sameTeam(rival, nameB)) return;
            let grp = groups.find((g) => sameTeam(g.rival, rival));
            if (!grp) {
                grp = { rival, norms: new Set(), matchesA: [], matchesB: [] };
                groups.push(grp);
            }
            const rn = normTeam(rival);
            if (rn) grp.norms.add(rn);
            grp.matchesA.push(m);
        });
        (rowsB || []).forEach((m) => {
            const rival = String(m?.rival || '').trim();
            if (!rival || sameTeam(rival, nameA) || sameTeam(rival, nameB)) return;
            const grp = groups.find((g) => sameTeam(g.rival, rival));
            if (!grp) return;
            const rn = normTeam(rival);
            if (rn) grp.norms.add(rn);
            grp.matchesB.push(m);
        });
        const sortByDateDesc = (a, b) => {
            const da = parseDateComparable(a?.date) || '';
            const db = parseDateComparable(b?.date) || '';
            return db.localeCompare(da);
        };
        return groups
            .filter((g) => g.matchesA.length > 0 && g.matchesB.length > 0)
            .map((g) => {
                g.matchesA.sort(sortByDateDesc);
                g.matchesB.sort(sortByDateDesc);
                g.matchesA = g.matchesA.slice(0, 1);
                g.matchesB = g.matchesB.slice(0, 1);
                const dA = parseDateComparable(g.matchesA[0]?.date) || '';
                const dB = parseDateComparable(g.matchesB[0]?.date) || '';
                g.latestDate = dA >= dB ? dA : dB;
                return g;
            })
            .sort((a, b) => (b.latestDate || '').localeCompare(a.latestDate || ''));
    }

    function resolveInlineHistorySubjectContext(nameA, nameB) {
        const t = state.data?.target || {};
        const isLeftCurrent = Boolean((t.home && sameTeam(nameA, t.home)) || (t.away && sameTeam(nameA, t.away)));
        const isRightCurrent = Boolean((t.home && sameTeam(nameB, t.home)) || (t.away && sameTeam(nameB, t.away)));
        let subjectSide = 'right';
        if (isLeftCurrent && !isRightCurrent) subjectSide = 'left';
        else if (isRightCurrent && !isLeftCurrent) subjectSide = 'right';
        else if (isLeftCurrent && isRightCurrent) subjectSide = 'left';
        return { isLeftCurrent, isRightCurrent, subjectSide };
    }

    function renderInlineHistoryParallelSummaryHtml(rowsA, rowsB, nameA, nameB, subjectSide = 'right') {
        const oca = (typeof window !== 'undefined') ? window.OuContextAnalyzer : null;
        if (!oca || typeof oca.renderParallelOuCompareBarHtml !== 'function') return '';
        const toOcaRow = (m) => ({
            score: String(m?.score || '').trim(),
            ou: (m?.ou && m.ou !== '-' && m.ou !== 'N/A') ? String(m.ou).trim() : '',
            ah: (m?.ah && m.ah !== '-' && m.ah !== 'N/A') ? String(m.ah).trim() : '',
            rival: String(m?.rival || '').trim(),
            teamIsHome: Boolean(m?.is_home),
            date: String(m?.date || '').trim(),
            matchId: String(m?.match_id || '').trim(),
            leagueId: String(m?.league_id || '').trim(),
        });
        const t = state.data?.target || {};
        const targetOu = (t.ou && t.ou !== '-' && t.ou !== 'N/A') ? String(t.ou).trim() : '';
        const targetAh = (t.ah && t.ah !== '-' && t.ah !== 'N/A') ? String(t.ah).trim() : '';
        return oca.renderParallelOuCompareBarHtml(
            (rowsA || []).map(toOcaRow),
            (rowsB || []).map(toOcaRow),
            targetOu,
            {
                leftName: nameA,
                rightName: nameB,
                subjectSide,
                targetAh,
            }
        ) || '';
    }

    function renderInlineHistoryCommonRivalsHtml(groups, nameA, nameB, opts = {}) {
        if (!groups || !groups.length) {
            let hint = '';
            if (Array.isArray(opts.allRowsA) && Array.isArray(opts.allRowsB)) {
                const fullGroups = collectInlineHistoryCommonGroups(opts.allRowsA, opts.allRowsB, nameA, nameB);
                if (fullGroups.length > 0) {
                    hint = ` (hay ${fullGroups.length} si amplías ambos a "Todos")`;
                }
            }
            return `<div class="fc-cr-empty-box">
                <span><i class="fa-solid fa-people-arrows me-1 text-primary"></i><strong>Rivales Comunes:</strong> No hay rivales comunes entre ${esc(nameA)} y ${esc(nameB)} con los filtros visibles${esc(hint)}.</span>
            </div>`;
        }

        const t = state.data?.target || {};
        const oca = (typeof window !== 'undefined') ? window.OuContextAnalyzer : null;
        const targetOu = (t.ou && t.ou !== '-' && t.ou !== 'N/A') ? String(t.ou).trim() : '';
        const targetAhRaw = (t.ah && t.ah !== '-' && t.ah !== 'N/A') ? String(t.ah).trim() : '';
        const subjCtx = opts.subjectSide
            ? {
                subjectSide: opts.subjectSide,
                isLeftCurrent: Boolean(opts.isLeftCurrent),
                isRightCurrent: Boolean(opts.isRightCurrent),
            }
            : resolveInlineHistorySubjectContext(nameA, nameB);
        const { subjectSide, isLeftCurrent, isRightCurrent } = subjCtx;
        const subjectName = subjectSide === 'left' ? nameA : nameB;
        const refName = subjectSide === 'left' ? nameB : nameA;
        const isBothCurrentTeams = Boolean(isLeftCurrent && isRightCurrent);
        const subjectIsParentHome = Boolean(t.home && sameTeam(subjectName, t.home));

        let leftCover = 0, leftTotal = 0, rightCover = 0, rightTotal = 0;
        groups.forEach((g) => {
            g.matchesA.forEach((m) => {
                leftTotal += 1;
                const c = resolveRowCovCode(m);
                if (c === 'COVER' || c === 'HALF_WIN') leftCover += 1;
            });
            g.matchesB.forEach((m) => {
                rightTotal += 1;
                const c = resolveRowCovCode(m);
                if (c === 'COVER' || c === 'HALF_WIN') rightCover += 1;
            });
        });

        const fmtShortDate = (dateStr) => {
            const s = String(dateStr || '').trim();
            const mIso = s.match(/^(\d{4})[-/](\d{1,2})[-/](\d{1,2})/);
            if (mIso) return `${mIso[3].padStart(2, '0')}/${mIso[2].padStart(2, '0')}`;
            const mLat = s.match(/^(\d{1,2})[-/](\d{1,2})[-/](\d{4})/);
            if (mLat) return `${mLat[1].padStart(2, '0')}/${mLat[2].padStart(2, '0')}`;
            return s || '-';
        };

        const fmtCrAhDelta = (val) => {
            const rounded = Math.round(val * 100) / 100;
            return rounded > 0 ? `+${rounded}` : String(rounded);
        };

        const getTeamExigencia = (m) => {
            const line = parseAhNum(m?.ah);
            if (line === null) return null;
            return m?.is_home ? line : -line;
        };

        const getAhOutcomeRank = (m) => {
            const code = String(resolveRowCovCode(m) || '').trim().toUpperCase();
            if (code === 'COVER') return 4;
            if (code === 'HALF_WIN') return 3;
            if (code === 'PUSH') return 2;
            if (code === 'HALF_LOSS') return 1;
            if (code === 'NO_COVER') return 0;
            return null;
        };

        const getWdlRank = (m) => {
            if (!m) return null;
            if (m.wdl === 'W') return 2;
            if (m.wdl === 'D') return 1;
            if (m.wdl === 'L') return 0;
            return null;
        };

        let mejoraCount = 0, igualaCount = 0, empeoraCount = 0;
        let hasCurrentAhMode = false;

        const evaluateCommonRivalCol3 = (mSubj, mRef) => {
            const calRes = (oca && typeof oca.evaluateCommonRivalCol3Ah === 'function')
                ? oca.evaluateCommonRivalCol3Ah(mSubj, mRef, {
                    subjectName,
                    refName,
                    isBothCurrentTeams,
                    subjectIsParentHome,
                    targetAhRaw,
                })
                : null;

            let perf = 'IGUALA';
            let verdictClass = 'is-eq';
            let verdictLabel = '● Iguala';
            let basisLabel = 'Mismo resultado';
            let metricHtml = '';

            if (calRes) {
                perf = calRes.perf;
                verdictClass = calRes.verdictClass;
                verdictLabel = calRes.verdictLabel;
                basisLabel = calRes.basisLabel;
                metricHtml = calRes.metricHtml || '';
                if (calRes.mode === 'AH_HOY') hasCurrentAhMode = true;
            } else {
                const subjWdl = getWdlRank(mSubj);
                const refWdl = getWdlRank(mRef);
                const subjAhRank = getAhOutcomeRank(mSubj);
                const refAhRank = getAhOutcomeRank(mRef);
                const hasWdlPair = subjWdl !== null && refWdl !== null;
                const hasAhPair = subjAhRank !== null && refAhRank !== null;

                if (!hasWdlPair && !hasAhPair) {
                    return '<span class="text-muted" style="font-size:.70rem;">Sin datos</span>';
                }

                if (hasWdlPair && subjWdl !== refWdl) {
                    if (subjWdl > refWdl) {
                        perf = 'MEJORA';
                        verdictClass = 'is-up';
                    } else {
                        perf = 'EMPEORA';
                        verdictClass = 'is-down';
                    }
                    basisLabel = 'Resultado real (W/D/L)';
                } else if (hasAhPair) {
                    if (subjAhRank > refAhRank) {
                        perf = 'MEJORA';
                        verdictClass = 'is-up';
                        basisLabel = hasWdlPair ? 'Mismo W/D/L · mejora lectura de hándicap' : 'Lectura de hándicap';
                    } else if (subjAhRank < refAhRank) {
                        perf = 'EMPEORA';
                        verdictClass = 'is-down';
                        basisLabel = hasWdlPair ? 'Mismo W/D/L · empeora lectura de hándicap' : 'Lectura de hándicap';
                    } else {
                        perf = 'IGUALA';
                        verdictClass = 'is-eq';
                        basisLabel = hasWdlPair ? 'Mismo W/D/L y misma lectura de hándicap' : 'Misma lectura de hándicap';
                    }
                }
                verdictLabel = perf === 'MEJORA' ? '▲ Mejora' : (perf === 'EMPEORA' ? '▼ Empeora' : '● Iguala');
            }

            if (perf === 'MEJORA') mejoraCount += 1;
            else if (perf === 'EMPEORA') empeoraCount += 1;
            else igualaCount += 1;

            const exigSubj = getTeamExigencia(mSubj);
            const exigRef = getTeamExigencia(mRef);
            const ahDiff = (exigSubj !== null && exigRef !== null)
                ? Math.round((exigSubj - exigRef) * 100) / 100
                : null;

            let ahBadgeText = 'AH s/d';
            let ahDeltaClass = 'is-none';
            let ahExplain = 'Sin línea de hándicap comparable';
            if (ahDiff !== null) {
                if (Math.abs(ahDiff) < 0.01) {
                    ahBadgeText = '= Mismo AH';
                    ahDeltaClass = 'is-same';
                    ahExplain = 'Misma exigencia de hándicap';
                } else if (ahDiff > 0.01) {
                    const dTxt = fmtCrAhDelta(ahDiff);
                    ahBadgeText = `↑ AH ${dTxt}`;
                    ahDeltaClass = 'is-higher';
                    ahExplain = `${subjectName} tuvo un AH más exigente (${dTxt})`;
                } else {
                    const dTxt = fmtCrAhDelta(ahDiff);
                    ahBadgeText = `↓ AH ${dTxt}`;
                    ahDeltaClass = 'is-lower';
                    ahExplain = `${subjectName} tuvo un AH menos exigente (${dTxt})`;
                }
            }

            const subjV = mSubj.is_home ? 'H' : 'V';
            const refV = mRef.is_home ? 'H' : 'V';
            const sameVenue = Boolean(mSubj && mRef && Boolean(mSubj.is_home) === Boolean(mRef.is_home));
            const venueDiffTag = !sameVenue
                ? `<span class="cr-mini-flag" title="Localía distinta: ${esc(subjectName)} (${subjV}) vs ${esc(refName)} (${refV})">H≠V</span>`
                : '';

            const col3OuHtml = (oca && typeof oca.renderCommonRivalCol3OuHtml === 'function')
                ? oca.renderCommonRivalCol3OuHtml(mSubj, mRef, subjectName, refName)
                : '';

            const fullTitle = `${subjectName} (${subjV} ${mSubj.score || '-'}, AH ${mSubj.ah || '-'}) ${perf} frente a ${refName} (${refV} ${mRef.score || '-'}, AH ${mRef.ah || '-'}) · ${basisLabel} · ${ahExplain}`;

            return `<div class="cr-col3-box" title="${esc(fullTitle)}">
                <div class="cr-col3-top">
                    <span class="cr-verdict ${verdictClass}">${esc(verdictLabel)}</span>
                    ${venueDiffTag}
                </div>
                ${metricHtml}
                <div class="cr-ah-delta ${ahDeltaClass}">${esc(ahBadgeText)}</div>
                ${col3OuHtml}
            </div>`;
        };

        const renderCompactCrCell = (m, teamLabel) => {
            if (!m) {
                return '<td class="cr-td-team text-center text-muted" style="font-size:.74rem;">—</td>';
            }
            const isHome = Boolean(m.is_home);
            const venueClass = isHome ? 'is-home' : 'is-away';
            const venueChar = isHome ? 'H' : 'V';
            const venueTitle = isHome ? 'Jugó en Casa (Local)' : 'Jugó Fuera (Visitante)';
            const wdlClass = m.wdl === 'W' ? 'is-W' : (m.wdl === 'D' ? 'is-D' : (m.wdl === 'L' ? 'is-L' : 'is-N'));

            const covCode = resolveRowCovCode(m);
            let chipClass = 'is-push';
            let icon = '';
            if (covCode === 'COVER') { chipClass = 'is-cover'; icon = '✓'; }
            else if (covCode === 'HALF_WIN') { chipClass = 'is-cover'; icon = '½✓'; }
            else if (covCode === 'NO_COVER') { chipClass = 'is-nocover'; icon = '✕'; }
            else if (covCode === 'HALF_LOSS') { chipClass = 'is-nocover'; icon = '½✕'; }
            else if (covCode === 'PUSH') { chipClass = 'is-push'; icon = '='; }

            const rawAh = m.ah !== undefined && m.ah !== null ? String(m.ah).trim() : '';
            const hasAh = Boolean(rawAh && rawAh !== '-' && rawAh !== 'N/A');
            const ahChipHtml = hasAh
                ? `<span class="cr-ah-chip ${chipClass}" title="${esc(coverLabel(covCode))} · AH ${esc(rawAh)}"><span class="cr-ah-prefix">AH</span>${esc(rawAh)}${icon ? ` <span>${icon}</span>` : ''}</span>`
                : '<span class="text-muted" style="font-size:.72rem;">—</span>';

            const cleanMid = String(m.match_id || '').replace(/\D/g, '');
            const rawOu = (m.ou && m.ou !== '-' && m.ou !== 'N/A') ? String(m.ou).trim() : '';
            const ouCellHtml = (oca && typeof oca.renderCommonRivalOuChipHtml === 'function')
                ? oca.renderCommonRivalOuChipHtml(rawOu, m.score || '', cleanMid, false, true)
                : '';

            const homeTeamDisp = String(m.home_team || (isHome ? teamLabel : (m.rival || '')) || '-').trim();
            const awayTeamDisp = String(m.away_team || (!isHome ? teamLabel : (m.rival || '')) || '-').trim();
            const fullTitle = `${m.date || '-'} · ${homeTeamDisp} ${m.score || '-'} ${awayTeamDisp} · AH ${m.ah || '-'}${rawOu ? ` · O/U ${rawOu}` : ''}`;

            return `<td class="cr-td-team" title="${esc(fullTitle)}">
                <div class="cr-match-cell">
                    <div class="cr-match-scoreboard">
                        <span class="cr-match-team is-home-side ${isHome ? 'is-focus' : ''}" title="${esc(homeTeamDisp)}">${esc(homeTeamDisp)}</span>
                        <span class="cr-score-pill ${wdlClass}">${esc(m.score || '-')}</span>
                        <span class="cr-match-team is-away-side ${!isHome ? 'is-focus' : ''}" title="${esc(awayTeamDisp)}">${esc(awayTeamDisp)}</span>
                    </div>
                    <div class="cr-match-sub">
                        <div class="cr-meta">
                            <span class="cr-venue ${venueClass}" title="${venueTitle}">${venueChar}</span>
                            <span class="cr-date">${esc(fmtShortDate(m.date))}</span>
                        </div>
                        <div class="cr-ah-wrap">
                            ${ouCellHtml}
                            ${ahChipHtml}
                        </div>
                    </div>
                </div>
            </td>`;
        };

        const buildCrSlotEl = (m, teamLabel, sideKey) => {
            const slotAttrs = [
                `data-mid="${esc(m?.match_id || '')}"`,
                `data-home="${esc(m?.home_team || (m?.is_home ? teamLabel : (m?.rival || '')) || '')}"`,
                `data-away="${esc(m?.away_team || (m && !m.is_home ? teamLabel : (m?.rival || '')) || '')}"`,
                `data-date="${esc(m?.date || '')}"`,
                `data-score="${esc(m?.score || '')}"`,
                `data-ah="${esc(m?.ah || '')}"`,
                `data-ou="${esc(m?.ou || '')}"`,
                `data-league="${esc(m?.league_id || '')}"`,
                `data-home-red="${esc(m?.home_red ?? '')}"`,
                `data-away-red="${esc(m?.away_red ?? '')}"`,
                `data-team-label="${esc(teamLabel)}"`,
                `data-cr-side="${sideKey}"`,
            ].join(' ');
            return `<div class="fc-cr-stats-slot" ${slotAttrs}></div>`;
        };

        const ouPairs = [];
        const rowsHtml = groups.map((g, gIdx) => {
            const mLeft = g.matchesA[0] || null;
            const mRight = g.matchesB[0] || null;
            const mSubj = subjectSide === 'left' ? mLeft : mRight;
            const mRef = subjectSide === 'left' ? mRight : mLeft;
            if (mSubj && mRef) {
                ouPairs.push({
                    subj: { ou: (mSubj.ou && mSubj.ou !== '-' && mSubj.ou !== 'N/A') ? String(mSubj.ou) : '', score: mSubj.score || '' },
                    ref: { ou: (mRef.ou && mRef.ou !== '-' && mRef.ou !== 'N/A') ? String(mRef.ou) : '', score: mRef.score || '' },
                });
            }
            const col3Html = (mSubj && mRef) ? evaluateCommonRivalCol3(mSubj, mRef) : '<span class="text-muted small">-</span>';
            const hasStats = Boolean((mLeft && mLeft.match_id) || (mRight && mRight.match_id));
            const statsBtnHtml = hasStats
                ? '<button type="button" class="cr-stats-btn btn-outline-success" data-fc-cr-both-stats="1" title="Ver estadísticas de ambos equipos en paralelo"><i class="fa-solid fa-chart-simple"></i></button>'
                : '<span class="text-muted small">-</span>';

            return `<tr class="cr-row">
                <td title="${esc(g.rival)}">
                    <div class="cr-rival-name">
                        <span class="cr-rival-idx">${gIdx + 1}.</span>
                        <span class="text-truncate">${esc(g.rival)}</span>
                    </div>
                </td>
                ${renderCompactCrCell(mLeft, nameA)}
                ${renderCompactCrCell(mRight, nameB)}
                <td class="cr-td-col3">${col3Html}</td>
                <td class="cr-td-stats">${statsBtnHtml}</td>
            </tr>
            <tr class="fc-cr-both-stats-row" style="display:none; background:#f8fafc;">
                <td colspan="5" class="p-2 border-bottom" style="background:#f8fafc;">
                    <div class="fc-cr-both-stats-grid">
                        ${buildCrSlotEl(mLeft, nameA, 'left')}
                        ${buildCrSlotEl(mRight, nameB, 'right')}
                    </div>
                </td>
            </tr>`;
        }).join('');

        const leftRolePill = (subjectSide === 'left' && isLeftCurrent && !isRightCurrent)
            ? '<span class="cr-actual-tag">ACTUAL</span>'
            : '';
        const rightRolePill = (subjectSide === 'right' && isRightCurrent && !isLeftCurrent)
            ? '<span class="cr-actual-tag">ACTUAL</span>'
            : '';
        const ouHeaderPillHtml = (oca && typeof oca.renderCommonRivalsOuHeaderSummaryHtml === 'function' && ouPairs.length)
            ? oca.renderCommonRivalsOuHeaderSummaryHtml(ouPairs, targetOu, subjectName, refName)
            : '';

        const upPillText = hasCurrentAhMode ? 'Cubre AH' : 'Mejora';
        const eqPillText = hasCurrentAhMode ? 'Push' : 'Iguala';
        const downPillText = hasCurrentAhMode ? 'Falla' : 'Empeora';
        const col3HeadLabel = hasCurrentAhMode ? `Col3 vs AH · ${esc(subjectName)}` : `Col3 · ${esc(subjectName)}`;

        return `<div class="cr-panel">
            <div class="cr-head">
                <div class="cr-head-title">
                    <i class="fa-solid fa-people-arrows text-primary"></i>
                    <span>Rivales comunes</span>
                    <span class="cr-count-pill">${groups.length}</span>
                    <span class="cr-head-sub">· Evaluando a <strong>${esc(subjectName)}</strong></span>
                </div>
                <div class="cr-summary-pills">
                    ${mejoraCount ? `<span class="cr-sum-pill is-up">▲ ${mejoraCount} ${upPillText}</span>` : ''}
                    ${igualaCount ? `<span class="cr-sum-pill is-eq">● ${igualaCount} ${eqPillText}</span>` : ''}
                    ${empeoraCount ? `<span class="cr-sum-pill is-down">▼ ${empeoraCount} ${downPillText}</span>` : ''}
                    ${ouHeaderPillHtml}
                </div>
            </div>
            <div class="cr-table-wrap">
                <table class="cr-table">
                    <thead>
                        <tr>
                            <th style="width:16%;">Rival común</th>
                            <th class="cr-th-left" style="width:31%;">
                                <div class="cr-th-team-inner">
                                    <span class="cr-th-team-name" title="${esc(nameA)}">${esc(nameA)}${leftRolePill}</span>
                                    <span class="cr-cover-chip" title="Partidos en los que cubre hándicap">Cubre ${leftCover}/${leftTotal}</span>
                                </div>
                            </th>
                            <th class="cr-th-right" style="width:31%;">
                                <div class="cr-th-team-inner">
                                    <span class="cr-th-team-name" title="${esc(nameB)}">${esc(nameB)}${rightRolePill}</span>
                                    <span class="cr-cover-chip" title="Partidos en los que cubre hándicap">Cubre ${rightCover}/${rightTotal}</span>
                                </div>
                            </th>
                            <th class="cr-th-col3" style="width:16%;">${col3HeadLabel}</th>
                            <th class="cr-th-stats" style="width:6%;">Stats</th>
                        </tr>
                    </thead>
                    <tbody>${rowsHtml}</tbody>
                </table>
            </div>
        </div>`;
    }

    function renderInlineHistorySidePanel(sideKey, sharedRivalNorms = null) {
        const slot = state.inlineHistory[sideKey];
        if (!slot) return '';
        const t = state.data?.target || {};
        const selectable = state.data?.selectable_teams || [];
        const hasInSelectable = slot.teamName && selectable.some((it) => sameTeam(it.name, slot.teamName));
        const extraSelOpt = (!hasInSelectable && slot.teamName)
            ? `<option value="${esc(slot.teamName)}" selected>${esc(slot.teamName)}</option>`
            : '';
        const optionsHtml = extraSelOpt + selectable.map((it) => `<option value="${esc(it.name)}" ${sameTeam(it.name, slot.teamName) ? 'selected' : ''}>${esc(it.name)} (${it.count})</option>`).join('');
        const targetLidTag = t.league_id ? `L.${t.league_id}` : '';
        const borderCls = sideKey === 'A' ? 'is-home' : 'is-away';

        let contentHtml = '';
        if (slot.loading) {
            contentHtml = `<div class="fc-loading-inline py-3"><i class="fa-solid fa-spinner fa-spin me-1 text-primary"></i>Cargando historial de ${esc(slot.teamName)}...</div>`;
        } else if (slot.error) {
            contentHtml = `<div class="alert alert-danger m-2 p-2 small">${esc(slot.error)}</div>`;
        } else if (slot.data) {
            const rows = filterInlineHistoryMatches(slot);
            const sum = calcSummaryFromRows(rows);
            const rowsHtml = rows.length ? rows.map((m) => {
                const wdl = (m.wdl === 'W' || m.wdl === 'D' || m.wdl === 'L') ? m.wdl : 'D';
                const covCode = resolveRowCovCode(m);
                const ahP = formatAhPerspective(m.ah, m.is_home, state.ahViewMode, { teamAh: m.team_ah });
                const vBadge = `<span class="fc-pc-venue-badge ${m.is_home ? 'is-h' : 'is-v'}">${m.is_home ? 'H' : 'V'}</span>`;
                const rNorm = normTeam(m.rival || '');
                const isShared = Boolean(sharedRivalNorms && rNorm && sharedRivalNorms.has(rNorm));
                const commonMark = isShared ? '<span class="fc-common-mark" title="Rival común entre ambos equipos">★</span>' : '';
                const attrs = [
                    `data-mid="${esc(m.match_id || '')}"`,
                    `data-home="${esc(m.home_team || '')}"`,
                    `data-away="${esc(m.away_team || '')}"`,
                    `data-date="${esc(m.date || '')}"`,
                    `data-score="${esc(m.score || '')}"`,
                    `data-ah="${esc(m.ah || '')}"`,
                    `data-ou="${esc(m.ou || '')}"`,
                    `data-league="${esc(m.league_id || '')}"`,
                    `data-home-red="${esc(m.home_red ?? '')}"`,
                    `data-away-red="${esc(m.away_red ?? '')}"`,
                    `data-role="${sideKey === 'A' ? 'home' : 'away'}"`,
                    `data-slot="${sideKey}"`,
                ].join(' ');
                return `<tr class="fc-pc-row fc-pc-result-${wdl} ${isShared ? 'fc-row-common' : ''}" data-rival-norm="${esc(rNorm)}">
                    <td class="ctx-date"><span class="fc-pc-date-content">${vBadge}<span>${esc(m.date || '-')}</span></span></td>
                    <td class="ctx-league">${esc(m.league_id || '-')}</td>
                    <td class="ctx-rival"><div class="d-inline-flex align-items-center gap-1 flex-nowrap"><span class="fw-bold text-dark">${esc(m.rival || '-')}</span>${renderPosBadge(m.rival, { teamId: m.rival_id || (m.is_home ? m.away_id : m.home_id), sameLeague: rowMatchesTargetLeague(m, t.league_id) })}${commonMark}</div></td>
                    <td class="ctx-score">${esc(m.score || '-')}</td>
                    <td class="ctx-ah ${covCellClass(covCode)}">${esc(ahP.label)}</td>
                    <td class="ctx-ou ${ouCellClass(m.ou_res)}">${ouArrowHtml(m.ou, m.ou_res)}</td>
                    <td class="ctx-stats"><button type="button" class="fc-pc-stats-btn" data-fc-action="stats" data-inline-stats="1" ${attrs}><i class="fa-solid fa-chart-simple me-1"></i>Stats</button></td>
                </tr>
                <tr class="fc-stats-subrow" style="display:none;"><td colspan="7" class="fc-stats-subcell"></td></tr>`;
            }).join('') : `<tr><td colspan="7" class="text-center text-muted py-3">${slot.sameLeagueOnly ? 'Sin partidos en esta liga · desmarca "Misma liga" para ver otros torneos' : 'Sin partidos con estos filtros'}</td></tr>`;

            contentHtml = `
                <div class="fc-th-toolbar">
                    <div class="d-flex align-items-center gap-1 flex-wrap">
                        <div class="fc-seg-group">
                            <button type="button" class="fc-seg-btn ${slot.venue === 'all' ? 'is-active' : ''}" data-fc-th-venue="${sideKey}" data-val="all">Todos</button>
                            <button type="button" class="fc-seg-btn ${slot.venue === 'home' ? 'is-active' : ''}" data-fc-th-venue="${sideKey}" data-val="home">Casa</button>
                            <button type="button" class="fc-seg-btn ${slot.venue === 'away' ? 'is-active' : ''}" data-fc-th-venue="${sideKey}" data-val="away">Fuera</button>
                        </div>
                        <div class="fc-seg-group">
                            <button type="button" class="fc-seg-btn ${slot.limit === 10 ? 'is-active' : ''}" data-fc-th-limit="${sideKey}" data-val="10">Últimos 10</button>
                            <button type="button" class="fc-seg-btn ${slot.limit === 0 ? 'is-active' : ''}" data-fc-th-limit="${sideKey}" data-val="0">Todos</button>
                        </div>
                    </div>
                    <div class="d-flex align-items-center gap-1 flex-wrap">
                        <label class="fc-league-check ${slot.sameLeagueOnly ? 'is-checked' : ''}" title="Filtrar solo partidos de la misma liga">
                            <input type="checkbox" data-fc-th-league="${sideKey}" ${slot.sameLeagueOnly ? 'checked' : ''}>
                            <span>Misma liga${targetLidTag ? ` (${esc(targetLidTag)})` : ''}</span>
                        </label>
                        <input type="search" class="fc-search-input" style="min-width:110px; width:115px;" data-fc-th-search="${sideKey}" value="${esc(slot.search || '')}" placeholder="Buscar rival...">
                    </div>
                </div>
                <div class="fc-th-kpi">
                    <span>${sum.total} PJ</span>
                    <span class="d-flex align-items-center gap-2">
                        <span style="color:#16834b;">V ${sum.wins}</span>
                        <span style="color:#9a6700;">E ${sum.draws}</span>
                        <span style="color:#c92a3a;">D ${sum.losses}</span>
                    </span>
                    <span class="d-flex align-items-center gap-2">
                        <span style="color:#15803d;">Cubre ${sum.cover_wins}${sum.cover_pct != null ? ` (${sum.cover_pct}%)` : ''}</span>
                        <span style="color:#b91c1c;">Falla ${sum.cover_losses}</span>
                        ${sum.over_pct != null ? `<span style="color:#115e59;">O ${sum.over_pct}%</span>` : ''}
                    </span>
                </div>
                <div class="fc-pc-table-wrap" style="max-height:360px; overflow-y:auto;">
                    <table class="fc-pc-table">
                        <thead>
                            <tr><th>Fecha</th><th class="text-center">Liga</th><th>Rival</th><th class="text-center">Res</th><th class="text-center">AH</th><th class="text-center">O/U</th><th class="text-center">Stats</th></tr>
                        </thead>
                        <tbody>${rowsHtml}</tbody>
                    </table>
                </div>`;
        } else {
            contentHtml = '<div class="text-muted text-center py-3 small">Selecciona un equipo para cargar su historial.</div>';
        }

        return `<div class="fc-th-panel ${borderCls}">
            <div class="fc-th-panel-head">
                <div class="d-flex align-items-center gap-1 flex-wrap">
                    <span class="badge ${sideKey === 'A' ? 'bg-primary' : 'bg-danger'}">${sideKey}</span>
                    <select class="fc-clean-select" style="font-weight:700; max-width:210px;" data-fc-th-select="${sideKey}">
                        <option value="">-- Elegir equipo --</option>
                        ${optionsHtml}
                    </select>
                </div>
                <div class="d-flex align-items-center gap-1 flex-wrap">
                    <span class="fc-scope-tag">${esc(slot.teamName || 'Equipo')}</span>
                    ${renderPosBadge(slot.teamName, { sameLeague: true, showPoints: true })}
                </div>
            </div>
            ${contentHtml}
        </div>`;
    }

    function renderInlineTeamHistoryHtml() {
        const ih = state.inlineHistory;
        if (!ih.open) return '';
        const titleA = ih.A.teamName || 'Equipo';
        const titleB = ih.compareMode ? (ih.B.teamName || ih.A.oppName || 'Rival') : '';

        let commonGroups = [];
        let sharedRivalNorms = null;
        let parallelSummaryHtml = '';
        let commonStripHtml = '';
        if (ih.compareMode && ih.A.data && ih.B.data) {
            const rowsA = filterInlineHistoryMatches(ih.A);
            const rowsB = filterInlineHistoryMatches(ih.B);
            commonGroups = collectInlineHistoryCommonGroups(rowsA, rowsB, titleA, titleB);
            if (commonGroups.length) {
                sharedRivalNorms = new Set();
                commonGroups.forEach((g) => g.norms.forEach((n) => sharedRivalNorms.add(n)));
            }
            const subjCtx = resolveInlineHistorySubjectContext(titleA, titleB);
            parallelSummaryHtml = renderInlineHistoryParallelSummaryHtml(rowsA, rowsB, titleA, titleB, subjCtx.subjectSide);
            commonStripHtml = renderInlineHistoryCommonRivalsHtml(commonGroups, titleA, titleB, {
                allRowsA: ih.A.data.matches || [],
                allRowsB: ih.B.data.matches || [],
                subjectSide: subjCtx.subjectSide,
                isLeftCurrent: subjCtx.isLeftCurrent,
                isRightCurrent: subjCtx.isRightCurrent,
            });
        }

        const liveBtnHtml = IS_BLIND
            ? ''
            : '<button type="button" class="fc-pc-mini-btn" id="fc-th-refresh-live" style="border-color:#16a34a; color:#15803d; background:#f0fdf4;"><i class="fa-solid fa-arrows-rotate me-1"></i>Al día</button>';

        return `<section class="fc-pc-team-history-inline" id="fc-pc-team-history-inline">
            <div class="d-flex justify-content-between align-items-center flex-wrap gap-2 pb-1 border-bottom">
                <div class="d-flex align-items-center gap-2 flex-wrap">
                    <span class="badge bg-primary"><i class="fa-solid fa-clock-rotate-left me-1"></i>HISTORIAL RIVAL</span>
                    <strong class="text-dark">${esc(titleA)}${titleB ? ` <span class="text-muted fw-normal">vs</span> ${esc(titleB)}` : ''}</strong>
                </div>
                <div class="d-flex align-items-center gap-1 flex-wrap">
                    ${liveBtnHtml}
                    <button type="button" class="fc-pc-mini-btn" id="fc-th-toggle-compare" style="border-color:#2563eb; color:${ih.compareMode ? '#ffffff' : '#1d4ed8'}; background:${ih.compareMode ? '#2563eb' : '#eff6ff'};"><i class="fa-solid fa-code-compare me-1"></i>${ih.compareMode ? 'Vista Simple' : 'Comparar con Rival'}</button>
                    <button type="button" class="fc-pc-hide-pill" id="fc-th-close" title="Cerrar historial">✕ Cerrar</button>
                </div>
            </div>
            <div class="fc-th-grid ${ih.compareMode ? 'is-dual' : ''}">
                ${renderInlineHistorySidePanel('A', sharedRivalNorms)}
                ${ih.compareMode ? renderInlineHistorySidePanel('B', sharedRivalNorms) : ''}
            </div>
            ${parallelSummaryHtml}
            ${commonStripHtml}
        </section>`;
    }

    function renderInlineCompareZone() {
        const icOpen = state.inlineCompare.open;
        const ihOpen = state.inlineHistory.open;
        if (!icOpen && !ihOpen) return '';
        const dualCls = (icOpen && ihOpen && !state.inlineHistory.compareMode) ? 'is-dual-open' : '';
        return `<div class="fc-pc-compare-zone ${dualCls}">${renderInlineCustomCompareHtml()}${renderInlineTeamHistoryHtml()}</div>`;
    }

    function refreshInlineCompareZoneDom() {
        const host = $('fc-pc-compare-zone-host');
        if (host) {
            host.innerHTML = renderInlineCompareZone();
        }
        if (typeof document !== 'undefined') {
            document.querySelectorAll('.fc-pc-pick-cb').forEach((cb) => {
                const role = cb.dataset.role;
                const rival = cb.dataset.rival || '';
                const sel = role === 'home' ? state.inlineCompare.teamA : state.inlineCompare.teamB;
                cb.checked = Boolean(sel && sameTeam(rival, sel));
            });
        }
    }

    function buildCalibratedBoardHtmlForFicha(t, homeRows, awayRows) {
        if (typeof window === 'undefined' || !window.OuContextAnalyzer || typeof window.OuContextAnalyzer.renderMatchMarketBoardHtml !== 'function') {
            return { topHtml: '', bottomHtml: '' };
        }
        const targetAhStr = (t.ah && t.ah !== '-') ? String(t.ah) : '';
        const mapRow = (r, defaultHome, sideRole) => ({
            score: r.score || '',
            ou: (r.ou && r.ou !== '-') ? r.ou : '',
            rival: r.rival || '',
            ah: (r.ah && r.ah !== '-') ? r.ah : '',
            teamIsHome: r.is_home !== undefined ? Boolean(r.is_home) : defaultHome,
            gf: Number.isFinite(r.goals_for) ? r.goals_for : null,
            ga: Number.isFinite(r.goals_against) ? r.goals_against : null,
            wdl: r.wdl || null,
            date: r.short_date || r.date || '',
            matchId: r.match_id || '',
            leagueId: r.league_id || '',
            rowHome: r.home_team || '',
            rowAway: r.away_team || '',
            rowHomeRed: r.home_red ?? '',
            rowAwayRed: r.away_red ?? '',
            rawDate: r.date || '',
            rowRole: sideRole,
            parentMatchId: t.match_id || '',
            parentHome: t.home || '',
            parentAway: t.away || '',
            currentAh: targetAhStr,
        });
        const leftList = (homeRows || []).map(r => mapRow(r, true, 'home'));
        const rightList = (awayRows || []).map(r => mapRow(r, false, 'away'));

        const commonLeftRows = leftList;
        const commonRightRows = rightList;

        const h2h0 = Array.isArray(state.data?.h2h_history) && state.data.h2h_history.length ? state.data.h2h_history[0] : null;
        let h2hInfo = null;
        if (h2h0) {
            let ahWinnerSide = null;
            if (h2h0.cover_own === 'COVER') ahWinnerSide = 'home';
            else if (h2h0.cover_own === 'NO_COVER') ahWinnerSide = 'away';
            else if (h2h0.cover_own === 'PUSH') ahWinnerSide = 'push';
            h2hInfo = {
                type: h2h0.is_same_stadium ? 'stadium' : 'general',
                label: h2h0.is_same_stadium ? 'Estadio' : 'General',
                date: h2h0.date || '',
                shortDate: h2h0.short_date || h2h0.date || '',
                score: h2h0.score || '',
                ouRaw: (h2h0.ou && h2h0.ou !== '-') ? h2h0.ou : '',
                ahMovClean: h2h0.ah_movement_vs_today || ((h2h0.ah && h2h0.ah !== '-') ? `AH ${h2h0.ah}` : ''),
                ahDeltaNum: typeof h2h0.ah_delta_vs_today === 'number' ? h2h0.ah_delta_vs_today : null,
                ahWinnerSide,
                ageDays: 180,
            };
        }

        const row0 = state.data?.row0 || {};
        const cand = row0.candidate || {};
        const homeStandings = row0.home_standings || cand.home_standings || null;
        const awayStandings = row0.away_standings || cand.away_standings || null;

        const targetOu = (t.ou && t.ou !== '-') ? String(t.ou) : '';
        const targetAh = (t.ah && t.ah !== '-') ? String(t.ah) : '';

        const boardHtml = window.OuContextAnalyzer.renderMatchMarketBoardHtml(leftList, rightList, targetOu, targetAh, {
            homeName: t.home || 'Local',
            awayName: t.away || 'Visitante',
            parentMatchId: t.match_id || '',
            h2hInfo,
            homeStandings,
            awayStandings,
            isNeutralVenue: Boolean(t.is_neutral_venue),
            isFichaCompleta: true,
            includeCommonRivals: false,
            commonLeftRows,
            commonRightRows,
        });

        let bottomHtml = '';
        if (typeof window.OuContextAnalyzer.findVisibleCommonRivalsAh === 'function'
            && typeof window.OuContextAnalyzer.renderCompactCommonRivalsSectionHtml === 'function') {
            const wasOpen = Boolean(typeof document !== 'undefined' && document.querySelector('.fc-cr-bottom-wrap input[data-mkt-cr-toggle]')?.checked);
            const commonAh = window.OuContextAnalyzer.findVisibleCommonRivalsAh(commonLeftRows, commonRightRows, true, false);
            const crSection = window.OuContextAnalyzer.renderCompactCommonRivalsSectionHtml(
                commonAh,
                t.home || 'Local',
                t.away || 'Visitante',
                targetOu,
                {
                    targetAhRaw: targetAh,
                    parentMatchId: t.match_id || '',
                    isFichaCompleta: true,
                    isNeutralVenue: Boolean(t.is_neutral_venue),
                    initiallyOpen: wasOpen,
                }
            );
            if (crSection) {
                bottomHtml = `<div class="fc-cr-bottom-wrap" style="margin:8px 0 10px;">${crSection}</div>`;
            }
        }

        return {
            topHtml: boardHtml ? `<div class="fc-calibrated-board-wrap" style="margin-bottom:10px;">${boardHtml}</div>` : '',
            bottomHtml,
        };
    }

    function renderTabTables() {
        const t = state.data.target || {};
        const tables = state.data.tables || {};
        const f = state.filters;
        const useAll = f.scope === 'all';
        const rawHome = useAll ? (tables.home_all || []) : (tables.home_venue || []);
        const rawAway = useAll ? (tables.away_all || []) : (tables.away_venue || []);

        const homeRows = filterTableRows(rawHome);
        const awayRows = filterTableRows(rawAway);
        const homeSum = calcSummaryFromRows(homeRows);
        const awaySum = calcSummaryFromRows(awayRows);

        const leagueTag = t.league_id ? `L.${t.league_id}` : '';
        const scopeLabelHome = (useAll ? 'TODOS' : 'CASA') + (f.sameLeagueOnly ? ' · LIGA' : '');
        const scopeLabelAway = (useAll ? 'TODOS' : 'FUERA') + (f.sameLeagueOnly ? ' · LIGA' : '');
        const calibratedBoard = buildCalibratedBoardHtmlForFicha(t, homeRows, awayRows);

        return `
            <div class="fc-toolbar-clean">
                <div class="fc-filter-group">
                    <div class="fc-seg-group" title="Sede de los partidos">
                        <button type="button" class="fc-seg-btn ${f.scope === 'venue' ? 'is-active' : ''}" data-fc-filter="scope" data-val="venue">Casa/Fuera</button>
                        <button type="button" class="fc-seg-btn ${f.scope === 'all' ? 'is-active' : ''}" data-fc-filter="scope" data-val="all">Todas</button>
                    </div>
                    <label class="fc-league-check ${f.sameLeagueOnly ? 'is-checked' : ''}" title="Filtrar solo partidos de la misma liga del partido actual">
                        <input type="checkbox" id="fc-filter-same-league" ${f.sameLeagueOnly ? 'checked' : ''}>
                        <span>Misma liga${leagueTag ? ` (${esc(leagueTag)})` : ''}</span>
                    </label>
                    <div class="fc-seg-group" title="Cantidad de partidos">
                        <button type="button" class="fc-seg-btn ${f.limit === '5' ? 'is-active' : ''}" data-fc-filter="limit" data-val="5">5</button>
                        <button type="button" class="fc-seg-btn ${f.limit === '10' ? 'is-active' : ''}" data-fc-filter="limit" data-val="10">10</button>
                        <button type="button" class="fc-seg-btn ${f.limit === '20' ? 'is-active' : ''}" data-fc-filter="limit" data-val="20">20</button>
                    </div>
                    <select id="fc-filter-role" class="fc-clean-select ${f.roleFilter !== 'all' ? 'is-filtered' : ''}" title="Filtrar por rol hándicap">
                        <option value="all" ${f.roleFilter === 'all' ? 'selected' : ''}>Rol: Todos</option>
                        <option value="FAV" ${f.roleFilter === 'FAV' ? 'selected' : ''}>Favorito (Fav)</option>
                        <option value="DOG" ${f.roleFilter === 'DOG' ? 'selected' : ''}>No favorito (Dog)</option>
                    </select>
                    <select id="fc-filter-outcome" class="fc-clean-select ${f.outcomeFilter !== 'all' ? 'is-filtered' : ''}" title="Filtrar por resultado AH o O/U">
                        <option value="all" ${f.outcomeFilter === 'all' ? 'selected' : ''}>Pick: Todos</option>
                        <option value="COVER" ${f.outcomeFilter === 'COVER' ? 'selected' : ''}>✓ Cubre AH</option>
                        <option value="NO_COVER" ${f.outcomeFilter === 'NO_COVER' ? 'selected' : ''}>✕ Falla AH</option>
                        <option value="OVER" ${f.outcomeFilter === 'OVER' ? 'selected' : ''}>↑ Over Goles</option>
                        <option value="UNDER" ${f.outcomeFilter === 'UNDER' ? 'selected' : ''}>↓ Under Goles</option>
                    </select>
                    <button type="button" class="fc-pill-btn is-toggle ${f.onlyCommon ? 'is-active' : ''}" data-fc-toggle="onlyCommon">★ Comunes</button>
                    <button type="button" class="fc-pill-btn is-toggle ${f.onlySimAh ? 'is-active' : ''}" data-fc-toggle="onlySimAh">≈ Mismo AH</button>
                </div>
                <div class="fc-filter-group">
                    <div class="fc-seg-group" title="Vista de hándicap">
                        <button type="button" class="fc-seg-btn ${state.ahViewMode === 'nowgoal' ? 'is-active' : ''}" data-fc-ah-mode="nowgoal">NowGoal</button>
                        <button type="button" class="fc-seg-btn ${state.ahViewMode === 'team' ? 'is-active' : ''}" data-fc-ah-mode="team">AH Equipo</button>
                    </div>
                    <input type="search" id="fc-search-rival" class="fc-search-input" value="${esc(f.search)}" placeholder="Buscar rival o liga...">
                </div>
            </div>

            ${calibratedBoard.topHtml}

            <div class="fc-pc-panel">
                <div class="fc-pc-team-grid">
                    ${renderPreCacheoTeamSection(t.home || 'Local', 'home', t.away || 'Visitante', homeRows, homeSum, scopeLabelHome)}
                    ${renderPreCacheoTeamSection(t.away || 'Visitante', 'away', t.home || 'Local', awayRows, awaySum, scopeLabelAway)}
                </div>
            </div>
            ${calibratedBoard.bottomHtml}
            <div id="fc-pc-compare-zone-host">${renderInlineCompareZone()}</div>
        `;
    }

    function renderCommonSideMiniTable(matches, sideRole, preferredSlot) {
        if (!matches || !matches.length) return '<div class="text-muted p-2">Sin partidos registrados</div>';
        return `<table class="fc-data-table">
            <thead><tr><th>Fecha</th><th class="text-center">Res</th><th class="text-center">AH</th><th class="text-center">Cov</th><th class="text-center">O/U</th><th class="text-end">Ver</th></tr></thead>
            <tbody>
                ${matches.map((m) => {
                    const covCode = resolveRowCovCode(m);
                    const ahPersp = formatAhPerspective(m.ah, m.is_home, state.ahViewMode, { teamAh: m.team_ah });
                    return `<tr>
                        <td><span class="fc-date-cell" title="${esc(m.date)} · Liga ${esc(m.league_id || '-')}"><span class="fc-venue-tag ${m.is_home ? 'is-h' : 'is-v'}">${m.is_home ? 'L' : 'V'}</span><span>${esc(m.short_date || m.date)}</span></span></td>
                        <td class="text-center ${resCellClass(m.wdl)}">${formatOrientedScore(m.score, m.is_home, m.wdl, m.home_red, m.away_red)}</td>
                        <td class="text-center">${ahPersp.html}</td>
                        <td class="text-center ${covCellClass(covCode)}"><span class="fc-cover-badge ${coverCssClass(covCode)}">${esc(coverLabel(covCode))}</span></td>
                        <td class="text-center ${ouCellClass(m.ou_res)}">${ouArrowHtml(m.ou, m.ou_res)}</td>
                        <td class="text-end">${buildRowActionButtonsHtml({
                            matchId: m.match_id,
                            homeTeam: m.home_team,
                            awayTeam: m.away_team,
                            date: m.date,
                            score: m.score,
                            ah: m.ah,
                            ou: m.ou,
                            leagueId: m.league_id || m.league || '',
                            homeRed: m.home_red,
                            awayRed: m.away_red,
                            role: sideRole,
                            preferredSlot,
                            homeId: m.home_id,
                            awayId: m.away_id,
                        })}</td>
                    </tr>
                    <tr class="fc-stats-subrow" style="display:none;"><td colspan="6" class="fc-stats-subcell"></td></tr>`;
                }).join('')}
            </tbody>
        </table>`;
    }

    function renderTabCommon() {
        const crList = state.data.common_rivals || [];
        const t = state.data.target || {};
        if (!crList.length) {
            return '<div class="fc-empty-box"><i class="fa-solid fa-circle-info me-1"></i>No se encontraron rivales comunes entre ambos equipos en sus últimos 20 partidos.</div>';
        }
        return `<div class="fc-common-grid">
            ${crList.map((cr, idx) => {
                const hSum = cr.summary?.home || {};
                const aSum = cr.summary?.away || {};
                return `<article class="fc-common-card">
                    <div class="fc-common-head">
                        <div class="d-flex align-items-center gap-2 flex-wrap">
                            <span class="badge ${cr.in_venue ? 'bg-warning text-dark' : 'bg-secondary'}">${cr.in_venue ? '★ En sede (Casa vs Fuera)' : 'Historial General'}</span>
                            <button type="button" class="fc-rival-link fs-6" data-fc-select-rival="${esc(cr.rival)}" data-fc-rival-side="home" title="Analizar historial completo de ${esc(cr.rival)} en Comparar A vs B">${esc(cr.rival)}</button>
                            ${renderPosBadge(cr.rival, { teamId: cr.rival_id, sameLeague: true, showPoints: true })}
                            ${buildQuickAbBtnsHtml(cr.rival)}
                        </div>
                        <div class="d-flex align-items-center gap-2 flex-wrap">
                            <button type="button" class="fc-act-btn is-stats" data-fc-compare-common="${idx}" title="Cargar las Stats del primer partido del Local (Slot A) vs primer partido del Visitante (Slot B) contra este rival">
                                <i class="fa-solid fa-code-compare me-1"></i>Comparar Stats A vs B
                            </button>
                            <button type="button" class="fc-act-btn is-col3" data-fc-select-team="${esc(cr.rival)}" data-fc-side="A" data-fc-opp="${esc(t.away)}">
                                Abrir ${esc(cr.rival)} en A vs B
                            </button>
                        </div>
                    </div>
                    <div class="fc-split-grid" style="padding:10px;">
                        <div class="fc-panel-card is-home">
                            <div class="fc-panel-head">
                                <span class="fw-bold text-primary">${esc(t.home)} vs ${esc(cr.rival)}</span>
                                ${summaryPillsHtml(hSum)}
                            </div>
                            <div class="fc-table-wrap">${renderCommonSideMiniTable(cr.home_matches, 'home', 'A')}</div>
                        </div>
                        <div class="fc-panel-card is-away">
                            <div class="fc-panel-head">
                                <span class="fw-bold text-danger">${esc(t.away)} vs ${esc(cr.rival)}</span>
                                ${summaryPillsHtml(aSum)}
                            </div>
                            <div class="fc-table-wrap">${renderCommonSideMiniTable(cr.away_matches, 'away', 'B')}</div>
                        </div>
                    </div>
                </article>`;
            }).join('')}
        </div>`;
    }

    function findCommonBetweenSides(matchesA, matchesB) {
        const mapA = new Map();
        const mapB = new Map();
        (matchesA || []).forEach((m) => {
            const rn = normTeam(m.rival);
            if (!rn) return;
            if (!mapA.has(rn)) mapA.set(rn, []);
            mapA.get(rn).push(m);
        });
        (matchesB || []).forEach((m) => {
            const rn = normTeam(m.rival);
            if (!rn) return;
            if (!mapB.has(rn)) mapB.set(rn, []);
            mapB.get(rn).push(m);
        });
        const commonSet = new Set();
        const pairs = [];
        mapA.forEach((listA, rn) => {
            if (mapB.has(rn)) {
                commonSet.add(rn);
                const listB = mapB.get(rn);
                const dA = String(listA[0]?.date || '');
                const dB = String(listB[0]?.date || '');
                pairs.push({
                    rival: listA[0]?.rival || listB[0]?.rival || rn,
                    rivalNorm: rn,
                    matchesA: listA,
                    matchesB: listB,
                    latestDate: dA > dB ? dA : dB,
                });
            }
        });
        pairs.sort((x, y) => String(y.latestDate || '').localeCompare(String(x.latestDate || '')));
        return { commonSet, pairs };
    }

    function filterMatchesByTargetLeague(matches) {
        const list = Array.isArray(matches) ? matches : [];
        const targetLid = normLeagueId(state.data?.target?.league_id);
        const hasBoolFlag = list.some((x) => typeof x?.same_league === 'boolean');
        if (!targetLid && !hasBoolFlag) return list;
        return list.filter((m) => rowMatchesTargetLeague(m, targetLid));
    }

    function getComparatorFilteredMatches(sideKey, commonSet) {
        const slot = state.comparator[sideKey];
        if (!slot?.data) return [];
        const raw = slot.data.matches || [];
        const targetLid = normLeagueId(state.data?.target?.league_id);
        const hasBoolFlag = raw.some((x) => typeof x?.same_league === 'boolean');
        const enforceSameLeague = Boolean(state.comparator.sameLeagueOnly && (targetLid || hasBoolFlag));

        return raw.filter((m) => {
            if (enforceSameLeague && !rowMatchesTargetLeague(m, targetLid)) return false;
            if (slot.venue !== 'all' && m.venue !== slot.venue) return false;
            if (state.comparator.roleFilter === 'FAV' || state.comparator.roleFilter === 'DOG') {
                if (resolveRowTeamRole(m) !== state.comparator.roleFilter) return false;
            }
            if (state.comparator.onlyCommonAB && commonSet && !commonSet.has(normTeam(m.rival))) {
                return false;
            }
            return true;
        });
    }

    function renderVsComparisonCard(nameA, sumA, nameB, sumB, commonCount) {
        if (!nameA || !nameB || !sumA || !sumB) return '';
        const pctWins = (s) => (s.total > 0 ? Math.round((s.wins * 1000) / s.total) / 10 : null);
        const rows = [
            { label: '% Victorias', a: pctWins(sumA), b: pctWins(sumB), unit: '%' },
            { label: '% AH Cubierto', a: sumA.cover_pct, b: sumB.cover_pct, unit: '%' },
            { label: '% AH Favorito', a: sumA.fav_cover_pct, b: sumB.fav_cover_pct, unit: '%' },
            { label: '% AH No Fav', a: sumA.dog_cover_pct, b: sumB.dog_cover_pct, unit: '%' },
            { label: '% Over Goles', a: sumA.over_pct, b: sumB.over_pct, unit: '%' },
            { label: 'Goles Favor / PJ', a: sumA.goals_for_avg, b: sumB.goals_for_avg, unit: '' },
            { label: 'Goles Contra / PJ', a: sumA.goals_against_avg, b: sumB.goals_against_avg, unit: '' },
        ];

        const barsHtml = rows.map((row) => {
            const na = (row.a !== null && row.a !== undefined && Number.isFinite(Number(row.a))) ? Number(row.a) : null;
            const nb = (row.b !== null && row.b !== undefined && Number.isFinite(Number(row.b))) ? Number(row.b) : null;
            let pA = 50;
            let pB = 50;
            if (na !== null && nb !== null && (na + nb) > 0) {
                pA = Math.round((na * 100) / (na + nb));
                pB = 100 - pA;
            } else if (na !== null && nb === null) {
                pA = 100; pB = 0;
            } else if (nb !== null && na === null) {
                pA = 0; pB = 100;
            }
            const txtA = na !== null ? `${na}${row.unit}` : 'N/D';
            const txtB = nb !== null ? `${nb}${row.unit}` : 'N/D';
            return `<div class="fc-vs-row">
                <div class="fc-vs-val is-a">${esc(txtA)}</div>
                <div class="fc-vs-bar-mid">
                    <div class="fc-vs-bar-label">${esc(row.label)}</div>
                    <div class="fc-vs-bar-track">
                        <div class="fc-vs-bar-a" style="width:${pA}%;"></div>
                        <div class="fc-vs-bar-b" style="width:${pB}%;"></div>
                    </div>
                </div>
                <div class="fc-vs-val is-b">${esc(txtB)}</div>
            </div>`;
        }).join('');

        return `<section class="fc-vs-card">
            <div class="fc-vs-header">
                <div class="fc-vs-side-name is-a"><span class="badge bg-primary">A</span><span>${esc(nameA)}</span><span class="badge bg-light text-dark border">${sumA.total} PJ</span></div>
                <div class="fc-vs-center-pill">VS · ${commonCount} Rivales Comunes A∩B</div>
                <div class="fc-vs-side-name is-b"><span class="badge bg-light text-dark border">${sumB.total} PJ</span><span>${esc(nameB)}</span><span class="badge bg-danger">B</span></div>
            </div>
            <div class="fc-vs-metrics">${barsHtml}</div>
        </section>`;
    }

    function renderMirrorCommonTable(aName, bName, pairs) {
        if (!pairs || !pairs.length) return '';
        const formatMiniSide = (m) => {
            if (!m) return '<span class="text-muted">-</span>';
            const ahP = formatAhPerspective(m.ah, m.is_home, state.ahViewMode, { teamAh: m.team_ah });
            const covCode = m.ah_eval?.code || m.ah_cover || 'SIN_DATO';
            return `<div class="d-flex flex-wrap align-items-center gap-2">
                <span class="fc-venue-tag ${m.is_home ? 'is-h' : 'is-v'}">${m.is_home ? 'L' : 'V'}</span>
                <span class="fc-row0-sub">${esc(m.date || '-')}</span>
                ${formatOrientedScore(m.score, m.is_home, m.wdl)}
                ${ahP.html}
                <span class="fc-cover-badge ${coverCssClass(covCode)}">${esc(coverLabel(covCode))}</span>
                ${ouArrowHtml(m.ou, m.ou_res)}
            </div>`;
        };

        return `<section class="fc-mirror-card">
            <div class="fc-mirror-head">
                <span class="fw-bold small text-dark"><i class="fa-solid fa-star text-warning me-1"></i>Espejo Directo: Frente a los Mismos Rivales (${esc(aName)} vs ${esc(bName)} · ${pairs.length})</span>
                <span class="text-muted" style="font-size:.69rem;">Compara en una sola línea cómo rindió cada uno ante el mismo rival</span>
            </div>
            <div class="fc-table-wrap">
                <table class="fc-data-table fc-mirror-table">
                    <thead>
                        <tr>
                            <th>${esc(aName)} (Lado A) vs Rival</th>
                            <th class="text-center">Rival Común</th>
                            <th>${esc(bName)} (Lado B) vs Rival</th>
                        </tr>
                    </thead>
                    <tbody>
                        ${pairs.slice(0, 14).map((p) => `<tr data-rival-norm="${esc(p.rivalNorm)}">
                            <td>${formatMiniSide(p.matchesA[0])}${p.matchesA.length > 1 ? `<div class="fc-row0-sub mt-1">+${p.matchesA.length - 1} cruce(s) previo(s)</div>` : ''}</td>
                            <td class="text-center">
                                <div class="d-inline-flex align-items-center justify-content-center gap-1 fw-bold text-dark">${esc(p.rival)}${renderPosBadge(p.rival, { sameLeague: true })}</div>
                                ${buildQuickAbBtnsHtml(p.rival)}
                            </td>
                            <td>${formatMiniSide(p.matchesB[0])}${p.matchesB.length > 1 ? `<div class="fc-row0-sub mt-1">+${p.matchesB.length - 1} cruce(s) previo(s)</div>` : ''}</td>
                        </tr>`).join('')}
                    </tbody>
                </table>
            </div>
        </section>`;
    }

    function renderComparatorSide(sideKey, commonSet = new Set()) {
        const slot = state.comparator[sideKey];
        const t = state.data.target || {};
        const teams = state.data.selectable_teams || [];
        const borderCls = sideKey === 'A' ? 'is-home' : 'is-away';
        const badgeCls = sideKey === 'A' ? 'bg-primary' : 'bg-danger';

        const optionsHtml = teams.map((item) => {
            const selected = sameTeam(item.name, slot.teamName) ? 'selected' : '';
            const roleTxt = item.role === 'target_home' ? ' [Local]' : (item.role === 'target_away' ? ' [Visita]' : (item.role === 'common_rival' ? ' ★ Común' : ''));
            return `<option value="${esc(item.name)}" ${selected}>${esc(item.name)}${roleTxt} (${item.count})</option>`;
        }).join('');

        let bodyHtml = '<div class="fc-empty-box">Selecciona un equipo arriba para cargar su historial reciente.</div>';
        if (slot.loading) {
            bodyHtml = '<div class="fc-loading-inline"><i class="fa-solid fa-spinner fa-spin me-2"></i>Cargando historial de ' + esc(slot.teamName) + '...</div>';
        } else if (slot.error) {
            bodyHtml = `<div class="alert alert-danger m-2 p-2 small mb-0">${esc(slot.error)}</div>`;
        } else if (slot.data) {
            const filtered = getComparatorFilteredMatches(sideKey, commonSet);
            const otherSlot = state.comparator[sideKey === 'A' ? 'B' : 'A'];
            const otherRivals = new Set((otherSlot.data?.matches || []).map((x) => normTeam(x.rival)));
            const stObj = calcSummaryFromRows(filtered);
            const stSummary = `<div class="px-3 py-2 border-bottom bg-white">${summaryPillsHtml(stObj)}</div>`;

            bodyHtml = `${stSummary}<div class="fc-table-wrap"><table class="fc-data-table">
                <thead><tr><th>Fecha</th><th>Rival</th><th class="text-center">Res</th><th class="text-center">AH</th><th class="text-center">Cov</th><th class="text-center">O/U</th><th class="text-end">Ver</th></tr></thead>
                <tbody>
                    ${filtered.length ? filtered.map((m) => {
                        const rNorm = normTeam(m.rival);
                        const isSharedAB = m.has_common_rival || (rNorm && (commonSet.has(rNorm) || otherRivals.has(rNorm)));
                        const covCode = resolveRowCovCode(m);
                        const ahPersp = formatAhPerspective(m.ah, m.is_home, state.ahViewMode, { teamAh: m.team_ah });
                        const compTxt = m.comparative_match
                            ? `<div class="fc-row0-sub">Oponente: <b>${esc(m.comparative_match.score || '-')}</b> (${esc(m.comparative_match.ah || '-')})</div>`
                            : '';
                        return `<tr class="${isSharedAB ? 'fc-row-common' : ''}" data-rival-norm="${esc(rNorm)}">
                            <td><span class="fc-date-cell" title="${esc(m.date)} · Liga ${esc(m.league_id || '-')}"><span class="fc-venue-tag ${m.is_home ? 'is-h' : 'is-v'}">${m.is_home ? 'L' : 'V'}</span><span>${esc(m.date)}</span></span></td>
                            <td>
                                <div class="fc-rival-cell">
                                    <button type="button" class="fc-rival-link" data-fc-select-team="${esc(m.rival)}" data-fc-side="${sideKey === 'A' ? 'B' : 'A'}" title="Cargar ${esc(m.rival)} en Lado ${sideKey === 'A' ? 'B' : 'A'}">${esc(m.rival)}</button>
                                    ${renderPosBadge(m.rival, { teamId: m.rival_id || (m.is_home ? m.away_id : m.home_id), sameLeague: rowMatchesTargetLeague(m, t.league_id) })}
                                    ${isSharedAB ? '<span class="fc-common-mark" title="Rival común A∩B">★</span>' : ''}
                                    ${buildQuickAbBtnsHtml(m.rival, slot.teamName)}
                                </div>
                                ${compTxt}
                            </td>
                            <td class="text-center ${resCellClass(m.wdl)}">${formatOrientedScore(m.score, m.is_home, m.wdl)}</td>
                            <td class="text-center">${ahPersp.html}</td>
                            <td class="text-center ${covCellClass(covCode)}"><span class="fc-cover-badge ${coverCssClass(covCode)}">${esc(coverLabel(covCode))}</span></td>
                            <td class="text-center ${ouCellClass(m.ou_res || 'SIN_DATO')}">${ouArrowHtml(m.ou, m.ou_res || 'SIN_DATO')}</td>
                            <td class="text-end">${buildRowActionButtonsHtml({
                                matchId: m.match_id,
                                homeTeam: m.home_team,
                                awayTeam: m.away_team,
                                date: m.date,
                                score: m.score,
                                ah: m.ah,
                                ou: m.ou,
                                leagueId: m.league_id || m.league || '',
                                homeRed: m.home_red,
                                awayRed: m.away_red,
                                role: sideKey === 'A' ? 'home' : 'away',
                                preferredSlot: sideKey,
                            })}</td>
                        </tr>
                        <tr class="fc-stats-subrow" style="display:none;"><td colspan="7" class="fc-stats-subcell"></td></tr>`;
                    }).join('') : `<tr><td colspan="7" class="text-center text-muted py-3">${state.comparator.sameLeagueOnly ? 'Sin partidos en esta liga · desmarca "Misma liga" para ver otras competiciones' : 'Sin partidos con los filtros actuales'}</td></tr>`}
                </tbody>
            </table></div>`;
        }

        return `<div class="fc-panel-card ${borderCls}">
            <div class="fc-panel-head">
                <div class="fc-panel-title-row">
                    <div class="fc-comp-select-row">
                        <span class="fc-scope-tag">${sideKey}</span>
                        <select class="fc-clean-select" style="min-width:190px; font-weight:700;" data-fc-comp-select="${sideKey}">
                            <option value="">-- Elegir equipo --</option>
                            ${optionsHtml}
                        </select>
                        ${renderPosBadge(slot.teamName, { sameLeague: true, showPoints: true })}
                    </div>
                    <div class="fc-seg-group">
                        <button type="button" class="fc-seg-btn ${slot.venue === 'all' ? 'is-active' : ''}" data-fc-comp-venue="${sideKey}" data-val="all">Todos</button>
                        <button type="button" class="fc-seg-btn ${slot.venue === 'home' ? 'is-active' : ''}" data-fc-comp-venue="${sideKey}" data-val="home">Casa</button>
                        <button type="button" class="fc-seg-btn ${slot.venue === 'away' ? 'is-active' : ''}" data-fc-comp-venue="${sideKey}" data-val="away">Fuera</button>
                    </div>
                </div>
            </div>
            ${bodyHtml}
        </div>`;
    }

    function renderTabTeams() {
        const aName = state.comparator.A.teamName;
        const bName = state.comparator.B.teamName;
        const customCol3 = state.comparator.customCol3;
        const teams = state.data.selectable_teams || [];
        const searchQ = normTeam(state.comparator.searchTeam || '');
        const matchingTeams = teams
            .filter((it) => !searchQ || normTeam(it.name).includes(searchQ))
            .slice(0, searchQ ? 12 : 8);

        const matchesA = state.comparator.A.data?.matches || [];
        const matchesB = state.comparator.B.data?.matches || [];
        const visibleLeagueA = state.comparator.sameLeagueOnly ? filterMatchesByTargetLeague(matchesA) : matchesA;
        const visibleLeagueB = state.comparator.sameLeagueOnly ? filterMatchesByTargetLeague(matchesB) : matchesB;
        const { commonSet, pairs } = (state.comparator.A.data && state.comparator.B.data)
            ? findCommonBetweenSides(visibleLeagueA, visibleLeagueB)
            : { commonSet: new Set(), pairs: [] };

        const filteredForSummaryA = getComparatorFilteredMatches('A', commonSet);
        const filteredForSummaryB = getComparatorFilteredMatches('B', commonSet);
        const sumA = state.comparator.A.data ? calcSummaryFromRows(filteredForSummaryA) : null;
        const sumB = state.comparator.B.data ? calcSummaryFromRows(filteredForSummaryB) : null;

        let col3Banner = '';
        if (state.comparator.customCol3Loading) {
            col3Banner = '<div class="fc-loading-inline mb-2"><i class="fa-solid fa-spinner fa-spin me-2"></i>Buscando H2H Col3 entre ' + esc(aName) + ' y ' + esc(bName) + '...</div>';
        } else if (customCol3) {
            const h = customCol3.h2h_col3 || {};
            if (h.status === 'found') {
                col3Banner = `<div class="alert alert-light border mb-2 py-2 px-3 small d-flex flex-wrap align-items-center justify-content-between gap-2">
                    <div>
                        <span class="fc-scope-tag me-2">H2H Col3</span>
                        <b>${esc(h.h2h_home_team_name)}</b> <span class="badge bg-dark mx-1">${esc(h.goles_home)}-${esc(h.goles_away)}</span> <b>${esc(h.h2h_away_team_name)}</b>
                        <span class="text-muted ms-2">AH ${esc(h.handicap || '-')} · ${esc(h.date || '')}</span>
                    </div>
                    ${buildRowActionButtonsHtml({
                        matchId: h.match_id || '',
                        homeTeam: h.h2h_home_team_name || aName,
                        awayTeam: h.h2h_away_team_name || bName,
                        date: h.date || '',
                        score: `${h.goles_home}:${h.goles_away}`,
                        ah: h.handicap || '',
                        ou: '',
                        preferredSlot: 'A',
                        statsOnly: true,
                        inlineStats: false,
                    })}
                </div>`;
            } else {
                col3Banner = `<div class="alert alert-secondary mb-2 py-2 px-3 small">${esc(h.resultado || `No se encontró H2H directo entre ${aName} y ${bName}`)}</div>`;
            }
        }

        const quickBarHtml = `<div class="fc-quick-team-bar">
            <span class="fc-quick-team-label">Equipos:</span>
            <input type="search" id="fc-comp-search-team" class="fc-search-input" style="min-width:150px;" value="${esc(state.comparator.searchTeam || '')}" placeholder="Buscar equipo A/B...">
            ${matchingTeams.map((it) => {
                const roleCls = it.role === 'target_home' ? 'is-target-home' : (it.role === 'target_away' ? 'is-target-away' : (it.role === 'common_rival' ? 'is-common' : ''));
                const icon = it.role === 'common_rival' ? '★ ' : '';
                return `<span class="fc-qteam-pill ${roleCls}">${icon}${esc(it.name)}${buildQuickAbBtnsHtml(it.name)}</span>`;
            }).join('')}
        </div>`;

        const compTargetLid = state.data?.target?.league_id ? `L.${state.data.target.league_id}` : '';

        return `
            ${quickBarHtml}
            <div class="fc-toolbar-clean">
                <div class="fc-filter-group">
                    <button type="button" class="fc-pill-btn" id="fc-comp-reset-targets"><i class="fa-solid fa-rotate-left me-1"></i>Local vs Visita</button>
                    <button type="button" class="fc-pill-btn" id="fc-comp-swap">A ⇄ B</button>
                    <label class="fc-league-check ${state.comparator.sameLeagueOnly ? 'is-checked' : ''}" title="Filtrar solo partidos de la misma liga del partido actual">
                        <input type="checkbox" id="fc-comp-same-league" ${state.comparator.sameLeagueOnly ? 'checked' : ''}>
                        <span>Misma liga${compTargetLid ? ` (${esc(compTargetLid)})` : ''}</span>
                    </label>
                    <div class="fc-seg-group">
                        <button type="button" class="fc-seg-btn ${state.ahViewMode === 'team' ? 'is-active' : ''}" data-fc-ah-mode="team">AH Equipo</button>
                        <button type="button" class="fc-seg-btn ${state.ahViewMode === 'nowgoal' ? 'is-active' : ''}" data-fc-ah-mode="nowgoal">NowGoal</button>
                    </div>
                    <div class="fc-seg-group">
                        <button type="button" class="fc-seg-btn ${state.comparator.roleFilter === 'all' ? 'is-active' : ''}" data-fc-comp-role="all">Todos</button>
                        <button type="button" class="fc-seg-btn ${state.comparator.roleFilter === 'FAV' ? 'is-active' : ''}" data-fc-comp-role="FAV">Fav</button>
                        <button type="button" class="fc-seg-btn ${state.comparator.roleFilter === 'DOG' ? 'is-active' : ''}" data-fc-comp-role="DOG">Dog</button>
                    </div>
                    <button type="button" class="fc-pill-btn is-toggle ${state.comparator.onlyCommonAB ? 'is-active' : ''}" data-fc-comp-toggle="onlyCommonAB">★ Solo Comunes (${pairs.length})</button>
                    <button type="button" class="fc-pill-btn is-toggle ${state.comparator.showMirror ? 'is-active' : ''}" data-fc-comp-toggle="showMirror">Espejo A∩B</button>
                </div>
                <div class="fc-filter-group">
                    <button type="button" class="fc-act-btn is-col3 py-1 px-2" id="fc-comp-find-col3" ${(!aName || !bName) ? 'disabled' : ''}>
                        H2H Col3 (${esc(aName || 'A')} vs ${esc(bName || 'B')})
                    </button>
                </div>
            </div>
            ${col3Banner}
            ${renderVsComparisonCard(aName, sumA, bName, sumB, pairs.length)}
            ${(state.comparator.showMirror && pairs.length) ? renderMirrorCommonTable(aName, bName, pairs) : ''}
            <div class="fc-split-grid">
                ${renderComparatorSide('A', commonSet)}
                ${renderComparatorSide('B', commonSet)}
            </div>
        `;
    }

    function renderHistoryRowsTbody(rows, sideRole, targetTeam, oppTeam) {
        if (!rows.length) {
            return '<tr><td colspan="7" class="text-center text-muted py-3">Sin partidos que cumplan los filtros actuales</td></tr>';
        }
        const preferredSlot = sideRole === 'home' ? 'A' : 'B';
        return rows.map((r) => {
            const commonCls = r.is_common_all ? 'fc-row-common' : '';
            const dateTitle = `${r.date || '-'}${r.league_id ? ` · Liga ${r.league_id}` : ''}`;
            const dateCell = `<span class="fc-date-cell" title="${esc(dateTitle)}">
                ${r.same_league ? '<span class="fc-league-dot" title="Misma liga"></span>' : ''}
                <span class="fc-venue-tag ${r.is_home ? 'is-h' : 'is-v'}">${r.is_home ? 'L' : 'V'}</span>
                <span>${esc(r.short_date || r.date)}</span>
            </span>`;
            const commonMark = r.is_common_all
                ? `<span class="fc-common-mark" title="${r.is_common_venue ? 'Rival común en esta sede' : 'Rival común en historial'}">★</span>`
                : '';
            const covCode = resolveRowCovCode(r);
            const ahPersp = formatAhPerspective(r.ah, r.is_home, state.ahViewMode, {
                teamAh: r.team_ah,
                isExactToday: r.is_exact_ah,
                isSimToday: r.is_similar_ah,
            });
            const actHtml = buildRowActionButtonsHtml({
                matchId: r.match_id,
                homeTeam: r.home_team,
                awayTeam: r.away_team,
                date: r.date,
                score: r.score,
                ah: r.ah,
                ou: r.ou,
                leagueId: r.league_id || r.league || '',
                homeRed: r.home_red,
                awayRed: r.away_red,
                role: sideRole,
                preferredSlot,
                homeId: r.home_id,
                awayId: r.away_id,
            });
            return `<tr class="${commonCls}" data-rival-norm="${esc(r.rival_norm || '')}">
                <td>${dateCell}</td>
                <td>
                    <div class="fc-rival-cell">
                        <button type="button" class="fc-rival-link" data-fc-select-rival="${esc(r.rival)}" data-fc-rival-side="${esc(sideRole)}" title="Comparar a ${esc(r.rival)} vs ${esc(oppTeam)}">${esc(r.rival)}</button>
                        ${renderPosBadge(r.rival, { teamId: r.rival_id, sameLeague: rowMatchesTargetLeague(r, state.data?.target?.league_id) })}
                        ${commonMark}
                        ${buildQuickAbBtnsHtml(r.rival, oppTeam)}
                    </div>
                </td>
                <td class="text-center ${resCellClass(r.wdl)}">${formatOrientedScore(r.score, r.is_home, r.wdl, r.home_red, r.away_red)}</td>
                <td class="text-center">${ahPersp.html}</td>
                <td class="text-center ${covCellClass(covCode)}"><span class="fc-cover-badge ${coverCssClass(covCode)}">${esc(coverLabel(covCode))}</span></td>
                <td class="text-center ${ouCellClass(r.ou_res)}">${ouArrowHtml(r.ou, r.ou_res)}</td>
                <td class="text-end">${actHtml}</td>
            </tr>
            <tr class="fc-stats-subrow" style="display:none;"><td colspan="7" class="fc-stats-subcell"></td></tr>`;
        }).join('');
    }

    function renderSimilarLineBlock(title, subtitle, homeObj, awayObj, target) {
        return `<div class="fc-panel-card mb-3">
            <div class="fc-panel-head">
                <div class="fc-panel-title-row">
                    <span class="fw-bold">${esc(title)}</span>
                    <span class="text-muted small">${esc(subtitle)}</span>
                </div>
            </div>
            <div class="fc-split-grid" style="padding:10px;">
                <div class="fc-panel-card is-home">
                    <div class="fc-panel-head">
                        <div class="fc-panel-title-row">
                            <span class="fw-bold text-primary">${esc(target.home)}</span>
                            <span class="fc-scope-tag">Obj ${esc(homeObj.target_line ?? '-')}</span>
                        </div>
                        ${summaryPillsHtml(homeObj.summary)}
                    </div>
                    <div class="fc-table-wrap">
                        <table class="fc-data-table">
                            <thead><tr><th>Fecha</th><th>Rival</th><th class="text-center">Res</th><th class="text-center">AH</th><th class="text-center">Cov</th><th class="text-center">O/U</th><th class="text-end">Ver</th></tr></thead>
                            <tbody>${renderHistoryRowsTbody(homeObj.rows || [], 'home', target.home, target.away)}</tbody>
                        </table>
                    </div>
                </div>
                <div class="fc-panel-card is-away">
                    <div class="fc-panel-head">
                        <div class="fc-panel-title-row">
                            <span class="fw-bold text-danger">${esc(target.away)}</span>
                            <span class="fc-scope-tag">Obj ${esc(awayObj.target_line ?? '-')}</span>
                        </div>
                        ${summaryPillsHtml(awayObj.summary)}
                    </div>
                    <div class="fc-table-wrap">
                        <table class="fc-data-table">
                            <thead><tr><th>Fecha</th><th>Rival</th><th class="text-center">Res</th><th class="text-center">AH</th><th class="text-center">Cov</th><th class="text-center">O/U</th><th class="text-end">Ver</th></tr></thead>
                            <tbody>${renderHistoryRowsTbody(awayObj.rows || [], 'away', target.away, target.home)}</tbody>
                        </table>
                    </div>
                </div>
            </div>
        </div>`;
    }

    function renderTabLines() {
        const sim = state.data.similar_lines || {};
        const t = state.data.target || {};
        return `
            ${renderSimilarLineBlock(
                `Handicap Asiático Similar (±${sim.ah_threshold ?? 0.5})`,
                'Comparación desde la perspectiva de cada equipo en sus últimos 20 partidos',
                sim.home_ah || {},
                sim.away_ah || {},
                t
            )}
            ${renderSimilarLineBlock(
                `Línea de Goles O/U Similar (±${sim.ou_threshold ?? 0.25})`,
                'Rendimiento Over / Under alrededor de la línea actual de goles',
                sim.home_ou || {},
                sim.away_ou || {},
                t
            )}
        `;
    }

    function renderTabH2hHistory() {
        const allH2h = state.data.h2h_history || [];
        const t = state.data.target || {};
        if (!allH2h.length) {
            return '<div class="fc-empty-box"><i class="fa-solid fa-clock-rotate-left me-1"></i>No hay enfrentamientos H2H previos registrados para este cruce.</div>';
        }

        const stadList = allH2h.filter((r) => r.is_same_stadium);
        const invList = allH2h.filter((r) => !r.is_same_stadium);
        const lastStad = stadList[0] || null;
        const lastAny = allH2h[0] || null;

        const todayPersp = formatAhPerspective(t.ah, true, state.ahViewMode, { teamAh: t.home_target_ah });

        const renderHeroHistoryCard = (entry, title, cls) => {
            if (!entry) {
                return `<div class="fc-h2h-card ${cls}">
                    <div class="fc-h2h-card-kicker">${esc(title)}</div>
                    <div class="text-muted small">Sin registro previo en esta condición</div>
                </div>`;
            }
            const ahP = formatAhPerspective(entry.ah, entry.is_same_stadium, state.ahViewMode, { teamAh: entry.home_persp_ah });
            const movAhHtml = entry.ah_movement_vs_today
                ? formatMovBadge(entry.ah_movement_vs_today, entry.ah_delta_vs_today, entry.ah_mov_dir_vs_today)
                : '';
            const movOuHtml = entry.ou_movement_vs_today
                ? formatMovBadge(`O/U ${entry.ou_movement_vs_today}`, entry.ou_delta_vs_today, entry.ou_mov_dir_vs_today)
                : '';
            return `<div class="fc-h2h-card ${cls}">
                <div class="fc-h2h-card-kicker">${esc(title)}</div>
                <div class="fc-h2h-card-main">
                    ${entry.year ? `<span class="fc-year-badge">${esc(entry.year)}</span>` : ''}
                    <span>${esc(entry.short_date || entry.date || '-')}</span>
                    ${formatMatchScore(entry.score, entry.wdl_local)}
                    ${ahP.html}
                </div>
                <div class="d-flex flex-wrap align-items-center gap-2 mt-1">
                    <span class="fc-stadium-pill ${entry.is_same_stadium ? 'is-same' : 'is-inv'}">${entry.is_same_stadium ? 'Mismo Estadio' : 'Estadio Invertido'}</span>
                    ${movAhHtml}
                    <span class="fc-cover-badge ${coverCssClass(entry.cover_own)}">Prop: ${esc(coverLabel(entry.cover_own))}</span>
                    <span class="fc-cover-badge ${coverCssClass(entry.cover_today)}">Hoy: ${esc(coverLabel(entry.cover_today))}</span>
                    ${ouArrowHtml(entry.ou, entry.ou_res)}
                    ${movOuHtml}
                </div>
            </div>`;
        };

        const heroHtml = `<div class="fc-h2h-hero">
            <div class="fc-h2h-card is-today">
                <div class="fc-h2h-card-kicker">HOY · PARTIDO ACTUAL (${esc(t.date || '-')})</div>
                <div class="fc-h2h-card-main">
                    <span>${esc(t.home || 'Local')} vs ${esc(t.away || 'Visitante')}</span>
                </div>
                <div class="d-flex flex-wrap align-items-center gap-2 mt-1">
                    ${todayPersp.html}
                    <span class="fc-ou-pill is-SIN_DATO">O/U ${esc(t.ou || '-')}</span>
                    <span class="fc-score-own">${esc(t.score || '?:?')}</span>
                </div>
            </div>
            ${renderHeroHistoryCard(lastStad, 'ÚLTIMO EN ESTE ESTADIO', 'is-stadium')}
            ${renderHeroHistoryCard(lastAny, 'ÚLTIMO EN GENERAL (CRUCE DIRECTO)', 'is-general')}
        </div>`;

        const hFilter = state.h2hFilter || 'all';
        const rows = allH2h.filter((r) => {
            if (hFilter === 'stadium') return !!r.is_same_stadium;
            if (hFilter === 'inverted') return !r.is_same_stadium;
            return true;
        });

        const fmtDeltaPrev = (val) => {
            if (val === null || val === undefined || Number.isNaN(Number(val))) return '';
            const n = Number(val);
            if (Math.abs(n) < 0.01) return '<div class="fc-row0-sub">= vs anterior</div>';
            return `<div class="fc-row0-sub fw-bold ${n > 0 ? 'text-primary' : 'text-warning-emphasis'}">${n > 0 ? '▲ +' : '▼ '}${formatNumClean(n)} vs ant.</div>`;
        };

        return `${heroHtml}
            <div class="fc-toolbar-clean">
                <div class="fc-filter-group">
                    <span class="fc-filter-label">Estadio H2H:</span>
                    <div class="fc-seg-group">
                        <button type="button" class="fc-seg-btn ${hFilter === 'all' ? 'is-active' : ''}" data-fc-h2h-filter="all">Todos (${allH2h.length})</button>
                        <button type="button" class="fc-seg-btn ${hFilter === 'stadium' ? 'is-active' : ''}" data-fc-h2h-filter="stadium">Mismo Estadio (${stadList.length})</button>
                        <button type="button" class="fc-seg-btn ${hFilter === 'inverted' ? 'is-active' : ''}" data-fc-h2h-filter="inverted">Invertido (${invList.length})</button>
                    </div>
                </div>
                <div class="fc-filter-group">
                    <span class="fc-filter-label">Vista AH:</span>
                    <div class="fc-seg-group">
                        <button type="button" class="fc-seg-btn ${state.ahViewMode === 'team' ? 'is-active' : ''}" data-fc-ah-mode="team">AH Local</button>
                        <button type="button" class="fc-seg-btn ${state.ahViewMode === 'nowgoal' ? 'is-active' : ''}" data-fc-ah-mode="nowgoal">NowGoal</button>
                    </div>
                </div>
            </div>
            <div class="fc-panel-card">
                <div class="fc-panel-head">
                    <div class="fc-panel-title-row">
                        <span class="fw-bold">Evolución Histórica Año a Año (${esc(t.home)} en perspectiva fija)</span>
                        <span class="text-muted small">Referencia hoy: ${esc(todayPersp.label)}</span>
                    </div>
                </div>
                <div class="fc-table-wrap">
                    <table class="fc-data-table">
                        <thead>
                            <tr>
                                <th>Año / Fecha</th>
                                <th>Estadio</th>
                                <th>Cruce Histórico</th>
                                <th class="text-center">Res</th>
                                <th class="text-center">AH</th>
                                <th class="text-center">Mov AH → Hoy</th>
                                <th class="text-center">Cov Propia / Hoy</th>
                                <th class="text-center">O/U · Mov → Hoy</th>
                                <th class="text-end">Ver</th>
                            </tr>
                        </thead>
                        <tbody>
                            ${rows.map((r) => {
                                const ahP = formatAhPerspective(r.ah, r.is_same_stadium, state.ahViewMode, { teamAh: r.home_persp_ah });
                                const movAhBadge = r.ah_movement_vs_today
                                    ? formatMovBadge(r.ah_movement_vs_today, r.ah_delta_vs_today, r.ah_mov_dir_vs_today)
                                    : '<span class="text-muted">-</span>';
                                const movOuBadge = r.ou_movement_vs_today
                                    ? formatMovBadge(r.ou_movement_vs_today, r.ou_delta_vs_today, r.ou_mov_dir_vs_today)
                                    : '';
                                return `<tr>
                                    <td style="white-space:nowrap;">
                                        ${r.year ? `<span class="fc-year-badge me-1">${esc(r.year)}</span>` : ''}
                                        <span>${esc(r.short_date || r.date || '-')}</span>
                                    </td>
                                    <td><span class="fc-stadium-pill ${r.is_same_stadium ? 'is-same' : 'is-inv'}">${r.is_same_stadium ? 'Mismo Estadio' : 'Invertido'}</span></td>
                                    <td>
                                        <span class="${r.is_same_stadium ? 'fw-bold text-primary' : 'text-dark'}">${esc(r.home_team)}</span>
                                        <span class="text-muted mx-1">vs</span>
                                        <span class="${r.is_same_stadium ? 'text-danger fw-bold' : 'text-dark'}">${esc(r.away_team)}</span>
                                        ${r.league ? `<div class="fc-row0-sub">${esc(r.league)}</div>` : ''}
                                    </td>
                                    <td class="text-center ${resCellClass(r.wdl_local)}">${formatMatchScore(r.score, r.wdl_local)}</td>
                                    <td class="text-center">${ahP.html}</td>
                                    <td class="text-center">${movAhBadge}${fmtDeltaPrev(r.ah_delta_vs_prev)}</td>
                                    <td class="text-center ${covCellClass(r.cover_own)}">
                                        <div class="d-flex flex-column align-items-center gap-1">
                                            <span class="fc-cover-badge ${coverCssClass(r.cover_own)}">Prop: ${esc(coverLabel(r.cover_own))}</span>
                                            <span class="fc-cover-badge ${coverCssClass(r.cover_today)}">Hoy: ${esc(coverLabel(r.cover_today))}</span>
                                        </div>
                                    </td>
                                    <td class="text-center ${ouCellClass(r.ou_res)}">
                                        <div class="d-flex flex-column align-items-center gap-1">
                                            ${ouArrowHtml(r.ou, r.ou_res)}
                                            ${movOuBadge}
                                        </div>
                                    </td>
                                    <td class="text-end">${buildRowActionButtonsHtml({
                                        matchId: r.match_id,
                                        homeTeam: r.home_team,
                                        awayTeam: r.away_team,
                                        date: r.date,
                                        score: r.score,
                                        ah: r.ah,
                                        ou: r.ou,
                                        leagueId: r.league || r.league_id || '',
                                        preferredSlot: 'A',
                                        statsOnly: true,
                                    })}</td>
                                </tr>
                                <tr class="fc-stats-subrow" style="display:none;"><td colspan="9" class="fc-stats-subcell"></td></tr>`;
                            }).join('')}
                        </tbody>
                    </table>
                </div>
            </div>`;
    }

    function formatShortFetchedTime(isoStr) {
        if (!isoStr) return '';
        try {
            const d = new Date(isoStr);
            if (Number.isNaN(d.getTime())) return '';
            return d.toLocaleString('es-ES', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' });
        } catch (_) {
            return '';
        }
    }

    function renderTabStandings() {
        const st = state.standings;
        const t = state.data.target || {};
        if (!st || st.loading) {
            return '<div class="fc-loading-card"><div class="spinner-border text-primary spinner-border-sm me-2"></div>Consultando tabla oficial de la liga...</div>';
        }
        if (st.error) {
            return `<div class="fc-panel-card">
                <div class="fc-panel-head">
                    <span class="fw-bold"><i class="fa-solid fa-trophy text-warning me-1"></i>${esc(t.league_name || 'Liga')}</span>
                    <div class="fc-filter-group">
                        <select class="fc-clean-select" data-fc-standings-season="1">${buildSeasonOptionsHtml()}</select>
                        <button type="button" class="fc-act-btn" data-fc-standings-refresh="1"><i class="fa-solid fa-arrows-rotate me-1"></i>Reintentar</button>
                    </div>
                </div>
                <div class="fc-empty-box text-danger"><i class="fa-solid fa-triangle-exclamation me-1"></i>${esc(st.error)}</div>
            </div>`;
        }
        if (st.reason === 'season_not_available') {
            return `<div class="fc-panel-card">
                <div class="fc-panel-head">
                    <div class="d-flex align-items-center gap-2 flex-wrap">
                        <span class="fw-bold"><i class="fa-solid fa-trophy text-warning me-1"></i>${esc(t.league_name || 'Liga')}</span>
                    </div>
                    <div class="fc-filter-group">
                        <select class="fc-clean-select" data-fc-standings-season="1">${buildSeasonOptionsHtml()}</select>
                        <button type="button" class="fc-act-btn" data-fc-standings-refresh="1"><i class="fa-solid fa-arrows-rotate me-1"></i>Actualizar</button>
                    </div>
                </div>
                <div class="fc-empty-box"><i class="fa-solid fa-calendar-xmark me-1 text-warning"></i>No hay tabla disponible en NowGoal para la temporada <strong>${esc(st.requested_season || state.standingsSeason)}</strong> en esta competición. Selecciona otro año arriba.</div>
            </div>`;
        }
        if (!st.available) {
            return `<div class="fc-panel-card">
                <div class="fc-panel-head">
                    <span class="fw-bold"><i class="fa-solid fa-trophy text-warning me-1"></i>${esc(t.league_name || 'Liga')}</span>
                    <button type="button" class="fc-act-btn" data-fc-standings-refresh="1"><i class="fa-solid fa-arrows-rotate me-1"></i>Buscar tabla</button>
                </div>
                <div class="fc-empty-box">Clasificación no disponible para esta competición o temporada.</div>
            </div>`;
        }

        const view = state.standingsView;
        let rows = (st.views && st.views[view]) ? st.views[view] : (st.views?.total || []);
        const groups = Array.isArray(st.groups) && st.groups.length ? st.groups : [];
        const selectedGroup = state.standingsGroup || st.active_group || (groups[0] || '');
        if (groups.length > 1 && selectedGroup && selectedGroup !== '__ALL__') {
            const filteredByGroup = rows.filter((r) => String(r.group || '') === selectedGroup);
            if (filteredByGroup.length) rows = filteredByGroup;
        }

        const commonSet = new Set((state.data.common_rivals || []).map((c) => normTeam(c.rival)));
        const fetchedLabel = formatShortFetchedTime(st.fetched_at);
        const histActive = isHistoricalSeasonActive();
        const groupSelectHtml = groups.length > 1
            ? `<select class="fc-clean-select" data-fc-standings-group="1" title="Grupo / Sub-liga">
                ${groups.map((g) => `<option value="${esc(g)}" ${g === selectedGroup ? 'selected' : ''}>${esc(g)}</option>`).join('')}
                <option value="__ALL__" ${selectedGroup === '__ALL__' ? 'selected' : ''}>Todos los grupos (${groups.length})</option>
            </select>`
            : '';

        let lastGroupRendered = '';
        const tbodyHtml = rows.map((r) => {
            const grpVal = String(r.group || '');
            let groupHeaderHtml = '';
            if (selectedGroup === '__ALL__' && groups.length > 1 && grpVal && grpVal !== lastGroupRendered) {
                lastGroupRendered = grpVal;
                groupHeaderHtml = `<tr class="fc-standings-group-row"><td colspan="10">${esc(grpVal)}</td></tr>`;
            }
            const isH = (r.team_id != null && st.home_team_id != null && String(r.team_id) === String(st.home_team_id)) || sameTeam(r.team, t.home);
            const isA = (r.team_id != null && st.away_team_id != null && String(r.team_id) === String(st.away_team_id)) || sameTeam(r.team, t.away);
            const isCom = !isH && !isA && commonSet.has(normTeam(r.team));
            const rowCls = isH ? 'is-target-home' : (isA ? 'is-target-away' : (isCom ? 'is-common-row' : ''));
            const tag = isH ? '<span class="badge bg-primary ms-1">LOCAL</span>'
                : (isA ? '<span class="badge bg-danger ms-1">VISITA</span>'
                : (isCom ? '<span class="fc-common-star">★ Común</span>' : ''));
            const formPills = Array.isArray(r.form)
                ? r.form.slice(-5).map((ch) => `<span class="fc-form-pill is-${esc(ch)}">${esc(ch)}</span>`).join('')
                : '';
            return `${groupHeaderHtml}<tr class="${rowCls}">
                <td class="text-center fw-bold" title="${esc(r.promotion || '')}">${esc(r.position ?? '-')}</td>
                <td>
                    <div class="fc-rival-cell">
                        <button type="button" class="fc-rival-link" data-fc-select-team="${esc(r.team)}" data-fc-side="${isA ? 'B' : 'A'}" title="Cargar ${esc(r.team)} en Comparar Equipos">${esc(r.team)}</button>
                        ${buildQuickAbBtnsHtml(r.team)}
                        ${tag}
                    </div>
                </td>
                <td class="text-center">${esc(r.matches ?? 0)}</td>
                <td class="text-center text-success fw-bold">${esc(r.wins ?? 0)}</td>
                <td class="text-center">${esc(r.draws ?? 0)}</td>
                <td class="text-center text-danger fw-bold">${esc(r.losses ?? 0)}</td>
                <td class="text-center">${Number(r.goal_difference) > 0 ? '+' : ''}${esc(r.goal_difference ?? 0)}</td>
                <td class="text-center font-monospace">${esc(r.scores_for ?? 0)}:${esc(r.scores_against ?? 0)}</td>
                <td class="text-center">${formPills || '-'}</td>
                <td class="text-center fw-bold">${esc(r.points ?? 0)}</td>
            </tr>`;
        }).join('');

        return `<div class="fc-panel-card">
            <div class="fc-panel-head">
                <div class="d-flex align-items-center gap-2 flex-wrap">
                    <span class="fw-bold"><i class="fa-solid fa-trophy text-warning me-1"></i>${esc(st.tournament || t.league_name || 'Liga')}</span>
                    <select class="fc-clean-select" data-fc-standings-season="1" title="Cambiar año / temporada de la tabla">${buildSeasonOptionsHtml()}</select>
                    ${groupSelectHtml}
                    ${histActive ? '<span class="badge bg-warning text-dark">Histórica</span>' : ''}
                    ${fetchedLabel ? `<span class="text-muted" style="font-size:.69rem;" title="Última actualización">Act. ${esc(fetchedLabel)}</span>` : ''}
                    <button type="button" class="fc-act-btn" data-fc-standings-refresh="1" title="Forzar descarga en vivo desde NowGoal"><i class="fa-solid fa-arrows-rotate me-1"></i>Actualizar</button>
                </div>
                <div class="fc-filter-group">
                    <button type="button" class="fc-pill-btn ${view === 'total' ? 'is-active' : ''}" data-fc-standings-view="total">General</button>
                    ${st.views?.home?.length ? `<button type="button" class="fc-pill-btn ${view === 'home' ? 'is-active' : ''}" data-fc-standings-view="home">Local</button>` : ''}
                    ${st.views?.away?.length ? `<button type="button" class="fc-pill-btn ${view === 'away' ? 'is-active' : ''}" data-fc-standings-view="away">Visitante</button>` : ''}
                </div>
            </div>
            <div class="fc-table-wrap">
                <table class="fc-standings-table">
                    <thead>
                        <tr>
                            <th class="text-center">#</th>
                            <th>Equipo</th>
                            <th class="text-center">PJ</th>
                            <th class="text-center">V</th>
                            <th class="text-center">E</th>
                            <th class="text-center">D</th>
                            <th class="text-center">DG</th>
                            <th class="text-center">Goles</th>
                            <th class="text-center">Forma</th>
                            <th class="text-center">Pts</th>
                        </tr>
                    </thead>
                    <tbody>${tbodyHtml}</tbody>
                </table>
            </div>
        </div>`;
    }

    function renderTriangulationTab() {
        return '<div id="fc-analyst-root" class="fc-analyst-root" aria-live="polite"></div>';
    }

    function renderActiveTab() {
        const container = $('fc-tab-content');
        if (!container || !state.data) return;
        let html = '';
        if (state.activeTab === 'tables') html = renderTabTables();
        else if (state.activeTab === 'triangulation') html = renderTriangulationTab();
        else if (state.activeTab === 'teams') html = renderTabTeams();
        else if (state.activeTab === 'common') html = renderTabCommon();
        else if (state.activeTab === 'h2h') html = renderTabH2hHistory();
        else if (state.activeTab === 'lines') html = renderTabLines();
        else if (state.activeTab === 'standings') html = renderTabStandings();
        container.innerHTML = html;
        if (state.activeTab === 'triangulation' && window.FichaTriangulation) {
            window.FichaTriangulation.mount($('fc-analyst-root'), { matchId: MATCH_ID, fetchStats: fetchMatchStatsCached });
        }

        if (typeof document !== 'undefined') {
            document.querySelectorAll('#fc-tabs-nav .fc-tab-btn').forEach((btn) => {
                btn.classList.toggle('is-active', btn.dataset.tab === state.activeTab);
            });
        }
    }

    let standingsRequestSeq = 0;

    async function ensureStandingsLoaded(opts = {}) {
        const hasSeasonParam = Object.prototype.hasOwnProperty.call(opts || {}, 'season');
        const reqSeason = String(hasSeasonParam ? (opts.season ?? '') : (state.standingsSeason || '')).trim();
        const forceRefresh = Boolean(opts && opts.forceRefresh);
        const cacheKey = reqSeason || '__CURRENT__';

        if (hasSeasonParam) {
            state.standingsSeason = reqSeason;
        }

        if (!forceRefresh && state.standingsCacheBySeason.has(cacheKey)) {
            const cachedResp = state.standingsCacheBySeason.get(cacheKey);
            state.standings = cachedResp;
            state.standingsGroup = '';
            if (Array.isArray(cachedResp.available_seasons) && cachedResp.available_seasons.length) {
                state.standingsAvailableSeasons = cachedResp.available_seasons;
            }
            if (cachedResp.current_season) {
                state.standingsCurrentSeason = cachedResp.current_season;
            }
            syncSeasonBarDom();
            renderRow0();
            renderActiveTab();
            refreshInlineCompareZoneDom();
            return;
        }

        if (forceRefresh) {
            state.standingsCacheBySeason.delete(cacheKey);
            if (!reqSeason || reqSeason === state.standingsCurrentSeason) {
                state.standingsCacheBySeason.delete('__CURRENT__');
                if (state.standingsCurrentSeason) {
                    state.standingsCacheBySeason.delete(String(state.standingsCurrentSeason));
                }
            }
        }

        const t = state.data?.target || {};
        if (!t.home || !t.away) return;

        const seq = ++standingsRequestSeq;
        state.standings = { ...(state.standings || {}), loading: true };
        syncSeasonBarDom();
        if (state.activeTab === 'standings') renderActiveTab();

        try {
            const resp = await fetchJson('/api/sofascore/league-table', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    home_name: t.home || '',
                    away_name: t.away || '',
                    home_id: t.home_id || '',
                    away_id: t.away_id || '',
                    league_name: t.league_name || '',
                    match_date: t.date || '',
                    goal_line: t.ou || '',
                    match_id: t.match_id || MATCH_ID,
                    nowgoal_league_id: t.league_id || '',
                    season: reqSeason,
                    force_refresh: forceRefresh,
                    strict_same_league: true,
                }),
            });
            if (seq !== standingsRequestSeq) return;
            state.standings = resp;
            state.standingsGroup = '';
            if (Array.isArray(resp.available_seasons) && resp.available_seasons.length) {
                state.standingsAvailableSeasons = resp.available_seasons;
            }
            if (resp.current_season) {
                state.standingsCurrentSeason = resp.current_season;
            } else if (!reqSeason && resp.season && !state.standingsCurrentSeason) {
                state.standingsCurrentSeason = resp.season;
            }
            if (resp.available && !resp.partial) {
                state.standingsCacheBySeason.set(cacheKey, resp);
                if (resp.season) {
                    state.standingsCacheBySeason.set(String(resp.season), resp);
                }
            }
        } catch (err) {
            if (seq !== standingsRequestSeq) return;
            state.standings = { error: err.message || 'Error cargando clasificación' };
        }

        syncSeasonBarDom();
        renderRow0();
        const activeId = (typeof document !== 'undefined' && document.activeElement) ? document.activeElement.id : '';
        const caret = (typeof document !== 'undefined' && document.activeElement && typeof document.activeElement.selectionStart === 'number')
            ? document.activeElement.selectionStart
            : null;
        renderActiveTab();
        if (activeId && (activeId === 'fc-search-rival' || activeId === 'fc-comp-search-team')) {
            const restored = $(activeId);
            if (restored) {
                restored.focus();
                if (caret !== null) restored.setSelectionRange(caret, caret);
            }
        }
        refreshInlineCompareZoneDom();
    }

    function findTeamLookupMeta(teamName) {
        const cleanName = String(teamName || '').trim();
        if (!cleanName) return { matchId: '', teamId: '' };
        const t = state.data?.target || {};
        if (sameTeam(cleanName, t.home)) {
            return { matchId: '', teamId: String(t.home_id || '').trim() };
        }
        if (sameTeam(cleanName, t.away)) {
            return { matchId: '', teamId: String(t.away_id || '').trim() };
        }

        let bestMatchId = '';
        let bestTeamId = '';
        const accept = (mid, tid) => {
            const cm = String(mid || '').replace(/\D/g, '');
            const ct = String(tid || '').replace(/\D/g, '');
            if (!bestMatchId && cm) bestMatchId = cm;
            if (!bestTeamId && ct) bestTeamId = ct;
            return Boolean(bestMatchId && bestTeamId);
        };

        const tables = state.data?.tables || {};
        for (const listKey of ['home_all', 'away_all', 'home_venue', 'away_venue']) {
            const rows = tables[listKey];
            if (!Array.isArray(rows)) continue;
            for (const r of rows) {
                if (!r || typeof r !== 'object') continue;
                if (sameTeam(r.rival, cleanName)) {
                    const tid = r.rival_id || (r.is_home ? r.away_id : r.home_id);
                    if (accept(r.match_id, tid)) return { matchId: bestMatchId, teamId: bestTeamId };
                } else if (sameTeam(r.home_team, cleanName)) {
                    if (accept(r.match_id, r.home_id)) return { matchId: bestMatchId, teamId: bestTeamId };
                } else if (sameTeam(r.away_team, cleanName)) {
                    if (accept(r.match_id, r.away_id)) return { matchId: bestMatchId, teamId: bestTeamId };
                }
            }
        }

        for (const cr of (state.data?.common_rivals || [])) {
            if (!cr || typeof cr !== 'object' || !sameTeam(cr.rival, cleanName)) continue;
            const firstRow = cr.home_matches?.[0] || cr.away_matches?.[0] || {};
            const tid = cr.rival_id || firstRow.rival_id || (firstRow.is_home ? firstRow.away_id : firstRow.home_id);
            if (accept(firstRow.match_id, tid)) return { matchId: bestMatchId, teamId: bestTeamId };
        }

        for (const r of (state.data?.h2h_history || [])) {
            if (!r || typeof r !== 'object') continue;
            if (sameTeam(r.home_team, cleanName)) {
                if (accept(r.match_id, r.home_id)) return { matchId: bestMatchId, teamId: bestTeamId };
            } else if (sameTeam(r.away_team, cleanName)) {
                if (accept(r.match_id, r.away_id)) return { matchId: bestMatchId, teamId: bestTeamId };
            }
        }

        return { matchId: bestMatchId, teamId: bestTeamId };
    }

    async function loadTeamComparatorSlot(sideKey, teamName, opponentName, lookupOpts = {}) {
        const cleanTeam = String(teamName || '').trim();
        if (!cleanTeam) return;
        const slot = state.comparator[sideKey];
        const t = state.data?.target || {};
        const opp = opponentName || state.comparator[sideKey === 'A' ? 'B' : 'A'].teamName || (sideKey === 'A' ? t.away : t.home) || '';
        const meta = findTeamLookupMeta(cleanTeam);
        const resolvedMid = String(lookupOpts?.matchId || meta.matchId || '').trim();
        const resolvedTid = String(lookupOpts?.teamId || meta.teamId || '').trim();

        slot.teamName = cleanTeam;
        slot.error = null;
        state.comparator.customCol3 = null;

        const cacheKey = `${normTeam(cleanTeam)}|${normTeam(opp)}|${resolvedMid}`;
        if (state.caches.teamHistory.has(cacheKey)) {
            slot.data = state.caches.teamHistory.get(cacheKey);
            slot.loading = false;
            if (state.activeTab === 'teams') renderActiveTab();
            return;
        }

        slot.loading = true;
        if (state.activeTab === 'teams') renderActiveTab();
        try {
            const rawBody = await fetchJson('/api/team_recent_history', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    team_name: cleanTeam,
                    match_id: resolvedMid,
                    team_id: resolvedTid,
                    parent_match_id: t.match_id || MATCH_ID,
                    league_id: t.league_id || '',
                    opponent_name: opp,
                }),
            });
            const body = filterBlindHistoryResponse(rawBody);
            slot.data = body;
            state.caches.teamHistory.set(cacheKey, body);
        } catch (err) {
            slot.error = err.message || 'No se pudo cargar el historial del equipo';
        } finally {
            slot.loading = false;
            if (state.activeTab === 'teams') renderActiveTab();
        }
    }

    function openTeamInComparator(teamName, sideKey, oppName) {
        state.activeTab = 'teams';
        const target = state.data?.target || {};
        const otherKey = sideKey === 'A' ? 'B' : 'A';
        const resolvedOpp = oppName || state.comparator[otherKey].teamName || (sideKey === 'A' ? target.away : target.home);

        if (resolvedOpp && !state.comparator[otherKey].data && !state.comparator[otherKey].loading) {
            loadTeamComparatorSlot(otherKey, resolvedOpp, teamName);
        }
        loadTeamComparatorSlot(sideKey, teamName, resolvedOpp);
        renderActiveTab();
        $('fc-tab-content')?.scrollIntoView({ behavior: 'smooth', block: 'start' });
    }

    function resolveInspectorSlot(preferred) {
        if (state.inspectorTarget === 'A' || state.inspectorTarget === 'B') {
            return state.inspectorTarget;
        }
        if (preferred === 'A' || preferred === 'B') {
            return preferred;
        }
        const chosen = state.inspectorNextAuto;
        state.inspectorNextAuto = chosen === 'A' ? 'B' : 'A';
        return chosen;
    }

    function buildPreCacheoStatsCardHtml({
        statsList = [],
        homeTeam = '',
        awayTeam = '',
        date = '',
        score = '',
        ah = '',
        ou = '',
        leagueId = '',
        homeRed = null,
        awayRed = null,
        showHideBtn = false,
        showDualBtn = false,
        dualAttrs = '',
    } = {}) {
        const parseVal = (v) => {
            if (v === undefined || v === null || v === '') return 0;
            const m = String(v).match(/(\d+)/);
            return m ? parseInt(m[0], 10) : 0;
        };

        let shotsTotal = null;
        let shotsTarget = null;
        let dangerousAttacks = null;
        let totalAttacks = null;
        let corners = null;
        let redCards = null;

        if (Array.isArray(statsList) && statsList.length) {
            statsList.forEach((s) => {
                if (!s) return;
                const name = String(s.name || s.label || s.stat_name || '').toLowerCase().trim();
                const h = parseVal(s.home);
                const a = parseVal(s.away);

                if ((name.includes('puerta') || name.includes('target') || name.includes('shots on goal')) && shotsTarget === null) {
                    shotsTarget = [h, a];
                } else if ((name.includes('tiro') || name.includes('shot')) && !name.includes('puerta') && !name.includes('target') && shotsTotal === null) {
                    shotsTotal = [h, a];
                } else if ((name.includes('peligros') || name.includes('dangerous')) && dangerousAttacks === null) {
                    dangerousAttacks = [h, a];
                } else if ((name.includes('ataque') || name.includes('attack')) && !name.includes('peligros') && !name.includes('dangerous') && totalAttacks === null) {
                    totalAttacks = [h, a];
                } else if ((name.includes('corner') || name.includes('córner') || name.includes('esquina')) && corners === null) {
                    corners = [h, a];
                } else if ((s.is_red_card || name.includes('roja') || name.includes('red card') || name === 'rcard') && redCards === null) {
                    redCards = [h, a];
                }
            });
        }

        if (redCards === null && ((homeRed !== null && homeRed !== undefined && String(homeRed).trim() !== '') || (awayRed !== null && awayRed !== undefined && String(awayRed).trim() !== ''))) {
            const hr = parseVal(homeRed);
            const ar = parseVal(awayRed);
            if (hr > 0 || ar > 0 || String(homeRed).trim() === '0' || String(awayRed).trim() === '0') {
                redCards = [hr, ar];
            }
        }
        if (redCards === null && (shotsTotal || shotsTarget || dangerousAttacks || totalAttacks)) {
            redCards = [0, 0];
        }

        const anyRed = Boolean(redCards && (redCards[0] > 0 || redCards[1] > 0));
        const hasStats = Boolean(shotsTotal || shotsTarget || dangerousAttacks || totalAttacks || corners || anyRed);

        const stH = shotsTotal ? shotsTotal[0] : 0;
        const stA = shotsTotal ? shotsTotal[1] : 0;
        const spH = shotsTarget ? shotsTarget[0] : 0;
        const spA = shotsTarget ? shotsTarget[1] : 0;
        const daH = dangerousAttacks ? dangerousAttacks[0] : 0;
        const daA = dangerousAttacks ? dangerousAttacks[1] : 0;
        const taH = totalAttacks ? totalAttacks[0] : 0;
        const taA = totalAttacks ? totalAttacks[1] : 0;

        const renderRow = (iconHtml, labelText, hVal, aVal, isDanger = false) => {
            const hWin = hVal >= aVal;
            const aWin = aVal >= hVal;
            return `<div class="fc-pc-stat-row ${isDanger ? 'is-danger' : ''}" data-stat-name="${esc(labelText)}" data-home-val="${hVal}" data-away-val="${aVal}" title="${esc(labelText)}">
                <span class="fc-pc-stat-val ${hWin ? 'is-win' : 'is-loss'}">${hVal}</span>
                <span class="fc-pc-stat-mid" title="${esc(labelText)}" aria-label="${esc(labelText)}">${iconHtml}</span>
                <span class="fc-pc-stat-val ${aWin ? 'is-win' : 'is-loss'}">${aVal}</span>
            </div>`;
        };

        const renderRedRow = (hVal, aVal) => {
            const hHas = hVal > 0;
            const aHas = aVal > 0;
            return `<div class="fc-pc-stat-row is-red-row" data-stat-name="Tarjetas rojas" data-home-val="${hVal}" data-away-val="${aVal}" title="Tarjetas Rojas (Expulsiones)">
                <span class="fc-pc-stat-val ${hHas ? 'is-red-on' : 'is-red-off'}">${hVal}</span>
                <span class="fc-pc-stat-mid" title="${(hHas || aHas) ? 'Tarjetas Rojas registradas' : 'Sin tarjetas rojas'}" aria-label="Tarjetas rojas">🟥</span>
                <span class="fc-pc-stat-val ${aHas ? 'is-red-on' : 'is-red-off'}">${aVal}</span>
            </div>`;
        };

        let statsBodyHtml = '';
        if (hasStats) {
            statsBodyHtml = `<div class="fc-pc-stats-body">
                ${renderRow('⚽', 'Tiros totales', stH, stA, false)}
                ${renderRow('🎯', 'Tiros a puerta', spH, spA, false)}
                ${renderRow('📊', 'Ataques totales', taH, taA, false)}
                ${renderRow('⚡', 'Ataques peligrosos', daH, daA, true)}
                ${corners ? renderRow('🚩', 'Córners', corners[0], corners[1], false) : ''}
                ${redCards ? renderRedRow(redCards[0], redCards[1]) : ''}
            </div>`;
        } else {
            statsBodyHtml = `<div class="fc-pc-stats-empty">
                <span><i class="fa-solid fa-circle-info me-1"></i>Sin estadísticas detalladas en NowGoal</span>
                ${showHideBtn ? '<button type="button" class="fc-pc-mini-btn" data-fc-inline-retry="1">🔄 Reintentar</button>' : ''}
            </div>`;
        }

        const rawScore = String(score || '').trim();
        const cleanScore = rawScore ? rawScore.replace(':', ' - ').replace(/^(\d+)-(\d+)$/, '$1 - $2') : '-';
        const cleanAh = String(ah || '').replace(/^AH\s*/i, '').trim();
        const formattedAh = (cleanAh && cleanAh !== '-' && cleanAh !== 'N/A') ? cleanAh : '-';
        const cleanOu = String(ou || '').replace(/^(?:O\/U|OU|Goles|Goals)\s*/i, '').trim();
        const formattedOu = (cleanOu && cleanOu !== '-' && cleanOu !== 'N/A') ? cleanOu : '-';
        const cleanLeague = String(leagueId || '').replace(/^L\.?/i, '').trim();
        const homeRedBadge = (redCards && redCards[0] > 0) ? `<span class="fc-pc-red-tag" title="${redCards[0]} tarjeta(s) roja(s)">🟥${redCards[0] > 1 ? redCards[0] : ''}</span>` : '';
        const awayRedBadge = (redCards && redCards[1] > 0) ? `<span class="fc-pc-red-tag" title="${redCards[1]} tarjeta(s) roja(s)">🟥${redCards[1] > 1 ? redCards[1] : ''}</span>` : '';
        const topBarRedBadge = anyRed ? `<span class="fc-pc-red-pill">🟥 ROJA (${redCards[0]}-${redCards[1]})</span>` : '';

        return `<div class="fc-pc-stats-card ${anyRed ? 'is-has-red' : ''}">
            <div class="fc-pc-topbar">
                <span class="fc-pc-title-pill"><i class="fa-solid fa-chart-simple"></i> ESTADÍSTICAS DEL PARTIDO</span>
                <div class="fc-pc-topbar-right">
                    ${topBarRedBadge}
                    ${cleanLeague && cleanLeague !== '-' ? `<span class="fc-pc-league-pill">LIGA ${esc(cleanLeague)}</span>` : ''}
                    ${date ? `<span class="fc-pc-date">📅 ${esc(date)}</span>` : ''}
                    ${showDualBtn ? `<button type="button" class="fc-pc-mini-btn" data-fc-send-dual="1" ${dualAttrs} title="Enviar al Inspector Dual A vs B">⇄ Dual</button>` : ''}
                    ${showHideBtn ? '<button type="button" class="fc-pc-hide-pill" data-fc-inline-hide="1" data-fc-slot-close="stats" title="Clic para cerrar / ocultar esta ficha">✕ ocultar</button>' : ''}
                </div>
            </div>
            <div class="fc-pc-match-head">
                <div class="fc-pc-team" title="${esc(homeTeam)}">
                    <span class="fc-pc-bar-home"></span>
                    <span class="fc-pc-team-name">${esc(homeTeam || 'Local')}${homeRedBadge}</span>
                </div>
                <div class="fc-pc-center-boxes">
                    <div class="fc-pc-box is-ft">
                        <span class="fc-pc-box-val">${esc(cleanScore)}</span>
                        <span class="fc-pc-box-lbl">FT</span>
                    </div>
                    <div class="fc-pc-box is-ah" title="Línea Asian Handicap">
                        <span class="fc-pc-box-lbl">AH</span>
                        <span class="fc-pc-box-val">${esc(formattedAh)}</span>
                    </div>
                    <div class="fc-pc-box is-ou" title="Línea Over/Under Goles">
                        <span class="fc-pc-box-lbl">GOLES</span>
                        <span class="fc-pc-box-val">${esc(formattedOu)}</span>
                    </div>
                </div>
                <div class="fc-pc-team is-away" title="${esc(awayTeam)}">
                    <span class="fc-pc-team-name">${esc(awayTeam || 'Visitante')}${awayRedBadge}</span>
                    <span class="fc-pc-bar-away"></span>
                </div>
            </div>
            ${statsBodyHtml}
        </div>`;
    }

    function renderStatsSlotHtml(resp, meta, opts = {}) {
        const rows = Array.isArray(resp?.stats) ? resp.stats : [];
        const finalOu = (resp?.ou_line && resp.ou_line !== '-' && resp.ou_line !== 'N/A') ? resp.ou_line : (meta.ou || '');
        const finalAh = (resp?.ah_line && resp.ah_line !== '-' && resp.ah_line !== 'N/A') ? resp.ah_line : (meta.ah || '');
        const finalHomeRed = (resp?.home_red !== undefined && resp?.home_red !== null) ? resp.home_red : meta.homeRed;
        const finalAwayRed = (resp?.away_red !== undefined && resp?.away_red !== null) ? resp.away_red : meta.awayRed;
        return buildPreCacheoStatsCardHtml({
            statsList: rows,
            homeTeam: meta.homeTeam || '',
            awayTeam: meta.awayTeam || '',
            date: meta.date || '',
            score: meta.score || '',
            ah: finalAh,
            ou: finalOu,
            leagueId: meta.leagueId || '',
            homeRed: finalHomeRed,
            awayRed: finalAwayRed,
            showHideBtn: Boolean(opts.showHideBtn),
            showDualBtn: Boolean(opts.showDualBtn),
            dualAttrs: opts.dualAttrs || '',
        });
    }

    async function fetchMatchStatsCached(meta, forceReload = false) {
        const t = state.data?.target || {};
        const mid = String(meta.matchId || '').replace(/\D/g, '');
        const cKeyId = mid ? `id:${mid}` : '';
        const cKeyMeta = `meta:${meta.homeTeam}|${meta.awayTeam}|${meta.date}|${meta.score}`;
        if (!forceReload) {
            const cached = (cKeyId && state.caches.stats.get(cKeyId)) || state.caches.stats.get(cKeyMeta);
            if (cached) return cached;
        }
        const res = await fetchJson('/api/match_stats', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                match_id: mid,
                parent_match_id: t.match_id || MATCH_ID,
                row_home: meta.homeTeam,
                row_away: meta.awayTeam,
                row_date: meta.date,
                row_score: meta.score,
                row_ah: meta.ah,
                row_ou: meta.ou,
                row_home_red: meta.homeRed,
                row_away_red: meta.awayRed,
            }),
        });
        if (cKeyId) state.caches.stats.set(cKeyId, res);
        state.caches.stats.set(cKeyMeta, res);
        return res;
    }

    function metaFromDataset(d) {
        return {
            matchId: d.mid || '',
            homeTeam: d.home || '',
            awayTeam: d.away || '',
            date: d.date || '',
            score: d.score || '',
            ah: d.ah || '',
            ou: d.ou || '',
            leagueId: d.league || '',
            homeRed: d.homeRed,
            awayRed: d.awayRed,
            role: d.role || 'home',
            preferredSlot: d.slot || '',
        };
    }

    function buildDualAttrString(meta) {
        return [
            `data-mid="${esc(meta.matchId || '')}"`,
            `data-home="${esc(meta.homeTeam || '')}"`,
            `data-away="${esc(meta.awayTeam || '')}"`,
            `data-date="${esc(meta.date || '')}"`,
            `data-score="${esc(meta.score || '')}"`,
            `data-ah="${esc(meta.ah || '')}"`,
            `data-ou="${esc(meta.ou || '')}"`,
            `data-league="${esc(meta.leagueId || '')}"`,
            `data-home-red="${esc(meta.homeRed ?? '')}"`,
            `data-away-red="${esc(meta.awayRed ?? '')}"`,
            `data-role="${esc(meta.role || 'home')}"`,
            `data-slot="${esc(meta.preferredSlot || '')}"`,
        ].join(' ');
    }

    async function toggleInlineStats(btn, forceReload = false) {
        if (!btn) return;
        const meta = metaFromDataset(btn.dataset);
        const tr = btn.closest('tr');
        const subrow = (tr && tr.nextElementSibling && tr.nextElementSibling.classList.contains('fc-stats-subrow'))
            ? tr.nextElementSibling
            : null;
        const sumCard = !subrow ? btn.closest('.fc-sum-card') : null;
        const sumSlot = sumCard ? sumCard.querySelector('.fc-sum-stats-slot') : null;
        const targetBox = subrow ? subrow.querySelector('.fc-stats-subcell') : sumSlot;

        if (!targetBox) {
            loadActionIntoInspector('stats', meta);
            return;
        }

        const pc0Key = btn.dataset.pc0Key || '';
        const isVisible = subrow ? (subrow.style.display !== 'none') : (targetBox.style.display !== 'none');
        const samePc0Btn = !pc0Key || (targetBox.dataset.activePc0Key === pc0Key);

        if (isVisible && !forceReload && samePc0Btn) {
            if (subrow) subrow.style.display = 'none';
            else targetBox.style.display = 'none';
            btn.classList.remove('is-active');
            return;
        }

        if (pc0Key && tr) {
            tr.querySelectorAll('[data-fc-action="stats"].is-active').forEach((b) => {
                if (b !== btn) b.classList.remove('is-active');
            });
            if (targetBox.dataset.activePc0Key !== pc0Key) {
                targetBox.dataset.loaded = '0';
                targetBox.dataset.activePc0Key = pc0Key;
            }
        }

        if (subrow) subrow.style.display = 'table-row';
        else targetBox.style.display = 'block';
        btn.classList.add('is-active');

        if (!forceReload && targetBox.dataset.loaded === '1') {
            return;
        }

        targetBox.innerHTML = '<div class="fc-loading-inline py-2"><i class="fa-solid fa-spinner fa-spin me-1 text-success"></i>Cargando ataques peligrosos y estadísticas...</div>';
        try {
            const res = await fetchMatchStatsCached(meta, forceReload);
            targetBox.dataset.loaded = '1';
            targetBox.innerHTML = renderStatsSlotHtml(res, meta, {
                showHideBtn: true,
                showDualBtn: true,
                dualAttrs: buildDualAttrString(meta),
            });
        } catch (err) {
            targetBox.dataset.loaded = '0';
            targetBox.innerHTML = `<div class="alert alert-warning py-1 px-2 my-0 small d-flex justify-content-between align-items-center">
                <span><i class="fa-solid fa-triangle-exclamation me-1"></i>${esc(err.message || 'Sin estadísticas disponibles')}</span>
                <button type="button" class="fc-pc-mini-btn" data-fc-inline-retry="1">🔄 Reintentar</button>
            </div>`;
        }
    }

    function col3CacheKey(meta) {
        return `col3:${meta.matchId || ''}|${meta.homeTeam || ''}|${meta.awayTeam || ''}|${meta.role || 'home'}`;
    }

    function movCacheKey(meta) {
        return `mov:${meta.matchId || ''}|${meta.homeTeam || ''}|${meta.awayTeam || ''}|${meta.date || ''}|${meta.ou || ''}`;
    }

    async function fetchCol3Cached(meta) {
        const t = state.data?.target || {};
        const key = col3CacheKey(meta);
        const cached = state.caches.col3.get(key);
        if (cached) return { key, res: cached };
        const res = await fetchJson('/api/precacheo_h2h_col3', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                match_id: meta.matchId || '',
                parent_match_id: t.match_id || MATCH_ID,
                row_home: meta.homeTeam || '',
                row_away: meta.awayTeam || '',
                row_date: meta.date || '',
                row_role: meta.role || 'home',
                parent_home: t.home || '',
                parent_away: t.away || '',
                parent_current_ah: t.ah || '',
            }),
        });
        state.caches.col3.set(key, res);
        return { key, res };
    }

    async function fetchMovCached(meta) {
        const t = state.data?.target || {};
        const key = movCacheKey(meta);
        const cached = state.caches.mov.get(key);
        if (cached) return cached;
        const res = await fetchJson('/api/precacheo_h2h_mov_historico', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                match_id: meta.matchId || '',
                parent_match_id: t.match_id || MATCH_ID,
                row_home: meta.homeTeam || '',
                row_away: meta.awayTeam || '',
                row_ah: meta.ah || '',
                row_ou: meta.ou || '',
                row_score: meta.score || '',
                row_date: meta.date || '',
            }),
        });
        state.caches.mov.set(key, res);
        return res;
    }

    function buildPreCacheoCol3CardHtml(resp, meta = {}, activeVariant = 'latest', cacheKey = '') {
        const rawCol3 = resp?.h2h_col3 || {};
        if (!rawCol3 || rawCol3.status !== 'found') {
            return `<div class="fc-pc-slot-head">
                <span class="fw-bold small text-muted">🟣 H2H Col3</span>
                <button type="button" class="fc-pc-hide-pill" data-fc-slot-close="col3" title="Ocultar">✕ ocultar</button>
            </div>
            <div class="text-muted py-2 text-center small">${esc(rawCol3?.resultado || `Sin H2H Col3 disponible para ${meta.homeTeam || ''} vs ${meta.awayTeam || ''}`)}</div>`;
        }

        const directMatch = rawCol3.direct_match || null;
        const inverseMatch = rawCol3.inverse_match || null;
        let col3 = rawCol3;
        if (activeVariant === 'direct' && directMatch) col3 = directMatch;
        else if (activeVariant === 'inverse' && inverseMatch) col3 = inverseMatch;

        const target = state.data?.target || {};
        const match = resp?.match || {};
        const comparison = resp?.comparison || {};
        const lastHome = comparison.last_home_match || state.data?.row0?.prev_home || {};
        const lastAway = comparison.last_away_match || state.data?.row0?.prev_away || {};
        const currentAh = parseAhNum(meta.currentAh ?? target.ah);
        const parentHome = String(meta.parentHome || match.home_name || target.home || '').trim();
        const parentAway = String(meta.parentAway || match.away_name || target.away || '').trim();
        const rowRole = String(meta.role || 'home').toLowerCase().trim();

        const wdlRank = (scoreStr, isHome) => {
            const m = String(scoreStr || '').match(/(\d+)\s*[:\-]\s*(\d+)/);
            if (!m) return null;
            const gh = Number(m[1]);
            const ga = Number(m[2]);
            const own = isHome ? gh : ga;
            const opp = isHome ? ga : gh;
            return own > opp ? 2 : (own === opp ? 1 : 0);
        };
        const homeOf = (r) => r?.home_team ?? r?.home ?? '';
        const awayOf = (r) => r?.away_team ?? r?.away ?? '';
        const scoreOf = (r) => r?.score ?? r?.score_raw ?? '';

        const favIsLocal = currentAh !== null && currentAh > 0;
        const favIsVisitor = currentAh !== null && currentAh <= 0;
        let favWdl = null;
        let mirrorName = '';
        if (favIsLocal && scoreOf(lastHome)) {
            favWdl = wdlRank(scoreOf(lastHome), sameTeam(homeOf(lastHome), parentHome));
            mirrorName = sameTeam(homeOf(lastAway), parentAway) ? awayOf(lastAway) : homeOf(lastAway);
        } else if (favIsVisitor && scoreOf(lastAway)) {
            favWdl = wdlRank(scoreOf(lastAway), sameTeam(homeOf(lastAway), parentAway));
            mirrorName = sameTeam(homeOf(lastHome), parentHome) ? awayOf(lastHome) : homeOf(lastHome);
        }

        const col3Home = String(col3.h2h_home_team_name || 'Rival A');
        const col3Away = String(col3.h2h_away_team_name || 'Rival B');
        const mirrorIsHome = sameTeam(col3Home, mirrorName);
        const mirrorIsAway = sameTeam(col3Away, mirrorName);
        let comparisonType = col3.condition;
        if (!comparisonType) {
            comparisonType = mirrorIsHome ? 'directa' : (mirrorIsAway ? 'inversa' : '');
            if (favIsVisitor && comparisonType) {
                comparisonType = comparisonType === 'directa' ? 'inversa' : 'directa';
            }
        }

        const score = `${col3.goles_home ?? '?'}:${col3.goles_away ?? '?'}`;
        const mirrorWdl = mirrorIsHome ? wdlRank(score, true) : (mirrorIsAway ? wdlRank(score, false) : null);
        let performance = 'IGUALA';
        let statusClass = 'is-equal';
        if (favWdl !== null && mirrorWdl !== null) {
            if (favWdl > mirrorWdl) { performance = 'MEJORA'; statusClass = 'is-better'; }
            else if (favWdl < mirrorWdl) { performance = 'EMPEORA'; statusClass = 'is-worse'; }
        }

        const col3Ah = parseAhNum(col3.handicap);
        let cover = '';
        if (col3Ah !== null && col3.goles_home != null && col3.goles_away != null) {
            const gh = Number(col3.goles_home);
            const ga = Number(col3.goles_away);
            if (Number.isFinite(gh) && Number.isFinite(ga)) {
                const margin = col3Ah < 0 ? ga - gh : gh - ga;
                const pressure = Math.abs(col3Ah);
                cover = margin > pressure ? 'CUBIERTO' : (margin < pressure ? 'NO_CUBIERTO' : 'PUSH');
            }
        }

        const normAbsAh = (val) => {
            const a = Math.abs(val);
            const d = a % 1;
            const n = (d >= 0.2 && d <= 0.8) ? Math.floor(a) + 0.5 : Math.round(a);
            return val >= 0 ? n : -n;
        };
        let movement = '';
        if (currentAh !== null && col3Ah !== null) {
            const diff = Math.abs(normAbsAh(currentAh)) - Math.abs(normAbsAh(col3Ah));
            movement = Math.abs(diff) < 0.01 ? 'IGUAL' : (diff > 0 ? 'SUBE' : 'BAJA');
        }

        const typeHtml = comparisonType
            ? `<span class="pre-col3-badge ${comparisonType === 'directa' ? 'is-direct' : 'is-inverse'}">${comparisonType === 'directa' ? 'Directa' : 'Inversa'}</span>`
            : '';
        const coverHtml = cover === 'CUBIERTO'
            ? '<span class="pre-col3-tag is-cover">✓ Cubrió</span>'
            : (cover === 'NO_CUBIERTO' ? '<span class="pre-col3-tag is-fail">✕ No Cubrió</span>'
            : (cover === 'PUSH' ? '<span class="pre-col3-tag is-push">Push</span>' : ''));
        const movementHtml = movement === 'SUBE'
            ? '<span class="pre-col3-tag is-up">↑ Sube</span>'
            : (movement === 'BAJA' ? '<span class="pre-col3-tag is-down">↓ Baja</span>'
            : (movement === 'IGUAL' ? '<span class="pre-col3-tag is-same">= Igual</span>' : ''));

        const subtleTagText = performance === 'MEJORA' ? 'Mejor vs rival' : (performance === 'EMPEORA' ? 'Peor vs rival' : 'Igual vs rival');
        const subtleTagClass = statusClass === 'is-better' ? 'is-cover' : (statusClass === 'is-worse' ? 'is-fail' : 'is-same');
        const rowSubject = rowRole === 'home' ? (parentHome || 'Local') : (parentAway || 'Visitante');
        const otherSubject = rowRole === 'home' ? (parentAway || 'Visitante') : (parentHome || 'Local');
        const rowRivalName = sameTeam(meta.homeTeam, rowSubject)
            ? (meta.awayTeam || '')
            : (sameTeam(meta.awayTeam, rowSubject) ? (meta.homeTeam || '') : (rowRole === 'home' ? meta.awayTeam : meta.homeTeam));
        const isHomeRowRival = sameTeam(col3Home, rowRivalName);
        const isAwayRowRival = sameTeam(col3Away, rowRivalName);

        const badgeMeta = (isRowRiv) => isRowRiv
            ? { color: '#6d28d9', bg: '#ede9fe', border: '#c4b5fd', text: `Rival de ${rowSubject}`, icon: '🟣' }
            : { color: '#b45309', bg: '#fef3c7', border: '#fde68a', text: `Rival de ${otherSubject}`, icon: '🟠' };

        const hMeta = badgeMeta(isHomeRowRival || (!isAwayRowRival && mirrorIsAway));
        const aMeta = badgeMeta(isAwayRowRival || (!isHomeRowRival && mirrorIsHome));

        let variantBarHtml = '';
        const makeVarBtn = (variantKey, active, label, activeColor) => `<button type="button"
            data-fc-col3-variant="${variantKey}"
            data-cache-key="${esc(cacheKey)}"
            data-row-role="${esc(rowRole)}"
            data-row-home="${esc(meta.homeTeam || '')}"
            data-row-away="${esc(meta.awayTeam || '')}"
            style="flex:1; border:none; border-radius:4px; padding:2px 5px; cursor:pointer; background:${active ? '#ffffff' : 'transparent'}; color:${active ? activeColor : '#64748b'}; font-weight:${active ? '900' : '700'}; box-shadow:${active ? '0 1px 2px rgba(0,0,0,0.08)' : 'none'}; font-size:0.64rem;">${label}</button>`;

        if (rawCol3.condition === 'inversa' && directMatch) {
            const isDir = activeVariant === 'direct';
            variantBarHtml = `<div style="display:flex; gap:4px; margin-bottom:5px; background:#f1f5f9; border:1px solid #cbd5e1; padding:2px; border-radius:5px;">
                ${makeVarBtn('latest', !isDir, `⚡ Inversa (${esc(rawCol3.date || 'Rec.')})`, '#dc2626')}
                ${makeVarBtn('direct', isDir, `🎯 Directa (${esc(directMatch.date || 'Cond.')})`, '#16a34a')}
            </div>`;
        } else if (rawCol3.condition === 'directa' && inverseMatch) {
            const isInv = activeVariant === 'inverse';
            variantBarHtml = `<div style="display:flex; gap:4px; margin-bottom:5px; background:#f1f5f9; border:1px solid #cbd5e1; padding:2px; border-radius:5px;">
                ${makeVarBtn('latest', !isInv, `🎯 Directa (${esc(rawCol3.date || 'Rec.')})`, '#16a34a')}
                ${makeVarBtn('inverse', isInv, `⚡ Inversa (${esc(inverseMatch.date || 'Inv.')})`, '#dc2626')}
            </div>`;
        } else if (directMatch) {
            const isDir = activeVariant === 'direct';
            variantBarHtml = `<div style="display:flex; gap:4px; margin-bottom:5px; background:#f1f5f9; border:1px solid #cbd5e1; padding:2px; border-radius:5px;">
                ${makeVarBtn('latest', !isDir, `⚡ Inversa (${esc(rawCol3.date || 'Rec.')})`, '#dc2626')}
                ${makeVarBtn('direct', isDir, `🎯 Directa (${esc(directMatch.date || 'Cond.')})`, '#16a34a')}
            </div>`;
        }

        const ouVal = col3.ou || col3.ouLine || col3.ou_line || col3.over_under_line_raw || '';
        const col3Mid = String(col3.match_id || col3.matchIndex || '').replace(/\D/g, '');
        const preInlineStats = Array.isArray(col3.stats_rows) && col3.stats_rows.length
            ? buildPreCacheoStatsCardHtml({
                statsList: col3.stats_rows,
                homeTeam: col3Home,
                awayTeam: col3Away,
                date: col3.date || '',
                score,
                ah: col3.handicap ?? '',
                ou: ouVal,
                leagueId: col3.league_id || '',
            })
            : '';

        return `<div class="fc-pc-slot-head">
                <div class="d-flex align-items-center gap-1 flex-wrap">
                    <span class="pre-col3-status ${statusClass}">${performance}</span>
                    <span class="pre-col3-tag ${subtleTagClass}">${subtleTagText}</span>
                    ${typeHtml}
                </div>
                <button type="button" class="fc-pc-hide-pill" data-fc-slot-close="col3" title="Ocultar">✕ ocultar</button>
            </div>
            ${variantBarHtml}
            <div style="font-size:0.68rem; color:#64748b; font-weight:700; margin-bottom:3px;">📅 ${esc(col3.date || 'Fecha N/D')}</div>
            <div class="fc-pc-col3-matchbox">
                <div style="flex:1 1 95px; min-width:85px;">
                    <div style="font-size:0.74rem; font-weight:800; color:${hMeta.color};">${hMeta.icon} ${esc(col3Home)}</div>
                    <span style="display:inline-block; font-size:0.56rem; font-weight:800; background:${hMeta.bg}; color:${hMeta.color}; border:1px solid ${hMeta.border}; padding:0 4px; border-radius:3px;">${esc(hMeta.text)}</span>
                </div>
                <div class="fc-pc-center-boxes">
                    <div class="fc-pc-box is-ft"><span class="fc-pc-box-val">${esc(score)}</span><span class="fc-pc-box-lbl">FT</span></div>
                    <div class="fc-pc-box is-ah"><span class="fc-pc-box-lbl">AH</span><span class="fc-pc-box-val">${esc(col3.handicap ?? '-')}</span></div>
                    ${ouVal ? `<div class="fc-pc-box is-ou"><span class="fc-pc-box-lbl">O/U</span><span class="fc-pc-box-val">${esc(ouVal)}</span></div>` : ''}
                </div>
                <div style="flex:1 1 95px; min-width:85px; text-align:right;">
                    <div style="font-size:0.74rem; font-weight:800; color:${aMeta.color};">${esc(col3Away)} ${aMeta.icon}</div>
                    <span style="display:inline-block; font-size:0.56rem; font-weight:800; background:${aMeta.bg}; color:${aMeta.color}; border:1px solid ${aMeta.border}; padding:0 4px; border-radius:3px;">${esc(aMeta.text)}</span>
                </div>
            </div>
            <div class="d-flex flex-wrap gap-1 mb-1">${coverHtml}${movementHtml}</div>
            ${preInlineStats || `<button type="button" class="fc-pc-nested-stats-btn" data-fc-nested-stats="1"
                data-mid="${esc(col3Mid)}" data-home="${esc(col3Home)}" data-away="${esc(col3Away)}"
                data-date="${esc(col3.date || '')}" data-score="${esc(score)}" data-ah="${esc(col3.handicap ?? '')}"
                data-ou="${esc(ouVal)}" data-league="${esc(col3.league_id || '')}">📊 Estadísticas</button>
            <div class="fc-pc-nested-stats-box" style="display:none;"></div>`}`;
    }

    function buildPreCacheoMovCardHtml(resp, meta = {}) {
        const stadium = resp?.stadium || null;
        const general = resp?.general || null;
        const rowAhNum = parseAhNum(meta.ah ?? state.data?.target?.ah);

        const formatMovTag = (mov, prevAh, isCov, isFail) => {
            let m = String(mov || '').toUpperCase();
            if (!m && rowAhNum !== null && parseAhNum(prevAh) !== null) {
                const diff = Math.abs(rowAhNum) - Math.abs(parseAhNum(prevAh));
                m = Math.abs(diff) < 0.01 ? 'IGUAL' : (diff > 0 ? 'SUBE' : 'BAJA');
            }
            if (m.includes('SUBE')) return `<span class="pre-col3-tag is-up">↑ Sube HA${isCov ? ' · Cubre' : (isFail ? ' · No supera' : '')}</span>`;
            if (m.includes('BAJA')) return `<span class="pre-col3-tag is-down">↓ Baja HA${isCov ? ' · Mejora' : (isFail ? ' · Empeora' : '')}</span>`;
            if (m.includes('IGUAL') || m.includes('REPITE')) return `<span class="pre-col3-tag is-same">= Repite HA${isCov ? ' · Cubre' : (isFail ? ' · No supera' : '')}</span>`;
            return '';
        };

        const renderBox = (isStadium, item) => {
            if (!item) return '';
            const ahStr = (item.ah !== null && item.ah !== undefined && item.ah !== '') ? item.ah : '-';
            const scoreStr = item.score ?? '-';
            const isCov = item.cover === true || item.cover === 'CUBIERTO' || item.cover === 'WIN';
            const isFail = item.cover === false || item.cover === 'NO_CUBIERTO' || item.cover === 'NO_WIN';
            const isPush = item.cover === 'PUSH';
            const evalText = isCov ? 'Cubre' : (isFail ? 'No cubre' : (isPush ? 'Push' : (isStadium ? 'Estadio' : 'Diferente')));
            const evalCls = isCov ? 'is-cover' : (isFail ? 'is-fail' : 'is-same');
            const movTag = formatMovTag(item.movement, ahStr, isCov, isFail);
            const ouStr = item.ou_movement || item.ou || '';

            return `<div class="fc-pc-mov-box ${isStadium ? 'is-stadium' : 'is-general'}">
                <div class="d-flex justify-content-between align-items-center mb-1">
                    <span style="font-weight:900; font-size:0.7rem; color:${isStadium ? '#854d0e' : '#0369a1'};">${isStadium ? '🏟️ MISMO ESTADIO' : '🔄 ESTADIO DIFERENTE'}</span>
                    <span class="pre-col3-tag ${evalCls}">${evalText}</span>
                </div>
                <div style="font-size:0.65rem; color:#64748b; font-weight:700; margin-bottom:2px;">📅 ${esc(item.date || 'Fecha N/D')}</div>
                <div class="d-flex justify-content-between align-items-center gap-2 mb-1">
                    <span class="fw-bold small">${esc(item.home_team || meta.homeTeam || '-')} vs ${esc(item.away_team || meta.awayTeam || '-')}</span>
                    <span class="badge bg-dark">${esc(scoreStr)}</span>
                </div>
                <div class="d-flex flex-wrap align-items-center gap-1">
                    <span class="badge bg-light text-dark border">AH ${esc(ahStr)}</span>
                    ${movTag}
                    ${ouStr ? `<span class="fc-ou-pill is-${esc(item.ou_res || 'SIN_DATO')}">O/U ${esc(ouStr)}</span>` : ''}
                </div>
            </div>`;
        };

        const hist = Array.isArray(resp?.history) ? resp.history : [];
        const histHtml = hist.length
            ? `<div class="fc-mov-history-mini">
                <div class="fw-bold small text-muted mb-1">Histórico año a año (${hist.length}):</div>
                ${hist.map((h) => `<div class="fc-mov-mini-row">
                    <span>
                        ${h.year ? `<span class="fc-year-badge me-1">${esc(h.year)}</span>` : ''}
                        <span class="fc-stadium-pill ${h.same_stadium ? 'is-same' : 'is-inv'}">${h.same_stadium ? 'Est.' : 'Inv.'}</span>
                        <b class="ms-1">${esc(h.score || '-')}</b>
                    </span>
                    <span class="d-flex align-items-center gap-1">
                        <span>AH ${esc(h.ah || '-')}</span>
                        ${h.delta_ah != null ? formatMovBadge(`${h.delta_ah > 0 ? '+' : ''}${formatNumClean(h.delta_ah)}`, h.delta_ah) : ''}
                        ${h.ou && h.ou !== '-' ? `<span class="fc-ou-pill is-SIN_DATO">O/U ${esc(h.ou)}</span>` : ''}
                    </span>
                </div>`).join('')}
            </div>`
            : '';

        const bodyHtml = renderBox(true, stadium) + renderBox(false, general) + histHtml;
        return `<div class="fc-pc-slot-head">
            <span class="fw-bold small text-primary">⇄ Movimiento Histórico</span>
            <button type="button" class="fc-pc-hide-pill" data-fc-slot-close="mov" title="Ocultar">✕ ocultar</button>
        </div>${bodyHtml || '<div class="text-muted py-2 text-center small">Sin histórico H2H previo para este cruce.</div>'}`;
    }

    function buildCustomPairCardHtml(col3, rivalAName, rivalBName, parentHome, parentAway) {
        if (!col3 || col3.status !== 'found') {
            return `<div style="background:#fff; border:1px solid #cbd5e1; border-radius:6px; padding:10px; text-align:center;">
                <div style="font-size:0.74rem; font-weight:800; color:#64748b; margin-bottom:2px;">
                    <span style="color:#2563eb;">🔵 ${esc(rivalAName)}</span> vs <span style="color:#d97706;">🟠 ${esc(rivalBName)}</span>
                </div>
                <div style="font-size:0.68rem; color:#94a3b8;">Sin H2H directo encontrado entre estos dos equipos.</div>
            </div>`;
        }

        const score = `${col3.goles_home ?? '?'}:${col3.goles_away ?? '?'}`;
        const col3Home = String(col3.h2h_home_team_name || rivalAName);
        const col3Away = String(col3.h2h_away_team_name || rivalBName);
        const isHomeRivA = sameTeam(col3Home, rivalAName);

        const resolveSideMeta = (teamName, preferA) => {
            if (sameTeam(teamName, parentHome)) return { color: '#2563eb', badge: 'Equipo Actual Local', bg: '#eff6ff', border: '#bfdbfe', icon: '⭐' };
            if (sameTeam(teamName, parentAway)) return { color: '#dc2626', badge: 'Equipo Actual Visitante', bg: '#fef2f2', border: '#fecaca', icon: '⭐' };
            if (preferA) return { color: '#6d28d9', badge: `Rival de ${parentHome || 'Local'}`, bg: '#ede9fe', border: '#c4b5fd', icon: '🟣' };
            return { color: '#b45309', badge: `Rival de ${parentAway || 'Visitante'}`, bg: '#fef3c7', border: '#fde68a', icon: '🟠' };
        };

        const hMeta = resolveSideMeta(col3Home, isHomeRivA);
        const aMeta = resolveSideMeta(col3Away, !isHomeRivA);
        const midClean = String(col3.match_id || col3.matchIndex || '').replace(/\D/g, '');
        const ouVal = col3.over_under_line_raw || col3.ou_line || col3.ou || col3.goals_line || col3.ouLine || '';
        const preStats = Array.isArray(col3.stats_rows) && col3.stats_rows.length
            ? buildPreCacheoStatsCardHtml({
                statsList: col3.stats_rows,
                homeTeam: col3Home,
                awayTeam: col3Away,
                date: col3.date || '',
                score,
                ah: col3.handicap ?? col3.ah ?? '',
                ou: ouVal,
                leagueId: col3.league_id || '',
            })
            : '';

        return `<div style="background:#ffffff; border:1px solid #3b82f6; border-radius:6px; padding:7px 9px; box-shadow:0 1px 3px rgba(59,130,246,0.08);">
            <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:4px;">
                <span style="font-size:0.65rem; font-weight:900; color:#1d4ed8; background:#eff6ff; border:1px solid #bfdbfe; padding:1px 6px; border-radius:3px;">⚔️ H2H DIRECTO</span>
                <span style="font-size:0.64rem; color:#64748b; font-weight:700;">📅 ${esc(col3.date || 'Fecha N/D')}</span>
            </div>
            <div class="fc-pc-col3-matchbox">
                <div style="flex:1 1 110px; min-width:90px;">
                    <div style="font-size:0.75rem; font-weight:900; color:${hMeta.color};">${hMeta.icon} ${esc(col3Home)}</div>
                    <span style="display:inline-block; font-size:0.56rem; font-weight:800; background:${hMeta.bg}; color:${hMeta.color}; border:1px solid ${hMeta.border}; padding:0 4px; border-radius:3px;">${esc(hMeta.badge)}</span>
                </div>
                <div class="fc-pc-center-boxes">
                    <div class="fc-pc-box is-ft"><span class="fc-pc-box-val">${esc(score)}</span><span class="fc-pc-box-lbl">FT</span></div>
                    <div class="fc-pc-box is-ah"><span class="fc-pc-box-lbl">AH</span><span class="fc-pc-box-val">${esc(col3.handicap ?? '-')}</span></div>
                    ${ouVal ? `<div class="fc-pc-box is-ou"><span class="fc-pc-box-lbl">O/U</span><span class="fc-pc-box-val">${esc(ouVal)}</span></div>` : ''}
                </div>
                <div style="flex:1 1 110px; min-width:90px; text-align:right;">
                    <div style="font-size:0.75rem; font-weight:900; color:${aMeta.color};">${esc(col3Away)} ${aMeta.icon}</div>
                    <span style="display:inline-block; font-size:0.56rem; font-weight:800; background:${aMeta.bg}; color:${aMeta.color}; border:1px solid ${aMeta.border}; padding:0 4px; border-radius:3px;">${esc(aMeta.badge)}</span>
                </div>
            </div>
            ${preStats || `<button type="button" class="fc-pc-nested-stats-btn" data-fc-nested-stats="1"
                data-mid="${esc(midClean)}" data-home="${esc(col3Home)}" data-away="${esc(col3Away)}"
                data-date="${esc(col3.date || '')}" data-score="${esc(score)}" data-ah="${esc(col3.handicap ?? col3.ah ?? '')}"
                data-ou="${esc(ouVal)}" data-league="${esc(col3.league_id || '')}">📊 Stats</button>
            <div class="fc-pc-nested-stats-box" style="display:none;"></div>`}
        </div>`;
    }

    function renderCol3SlotHtml(resp, meta) {
        const h = resp.h2h_col3 || {};
        if (h.status !== 'found') {
            return `<div class="text-muted py-2">${esc(h.resultado || `Sin H2H Col3 para ${meta.homeTeam} vs ${meta.awayTeam}`)}</div>`;
        }
        const statsPreview = Array.isArray(h.stats_rows) && h.stats_rows.length
            ? `<div class="mt-2 pt-2 border-top">${renderStatsSlotHtml({ stats: h.stats_rows, ah_line: h.handicap }, {
                homeTeam: h.h2h_home_team_name,
                awayTeam: h.h2h_away_team_name,
                score: `${h.goles_home}:${h.goles_away}`,
                date: h.date,
                ah: h.handicap,
            })}</div>`
            : '';

        return `<div class="d-flex justify-content-between align-items-center mb-2 pb-1 border-bottom">
            <div>
                <div class="fw-bold">${esc(h.h2h_home_team_name)} <span class="badge bg-dark">${esc(h.goles_home)}:${esc(h.goles_away)}</span> ${esc(h.h2h_away_team_name)}</div>
                <div class="fc-row0-sub">${esc(h.date || '-')} · AH ${esc(h.handicap || '-')} · Fuente: ${esc(h.source || 'NowGoal')}</div>
            </div>
            <span class="badge bg-purple text-white" style="background:#6d28d9;">COL3</span>
        </div>${statsPreview}`;
    }

    function renderMovSlotHtml(resp, meta) {
        const parts = [];
        ['stadium', 'general'].forEach((k) => {
            const node = resp[k];
            if (!node) return;
            const title = k === 'stadium' ? 'H2H Mismo Estadio' : 'H2H General';
            const movBadge = (node.movement || node.delta_ah != null)
                ? formatMovBadge(node.movement || node.ah || '-', node.delta_ah, node.movement_dir)
                : `<span class="fw-bold">${esc(node.ah || '-')}</span>`;
            const ouMovBadge = node.ou_movement
                ? formatMovBadge(`O/U ${node.ou_movement}`, node.delta_ou, node.ou_dir)
                : (node.ou ? `<span class="fc-ou-pill is-SIN_DATO">O/U ${esc(node.ou)}</span>` : '');
            const covCls = coverCssClass(node.cover === true ? 'COVER' : (node.cover === false ? 'NO_COVER' : String(node.cover || 'SIN_DATO')));
            parts.push(`<div class="fc-mov-card-block">
                <div class="d-flex justify-content-between align-items-center fw-bold small mb-1">
                    <span>${title}${node.same_stadium === false ? ' <span class="fc-stadium-pill is-inv">Invertido</span>' : ''}</span>
                    <span>${esc(node.date || '-')}</span>
                </div>
                <div class="d-flex justify-content-between align-items-center mb-1">
                    <span>${esc(node.home_team || meta.homeTeam)} vs ${esc(node.away_team || meta.awayTeam)}</span>
                    <span class="badge bg-primary">${esc(node.score || '-')}</span>
                </div>
                <div class="d-flex flex-wrap align-items-center gap-1">
                    ${movBadge}
                    ${node.cover != null ? `<span class="fc-cover-badge ${covCls}">Cov: ${esc(String(node.cover))}</span>` : ''}
                    ${ouMovBadge}
                </div>
            </div>`);
        });

        const hist = Array.isArray(resp.history) ? resp.history : [];
        if (hist.length) {
            parts.push(`<div class="fc-mov-history-mini">
                <div class="fw-bold small text-muted mb-1">Historial H2H año a año (${hist.length}):</div>
                ${hist.map((h) => `<div class="fc-mov-mini-row">
                    <span>
                        ${h.year ? `<span class="fc-year-badge me-1">${esc(h.year)}</span>` : ''}
                        <span class="fc-stadium-pill ${h.same_stadium ? 'is-same' : 'is-inv'}">${h.same_stadium ? 'Est.' : 'Inv.'}</span>
                        <b class="ms-1">${esc(h.score || '-')}</b>
                    </span>
                    <span class="d-flex align-items-center gap-1">
                        <span>AH ${esc(h.ah || '-')}</span>
                        ${h.delta_ah != null ? formatMovBadge(`${h.delta_ah > 0 ? '+' : ''}${formatNumClean(h.delta_ah)}`, h.delta_ah) : ''}
                        ${h.ou && h.ou !== '-' ? `<span class="fc-ou-pill is-SIN_DATO">O/U ${esc(h.ou)}</span>` : ''}
                    </span>
                </div>`).join('')}
            </div>`);
        }

        return parts.length
            ? `<div class="fc-mov-slot-box">${parts.join('')}</div>`
            : '<div class="text-muted py-2">Sin histórico directo previo para este cruce.</div>';
    }

    function updateInspectorDockUi() {
        const dock = $('fc-inspector-dock');
        if (dock) {
            dock.classList.remove('is-collapsed');
            dock.classList.toggle('is-empty', !state.inspectorSlots.A && !state.inspectorSlots.B);
        }
        ['A', 'B'].forEach((sKey) => {
            const slotObj = state.inspectorSlots[sKey];
            const labelEl = $(`fc-slot-${sKey.toLowerCase()}-label`);
            const contentEl = $(`fc-slot-${sKey.toLowerCase()}-content`);
            if (!labelEl || !contentEl) return;
            if (!slotObj) {
                labelEl.textContent = 'Vacío';
                contentEl.innerHTML = `<div class="fc-slot-empty">${sKey === 'A' ? 'Selecciona Stats, Col3 o Mov de cualquier partido.' : 'Carga una segunda ficha para comparar estadísticas lado a lado.'}</div>`;
                return;
            }
            labelEl.textContent = slotObj.title || '';
            contentEl.innerHTML = slotObj.html || '';
        });
    }

    async function loadActionIntoInspector(action, meta, explicitSlot) {
        const slotKey = explicitSlot || resolveInspectorSlot(meta.preferredSlot);
        const t = state.data?.target || {};
        state.inspectorSlots[slotKey] = {
            title: `${action.toUpperCase()} · ${meta.homeTeam} vs ${meta.awayTeam}`,
            meta,
            html: '<div class="fc-loading-inline"><i class="fa-solid fa-spinner fa-spin me-2"></i>Cargando ficha...</div>',
        };
        updateInspectorDockUi();
        $('fc-inspector-dock')?.scrollIntoView({ behavior: 'smooth', block: 'nearest' });

        try {
            let html = '';
            if (action === 'stats') {
                const res = await fetchMatchStatsCached(meta, false);
                html = renderStatsSlotHtml(res, meta);
            } else if (action === 'col3') {
                const cKey = `col3:${meta.matchId}|${meta.homeTeam}|${meta.awayTeam}|${meta.role}`;
                let res = state.caches.col3.get(cKey);
                if (!res) {
                    res = await fetchJson('/api/precacheo_h2h_col3', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({
                            match_id: meta.matchId,
                            parent_match_id: t.match_id || MATCH_ID,
                            row_home: meta.homeTeam,
                            row_away: meta.awayTeam,
                            row_date: meta.date,
                            row_role: meta.role || 'home',
                            parent_home: t.home,
                            parent_away: t.away,
                            parent_current_ah: t.ah,
                        }),
                    });
                    state.caches.col3.set(cKey, res);
                }
                html = renderCol3SlotHtml(res, meta);
            } else if (action === 'mov') {
                const cKey = `mov:${meta.matchId}|${meta.homeTeam}|${meta.awayTeam}|${meta.date}|${meta.ou || ''}`;
                let res = state.caches.mov.get(cKey);
                if (!res) {
                    res = await fetchJson('/api/precacheo_h2h_mov_historico', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({
                            match_id: meta.matchId,
                            parent_match_id: t.match_id || MATCH_ID,
                            row_home: meta.homeTeam,
                            row_away: meta.awayTeam,
                            row_ah: meta.ah,
                            row_ou: meta.ou,
                            row_score: meta.score,
                            row_date: meta.date,
                        }),
                    });
                    state.caches.mov.set(cKey, res);
                }
                html = renderMovSlotHtml(res, meta);
            }
            state.inspectorSlots[slotKey] = {
                title: `${action.toUpperCase()} · ${meta.homeTeam} vs ${meta.awayTeam}`,
                meta,
                html,
            };
        } catch (err) {
            state.inspectorSlots[slotKey] = {
                title: `Error · ${meta.homeTeam} vs ${meta.awayTeam}`,
                meta,
                html: `<div class="alert alert-danger m-0 p-2 small">${esc(err.message || 'Error al cargar la ficha')}</div>`,
            };
        }
        updateInspectorDockUi();
    }

    function syncPreCacheoDetailRow(detailRow) {
        if (!detailRow) return;
        const statsSlot = detailRow.querySelector('.match-stats-slot');
        const col3Slot = detailRow.querySelector('.col3-slot');
        const movSlot = detailRow.querySelector('.mov-slot');
        const sOpen = Boolean(statsSlot && statsSlot.style.display !== 'none');
        const cOpen = Boolean(col3Slot && col3Slot.style.display !== 'none');
        const mOpen = Boolean(movSlot && movSlot.style.display !== 'none');
        const anyOpen = sOpen || cOpen || mOpen;
        const allOpen = sOpen && cOpen && mOpen;

        detailRow.style.display = anyOpen ? 'table-row' : 'none';
        const mainRow = detailRow.previousElementSibling;
        if (mainRow) {
            mainRow.querySelectorAll('[data-fc-row-action="stats"]').forEach((b) => b.classList.toggle('is-active', sOpen));
            mainRow.querySelector('[data-fc-row-action="col3"]')?.classList.toggle('is-active', cOpen);
            mainRow.querySelector('[data-fc-row-action="mov"]')?.classList.toggle('is-active', mOpen);
            mainRow.querySelector('[data-fc-row-action="both"]')?.classList.toggle('is-active', allOpen);
        }
    }

    async function loadSinglePreCacheoSlot(slotType, slotEl, meta, forceOpen = false) {
        if (!slotEl) return;
        const isOpen = slotEl.style.display !== 'none';
        if (isOpen && !forceOpen) {
            slotEl.style.display = 'none';
            return;
        }
        slotEl.style.display = 'block';
        if (slotEl.dataset.loaded === '1') return;

        if (slotType === 'stats') {
            slotEl.innerHTML = '<div class="fc-loading-inline py-2"><i class="fa-solid fa-spinner fa-spin me-1 text-success"></i>Cargando ataques peligrosos y estadísticas...</div>';
            try {
                const res = await fetchMatchStatsCached(meta, false);
                slotEl.dataset.loaded = '1';
                slotEl.innerHTML = renderStatsSlotHtml(res, meta, {
                    showHideBtn: true,
                    showDualBtn: false,
                });
            } catch (err) {
                slotEl.dataset.loaded = '0';
                slotEl.innerHTML = `<div class="alert alert-warning py-1 px-2 m-0 small">${esc(err.message || 'Sin estadísticas')}</div>`;
            }
        } else if (slotType === 'col3') {
            slotEl.innerHTML = '<div class="fc-loading-inline py-2"><i class="fa-solid fa-spinner fa-spin me-1 text-primary"></i>Cargando H2H Col3...</div>';
            try {
                const { key, res } = await fetchCol3Cached(meta);
                slotEl.dataset.loaded = '1';
                slotEl.innerHTML = buildPreCacheoCol3CardHtml(res, meta, 'latest', key);
            } catch (err) {
                slotEl.dataset.loaded = '0';
                slotEl.innerHTML = `<div class="alert alert-warning py-1 px-2 m-0 small">${esc(err.message || 'Error H2H Col3')}</div>`;
            }
        } else if (slotType === 'mov') {
            slotEl.innerHTML = '<div class="fc-loading-inline py-2"><i class="fa-solid fa-spinner fa-spin me-1 text-info"></i>Cargando Mov. Histórico...</div>';
            try {
                const res = await fetchMovCached(meta);
                slotEl.dataset.loaded = '1';
                slotEl.innerHTML = buildPreCacheoMovCardHtml(res, meta);
            } catch (err) {
                slotEl.dataset.loaded = '0';
                slotEl.innerHTML = `<div class="alert alert-warning py-1 px-2 m-0 small">${esc(err.message || 'Error Mov. Histórico')}</div>`;
            }
        }
    }

    async function handlePreCacheoRowAction(btn, actionType) {
        if (!btn) return;
        const mainRow = btn.closest('tr');
        const detailRow = mainRow?.nextElementSibling;
        if (!detailRow || !detailRow.classList.contains('fc-pc-detail-row')) return;
        const meta = metaFromDataset(btn.dataset);
        const statsSlot = detailRow.querySelector('.match-stats-slot');
        const col3Slot = detailRow.querySelector('.col3-slot');
        const movSlot = detailRow.querySelector('.mov-slot');

        if (actionType === 'both') {
            const allVisible = [statsSlot, col3Slot, movSlot].every((s) => s && s.style.display !== 'none');
            if (allVisible) {
                if (statsSlot) statsSlot.style.display = 'none';
                if (col3Slot) col3Slot.style.display = 'none';
                if (movSlot) movSlot.style.display = 'none';
                syncPreCacheoDetailRow(detailRow);
                return;
            }
            detailRow.style.display = 'table-row';
            await Promise.all([
                loadSinglePreCacheoSlot('stats', statsSlot, meta, true),
                loadSinglePreCacheoSlot('col3', col3Slot, meta, true),
                loadSinglePreCacheoSlot('mov', movSlot, meta, true),
            ]);
            syncPreCacheoDetailRow(detailRow);
            return;
        }

        const slotMap = { stats: statsSlot, col3: col3Slot, mov: movSlot };
        const targetSlot = slotMap[actionType];
        if (!targetSlot) return;
        if (targetSlot.style.display === 'none') detailRow.style.display = 'table-row';
        await loadSinglePreCacheoSlot(actionType, targetSlot, meta, false);
        syncPreCacheoDetailRow(detailRow);
    }

    async function handlePreCacheoBulkAction(btn, mode) {
        if (!btn) return;
        const panel = btn.closest('.fc-pc-team');
        if (!panel) return;
        const rows = Array.from(panel.querySelectorAll('tbody tr.fc-pc-row'));
        if (!rows.length) return;

        const selector = mode === 'stats' ? '[data-fc-row-action="stats"].fc-pc-stats-btn'
            : (mode === 'col3' ? '[data-fc-row-action="col3"]'
            : (mode === 'mov' ? '[data-fc-row-action="mov"]' : '[data-fc-row-action="both"]'));

        const btns = rows.map((tr) => tr.querySelector(selector)).filter(Boolean);
        const anyClosed = btns.some((b) => !b.classList.contains('is-active'));

        btn.disabled = true;
        btn.classList.toggle('is-active', anyClosed);
        try {
            const chunkSize = 4;
            for (let i = 0; i < rows.length; i += chunkSize) {
                const slice = rows.slice(i, i + chunkSize);
                await Promise.all(slice.map(async (tr) => {
                    const rowBtn = tr.querySelector(selector);
                    if (!rowBtn) return;
                    const isAlready = rowBtn.classList.contains('is-active');
                    if (anyClosed && !isAlready) {
                        await handlePreCacheoRowAction(rowBtn, mode === 'all' ? 'both' : mode);
                    } else if (!anyClosed && isAlready) {
                        await handlePreCacheoRowAction(rowBtn, mode === 'all' ? 'both' : mode);
                    }
                }));
            }
        } finally {
            btn.disabled = false;
        }
    }

    async function toggleNestedCardStats(btn) {
        if (!btn) return;
        const box = btn.nextElementSibling;
        if (!box || !box.classList.contains('fc-pc-nested-stats-box')) return;
        if (box.style.display !== 'none') {
            box.style.display = 'none';
            btn.classList.remove('is-active');
            return;
        }
        box.style.display = 'block';
        btn.classList.add('is-active');
        if (box.dataset.loaded === '1') return;

        const meta = metaFromDataset(btn.dataset);
        box.innerHTML = '<div class="fc-loading-inline py-2"><i class="fa-solid fa-spinner fa-spin me-1 text-success"></i>Cargando Ataques Peligrosos...</div>';
        try {
            const res = await fetchMatchStatsCached(meta, false);
            box.dataset.loaded = '1';
            box.innerHTML = renderStatsSlotHtml(res, meta, { showHideBtn: false, showDualBtn: false });
        } catch (err) {
            box.dataset.loaded = '0';
            box.innerHTML = `<div class="text-danger small text-center py-1">${esc(err.message || 'Sin stats')}</div>`;
        }
    }

    async function loadInlineCrStatsSlot(slotEl, forceRetry = false) {
        if (!slotEl) return;
        const meta = metaFromDataset(slotEl.dataset);
        const teamLabel = slotEl.dataset.teamLabel || 'Equipo';
        const sideHeader = `<div class="fc-cr-slot-head"><span>${esc(teamLabel)}</span><span class="text-muted">${esc(meta.date || '')}</span></div>`;

        if (!meta.matchId) {
            slotEl.dataset.loaded = '1';
            slotEl.innerHTML = `${sideHeader}<div class="text-center py-2 text-muted bg-white rounded border" style="font-size:.66rem;">Sin partido/stats disponibles</div>`;
            return;
        }
        if (!forceRetry && slotEl.dataset.loaded === '1') return;

        slotEl.innerHTML = `${sideHeader}<div class="text-center py-2 text-muted small bg-white rounded border" style="font-size:.66rem;"><i class="fa-solid fa-spinner fa-spin me-1 text-primary"></i>Cargando estadísticas...</div>`;
        try {
            const res = await fetchMatchStatsCached(meta, forceRetry);
            slotEl.dataset.loaded = '1';
            slotEl.innerHTML = `${sideHeader}${renderStatsSlotHtml(res, meta, { showHideBtn: false, showDualBtn: false })}`;
        } catch (err) {
            slotEl.dataset.loaded = '0';
            slotEl.innerHTML = `${sideHeader}<div class="alert alert-warning py-1 px-2 m-0 small d-flex justify-content-between align-items-center" style="font-size:.66rem;"><span><i class="fa-solid fa-triangle-exclamation me-1"></i>${esc(err.message || 'Sin stats')}</span><button type="button" class="btn btn-sm btn-link p-0 text-decoration-none" data-fc-cr-slot-retry="1">Reintentar</button></div>`;
        }
    }

    async function toggleInlineCrBothStats(btn) {
        if (!btn) return;
        const row = btn.closest('tr');
        const subrow = row ? row.nextElementSibling : null;
        if (!subrow || !subrow.classList.contains('fc-cr-both-stats-row')) return;

        if (subrow.style.display !== 'none') {
            subrow.style.display = 'none';
            btn.classList.remove('is-active', 'btn-success', 'text-white');
            btn.classList.add('btn-outline-success');
            return;
        }

        subrow.style.display = 'table-row';
        btn.classList.remove('btn-outline-success');
        btn.classList.add('is-active', 'btn-success', 'text-white');
        const slots = Array.from(subrow.querySelectorAll('.fc-cr-stats-slot'));
        await Promise.all(slots.map((s) => loadInlineCrStatsSlot(s, false)));
    }

    async function runInlineCustomCompare() {
        const ic = state.inlineCompare;
        const t = state.data?.target || {};
        ic.open = true;
        if (!ic.teamA || !ic.teamB || sameTeam(ic.teamA, ic.teamB)) {
            ic.loading = false;
            ic.result = null;
            ic.error = null;
            refreshInlineCompareZoneDom();
            return;
        }
        const key = `${normTeam(ic.teamA)}|${normTeam(ic.teamB)}`;
        if (state.caches.customCompare.has(key)) {
            ic.result = state.caches.customCompare.get(key);
            ic.loading = false;
            ic.error = null;
            refreshInlineCompareZoneDom();
            return;
        }
        ic.loading = true;
        ic.error = null;
        refreshInlineCompareZoneDom();
        try {
            const res = await fetchJson('/api/custom_rival_compare', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    parent_match_id: t.match_id || MATCH_ID,
                    parent_home: t.home || '',
                    parent_away: t.away || '',
                    current_ah: t.ah || '',
                    league_id: t.league_id || '',
                    rival_a_name: ic.teamA,
                    rival_b_name: ic.teamB,
                }),
            });
            state.caches.customCompare.set(key, res);
            ic.result = res;
        } catch (err) {
            ic.error = err.message || 'No se pudieron comparar los equipos';
        } finally {
            ic.loading = false;
            refreshInlineCompareZoneDom();
        }
    }

    async function loadInlineHistorySlot(sideKey, teamName, oppName, forceLive = false, lookupOpts = {}) {
        const cleanTeam = String(teamName || '').trim();
        const slot = state.inlineHistory[sideKey];
        if (!slot || !cleanTeam) return;
        const t = state.data?.target || {};
        const opp = String(oppName || slot.oppName || '').trim();
        const meta = findTeamLookupMeta(cleanTeam);
        const resolvedMid = String(lookupOpts?.matchId || meta.matchId || '').trim();
        const resolvedTid = String(lookupOpts?.teamId || meta.teamId || '').trim();

        slot.teamName = cleanTeam;
        slot.oppName = opp;
        slot.matchId = resolvedMid;
        slot.teamId = resolvedTid;
        slot.error = null;

        const cacheKey = `${normTeam(cleanTeam)}|${normTeam(opp)}|${resolvedMid}`;
        if (!forceLive && state.caches.teamHistory.has(cacheKey)) {
            slot.data = state.caches.teamHistory.get(cacheKey);
            slot.loading = false;
            refreshInlineCompareZoneDom();
            return;
        }
        slot.loading = true;
        refreshInlineCompareZoneDom();
        try {
            const rawBody = await fetchJson('/api/team_recent_history', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    team_name: cleanTeam,
                    match_id: resolvedMid,
                    team_id: resolvedTid,
                    parent_match_id: t.match_id || MATCH_ID,
                    league_id: t.league_id || '',
                    opponent_name: opp,
                    force_live: IS_BLIND ? false : !!forceLive,
                    force_refresh: IS_BLIND ? false : !!forceLive,
                }),
            });
            const body = filterBlindHistoryResponse(rawBody);
            state.caches.teamHistory.set(cacheKey, body);
            slot.data = body;
        } catch (err) {
            slot.error = err.message || 'No se pudo cargar el historial del equipo';
        } finally {
            slot.loading = false;
            refreshInlineCompareZoneDom();
        }
    }

    function openInlineTeamHistory(teamName, oppName, defaultVenue = 'all', oppDefaultVenue = 'all', lookupOpts = {}) {
        const ih = state.inlineHistory;
        const t = state.data?.target || {};
        const cleanMain = String(teamName || '').trim();
        if (!cleanMain) return;

        let resolvedOpp = String(oppName || '').trim();
        if (!resolvedOpp || sameTeam(resolvedOpp, cleanMain)) {
            if (sameTeam(cleanMain, t.home)) resolvedOpp = String(t.away || '').trim();
            else if (sameTeam(cleanMain, t.away)) resolvedOpp = String(t.home || '').trim();
            else resolvedOpp = String(t.away || t.home || '').trim();
        }

        // Igual que en Pre-Cacheo: mostrar ambos equipos divididos lado a lado por defecto.
        // Si son Local y Visitante del partido actual, Local a la izquierda (A) y Visitante a la derecha (B).
        // Si se pulsa un rival histórico, el rival clicado queda en A y el rival de contraste en B.
        let leftTeam = cleanMain;
        let rightTeam = resolvedOpp;
        let leftVenue = defaultVenue || 'all';
        let rightVenue = oppDefaultVenue || 'all';

        if (resolvedOpp && sameTeam(cleanMain, t.away) && sameTeam(resolvedOpp, t.home)) {
            leftTeam = resolvedOpp;
            rightTeam = cleanMain;
            leftVenue = oppDefaultVenue || (defaultVenue === 'away' ? 'home' : 'all');
            rightVenue = defaultVenue || 'all';
        }

        const hasDual = Boolean(rightTeam && !sameTeam(leftTeam, rightTeam));
        ih.open = true;
        ih.compareMode = hasDual;
        ih.A.venue = leftVenue;
        ih.A.search = '';
        ih.B.venue = rightVenue;
        ih.B.search = '';

        const optsA = sameTeam(leftTeam, cleanMain) ? lookupOpts : {};
        const optsB = sameTeam(rightTeam, cleanMain) ? lookupOpts : {};
        loadInlineHistorySlot('A', leftTeam, rightTeam, false, optsA);
        if (hasDual) {
            loadInlineHistorySlot('B', rightTeam, leftTeam, false, optsB);
        }
        $('fc-pc-compare-zone-host')?.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    }

    function toggleInlineHistoryCompareMode() {
        const ih = state.inlineHistory;
        const t = state.data?.target || {};
        ih.compareMode = !ih.compareMode;
        if (ih.compareMode) {
            const existingB = (ih.B.teamName && !sameTeam(ih.B.teamName, ih.A.teamName)) ? ih.B.teamName : '';
            const opp = existingB
                || ih.A.oppName
                || (sameTeam(ih.A.teamName, t.home) ? t.away : (sameTeam(ih.A.teamName, t.away) ? t.home : (t.away || t.home)));
            if (opp) {
                loadInlineHistorySlot('B', opp, ih.A.teamName, false);
                return;
            }
        }
        refreshInlineCompareZoneDom();
    }

    async function loadMainPayload(forceRefresh = false) {
        const tabContent = $('fc-tab-content');
        if (forceRefresh && tabContent) {
            tabContent.innerHTML = '<div class="fc-loading-card"><div class="spinner-border text-primary spinner-border-sm me-2"></div>Actualizando historial previo en vivo...</div>';
        }
        try {
            const qs = [];
            if (IS_BLIND) {
                qs.push('blind=1');
            } else if (forceRefresh) {
                qs.push('refresh=1');
            }
            const url = `/api/ficha_completa/${encodeURIComponent(MATCH_ID)}${qs.length ? '?' + qs.join('&') : ''}`;
            const data = await fetchJson(url);
            state.data = data;
            if (!forceRefresh) {
                state.standings = null;
                state.standingsSeason = '';
                state.standingsGroup = '';
                state.standingsCurrentSeason = '';
                state.standingsAvailableSeasons = [];
                state.standingsCacheBySeason.clear();

                state.filters.scope = 'venue';
                state.filters.sameLeagueOnly = true;
                const tbl = data.tables || {};
                const targetLid = data.target?.league_id || '';
                const hv = tbl.home_venue || [];
                const av = tbl.away_venue || [];
                const ha = tbl.home_all || [];
                const aa = tbl.away_all || [];
                const isSameLeague = (r) => rowMatchesTargetLeague(r, targetLid);
                if (hv.filter(isSameLeague).length === 0 && av.filter(isSameLeague).length === 0) {
                    if (ha.filter(isSameLeague).length > 0 || aa.filter(isSameLeague).length > 0) {
                        state.filters.scope = 'all';
                    } else if (ha.length > 0 || aa.length > 0) {
                        state.filters.sameLeagueOnly = false;
                        if (hv.length === 0 && av.length === 0) {
                            state.filters.scope = 'all';
                        }
                    }
                }
            }
            preSeedCachesFromCard(data.row0);
            updateTopbar();
            renderRow0();

            // Preseleccionar Local y Visitante en comparadores (respetando sameLeagueOnly: true)
            state.comparator.A.teamName = data.target?.home || '';
            state.comparator.B.teamName = data.target?.away || '';
            state.comparator.A.data = null;
            state.comparator.B.data = null;
            state.inlineCompare.open = false;
            state.inlineCompare.result = null;
            state.inlineHistory.open = false;
            state.inlineHistory.compareMode = false;
            state.inlineHistory.A.data = null;
            state.inlineHistory.B.data = null;

            renderActiveTab();
            syncSeasonBarDom();
            // Cargar tabla oficial de la misma liga en segundo plano (y refrescar si se pulso Actualizar)
            ensureStandingsLoaded({ season: state.standingsSeason, forceRefresh });
        } catch (err) {
            const msg = `<div class="fc-empty-box text-danger"><i class="fa-solid fa-circle-xmark me-2"></i>Error cargando Ficha Completa (${esc(err.message)})</div>`;
            if ($('fc-row0-container')) $('fc-row0-container').innerHTML = msg;
            if (tabContent) tabContent.innerHTML = msg;
        }
    }

    function applyRow0CollapsedState(collapsed) {
        const wrap = $('fc-row0-wrap');
        const btn = $('fc-row0-toggle');
        if (!wrap || !btn) return;
        wrap.classList.toggle('is-collapsed', !!collapsed);
        btn.innerHTML = collapsed
            ? '<i class="fa-solid fa-chevron-down me-1"></i><span>Mostrar</span>'
            : '<i class="fa-solid fa-chevron-up me-1"></i><span>Plegar</span>';
    }

    function switchToTab(tab) {
        if (!tab) return;
        state.activeTab = tab;
        if (tab === 'teams') {
            const t = state.data?.target || {};
            if (!state.comparator.A.data && !state.comparator.A.loading && (state.comparator.A.teamName || t.home)) {
                loadTeamComparatorSlot('A', state.comparator.A.teamName || t.home, state.comparator.B.teamName || t.away);
            }
            if (!state.comparator.B.data && !state.comparator.B.loading && (state.comparator.B.teamName || t.away)) {
                loadTeamComparatorSlot('B', state.comparator.B.teamName || t.away, state.comparator.A.teamName || t.home);
            }
        } else if (tab === 'standings') {
            if (!state.standings || (!state.standings.loading && state.standings.available === undefined && !state.standings.reason && !state.standings.error)) {
                ensureStandingsLoaded({ season: state.standingsSeason });
            }
        }
        renderActiveTab();
    }

    function wireEvents() {
        $('fc-row0-toggle')?.addEventListener('click', () => {
            const wrap = $('fc-row0-wrap');
            if (!wrap) return;
            const collapsed = !wrap.classList.contains('is-collapsed');
            applyRow0CollapsedState(collapsed);
            try {
                if (typeof localStorage !== 'undefined') {
                    localStorage.setItem('fc_row0_collapsed', collapsed ? '1' : '0');
                }
            } catch (_) {}
        });

        $('fc-btn-refresh')?.addEventListener('click', () => loadMainPayload(true));

        $('fc-btn-refresh-table')?.addEventListener('click', () => {
            ensureStandingsLoaded({ season: state.standingsSeason, forceRefresh: true });
        });

        $('fc-season-select')?.addEventListener('change', (ev) => {
            const nextSeason = String(ev.target.value || '').trim();
            ensureStandingsLoaded({ season: nextSeason, forceRefresh: false });
        });

        $('fc-tabs-nav')?.addEventListener('click', (ev) => {
            const btn = ev.target.closest('.fc-tab-btn');
            if (!btn) return;
            switchToTab(btn.dataset.tab);
        });

        // Delegated clicks across Resumen and Active Tab content
        document.addEventListener('click', async (ev) => {
            const gotoBtn = ev.target.closest('[data-fc-goto-tab]');
            if (gotoBtn) {
                switchToTab(gotoBtn.dataset.fcGotoTab);
                return;
            }

            const slotCloseBtn = ev.target.closest('[data-fc-slot-close]');
            if (slotCloseBtn) {
                const pcRow = slotCloseBtn.closest('.fc-pc-detail-row');
                const slotType = slotCloseBtn.dataset.fcSlotClose;
                const slotEl = slotCloseBtn.closest('.fc-pc-detail-slot');
                if (pcRow && slotEl) {
                    slotEl.style.display = 'none';
                    syncPreCacheoDetailRow(pcRow);
                    return;
                }
                if (!pcRow && slotType === 'stats') {
                    const subrow = slotCloseBtn.closest('.fc-stats-subrow');
                    if (subrow) {
                        subrow.style.display = 'none';
                        subrow.previousElementSibling?.querySelectorAll('[data-fc-action="stats"].is-active').forEach((b) => b.classList.remove('is-active'));
                        return;
                    }
                    const sumSlot = slotCloseBtn.closest('.fc-sum-stats-slot');
                    if (sumSlot) {
                        sumSlot.style.display = 'none';
                        slotCloseBtn.closest('.fc-sum-card')?.querySelector('[data-fc-action="stats"]')?.classList.remove('is-active');
                    }
                    return;
                }
            }

            const inlineHideBtn = ev.target.closest('[data-fc-inline-hide]');
            if (inlineHideBtn) {
                const pcRow = inlineHideBtn.closest('.fc-pc-detail-row');
                if (pcRow) {
                    const slotEl = inlineHideBtn.closest('.fc-pc-detail-slot');
                    if (slotEl) slotEl.style.display = 'none';
                    syncPreCacheoDetailRow(pcRow);
                    return;
                }
                const subrow = inlineHideBtn.closest('.fc-stats-subrow');
                if (subrow) {
                    subrow.style.display = 'none';
                    const mainRow = subrow.previousElementSibling;
                    mainRow?.querySelectorAll('[data-fc-action="stats"].is-active').forEach((b) => b.classList.remove('is-active'));
                    return;
                }
                const sumSlot = inlineHideBtn.closest('.fc-sum-stats-slot');
                if (sumSlot) {
                    sumSlot.style.display = 'none';
                    inlineHideBtn.closest('.fc-sum-card')?.querySelector('[data-fc-action="stats"]')?.classList.remove('is-active');
                }
                return;
            }

            const pcRowActBtn = ev.target.closest('[data-fc-row-action]');
            if (pcRowActBtn) {
                handlePreCacheoRowAction(pcRowActBtn, pcRowActBtn.dataset.fcRowAction);
                return;
            }

            const pcBulkBtn = ev.target.closest('[data-fc-bulk]');
            if (pcBulkBtn) {
                handlePreCacheoBulkAction(pcBulkBtn, pcBulkBtn.dataset.fcBulk);
                return;
            }

            const nestedStatsBtn = ev.target.closest('[data-fc-nested-stats]');
            if (nestedStatsBtn) {
                toggleNestedCardStats(nestedStatsBtn);
                return;
            }

            const col3VarBtn = ev.target.closest('[data-fc-col3-variant]');
            if (col3VarBtn) {
                const slotEl = col3VarBtn.closest('.col3-slot');
                const cacheKey = col3VarBtn.dataset.cacheKey || '';
                const res = state.caches.col3.get(cacheKey);
                if (slotEl && res) {
                    slotEl.innerHTML = buildPreCacheoCol3CardHtml(res, {
                        role: col3VarBtn.dataset.rowRole || 'home',
                        homeTeam: col3VarBtn.dataset.rowHome || '',
                        awayTeam: col3VarBtn.dataset.rowAway || '',
                    }, col3VarBtn.dataset.fcCol3Variant || 'latest', cacheKey);
                }
                return;
            }

            const vsOppBtn = ev.target.closest('[data-fc-vs-opp]');
            if (vsOppBtn) {
                const t = state.data?.target || {};
                const role = vsOppBtn.dataset.role || 'home';
                const rival = vsOppBtn.dataset.rival || '';
                const opp = role === 'home' ? (t.away || '') : (t.home || '');
                state.inlineCompare.teamA = rival;
                state.inlineCompare.teamB = opp;
                runInlineCustomCompare();
                $('fc-pc-compare-zone-host')?.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
                return;
            }

            const quickPickBtn = ev.target.closest('[data-fc-quick-pick-team]');
            if (quickPickBtn) {
                const teamName = quickPickBtn.dataset.fcQuickPickTeam || '';
                if (!teamName) return;
                state.inlineCompare.open = true;
                if (state.inlineCompare.pointer === 1) {
                    if (!sameTeam(state.inlineCompare.teamA, teamName)) {
                        state.inlineCompare.teamB = teamName;
                        state.inlineCompare.pointer = 0;
                        runInlineCustomCompare();
                    }
                } else {
                    state.inlineCompare.teamA = teamName;
                    if (sameTeam(state.inlineCompare.teamB, teamName)) state.inlineCompare.teamB = '';
                    state.inlineCompare.pointer = 1;
                    runInlineCustomCompare();
                }
                $('fc-pc-compare-zone-host')?.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
                return;
            }

            const openHistBtn = ev.target.closest('[data-fc-open-inline-history]');
            if (openHistBtn) {
                if (openHistBtn.closest('.fc-pc0-table') && state.activeTab !== 'tables') {
                    switchToTab('tables');
                }
                openInlineTeamHistory(
                    openHistBtn.dataset.fcOpenInlineHistory,
                    openHistBtn.dataset.opp || '',
                    openHistBtn.dataset.defaultVenue || 'all',
                    openHistBtn.dataset.oppVenue || 'all',
                    {
                        matchId: openHistBtn.dataset.mid || '',
                        teamId: openHistBtn.dataset.teamId || '',
                    }
                );
                return;
            }

            if (ev.target.closest('#fc-pc-compare-clear')) {
                state.inlineCompare.teamA = '';
                state.inlineCompare.teamB = '';
                state.inlineCompare.result = null;
                state.inlineCompare.error = null;
                state.inlineCompare.pointer = 0;
                refreshInlineCompareZoneDom();
                return;
            }

            if (ev.target.closest('#fc-pc-compare-close')) {
                state.inlineCompare.open = false;
                refreshInlineCompareZoneDom();
                return;
            }

            if (ev.target.closest('#fc-th-refresh-live')) {
                const aSlot = state.inlineHistory.A;
                if (aSlot.teamName) {
                    loadInlineHistorySlot('A', aSlot.teamName, aSlot.oppName, true, {
                        matchId: aSlot.matchId || '',
                        teamId: aSlot.teamId || '',
                    });
                }
                const bSlot = state.inlineHistory.B;
                if (state.inlineHistory.compareMode && bSlot.teamName) {
                    loadInlineHistorySlot('B', bSlot.teamName, bSlot.oppName, true, {
                        matchId: bSlot.matchId || '',
                        teamId: bSlot.teamId || '',
                    });
                }
                return;
            }

            if (ev.target.closest('#fc-th-toggle-compare')) {
                toggleInlineHistoryCompareMode();
                return;
            }

            if (ev.target.closest('#fc-th-close')) {
                state.inlineHistory.open = false;
                refreshInlineCompareZoneDom();
                return;
            }

            const crBothBtn = ev.target.closest('[data-fc-cr-both-stats]');
            if (crBothBtn) {
                toggleInlineCrBothStats(crBothBtn);
                return;
            }

            const crRetryBtn = ev.target.closest('[data-fc-cr-slot-retry]');
            if (crRetryBtn) {
                const slot = crRetryBtn.closest('.fc-cr-stats-slot');
                if (slot) loadInlineCrStatsSlot(slot, true);
                return;
            }

            const thVenueBtn = ev.target.closest('[data-fc-th-venue]');
            if (thVenueBtn) {
                const sKey = thVenueBtn.dataset.fcThVenue;
                if (state.inlineHistory[sKey]) {
                    state.inlineHistory[sKey].venue = thVenueBtn.dataset.val || 'all';
                    refreshInlineCompareZoneDom();
                }
                return;
            }

            const thLimitBtn = ev.target.closest('[data-fc-th-limit]');
            if (thLimitBtn) {
                const sKey = thLimitBtn.dataset.fcThLimit;
                if (state.inlineHistory[sKey]) {
                    state.inlineHistory[sKey].limit = Number(thLimitBtn.dataset.val || 0);
                    refreshInlineCompareZoneDom();
                }
                return;
            }

            const inlineRetryBtn = ev.target.closest('[data-fc-inline-retry]');
            if (inlineRetryBtn) {
                const subrow = inlineRetryBtn.closest('.fc-stats-subrow');
                const statsBtn = subrow
                    ? (subrow.previousElementSibling?.querySelector('[data-fc-action="stats"].is-active')
                        || subrow.previousElementSibling?.querySelector('[data-fc-action="stats"]'))
                    : inlineRetryBtn.closest('.fc-sum-card')?.querySelector('[data-fc-action="stats"]');
                if (statsBtn) toggleInlineStats(statsBtn, true);
                return;
            }

            const sendDualBtn = ev.target.closest('[data-fc-send-dual]');
            if (sendDualBtn) {
                loadActionIntoInspector('stats', metaFromDataset(sendDualBtn.dataset));
                return;
            }

            const useAnchorBtn = ev.target.closest('[data-fc-use-anchor]');
            if (useAnchorBtn) {
                const side = useAnchorBtn.dataset.fcUseAnchor;
                const mid = useAnchorBtn.dataset.mid;
                if (side && mid) {
                    state.activeTab = 'triangulation';
                    renderActiveTab();
                    if (window.FichaTriangulation && typeof window.FichaTriangulation.selectAnchor === 'function') {
                        window.FichaTriangulation.selectAnchor(side, mid, state.filters.scope === 'all' ? 'total' : 'venue');
                    }
                }
                return;
            }

            const actBtn = ev.target.closest('[data-fc-action]');
            if (actBtn) {
                const d = actBtn.dataset;
                if (d.fcAction === 'stats' && d.inlineStats === '1') {
                    toggleInlineStats(actBtn, false);
                    return;
                }
                loadActionIntoInspector(d.fcAction, metaFromDataset(d));
                return;
            }

            const commonCompareBtn = ev.target.closest('[data-fc-compare-common]');
            if (commonCompareBtn) {
                const idx = Number(commonCompareBtn.dataset.fcCompareCommon);
                const cr = (state.data?.common_rivals || [])[idx];
                if (!cr) return;
                const hm = cr.home_matches?.[0];
                const am = cr.away_matches?.[0];
                if (hm) {
                    loadActionIntoInspector('stats', {
                        matchId: hm.match_id,
                        homeTeam: hm.home_team,
                        awayTeam: hm.away_team,
                        date: hm.date,
                        score: hm.score,
                        ah: hm.ah,
                        ou: hm.ou,
                        role: 'home',
                    }, 'A');
                }
                if (am) {
                    loadActionIntoInspector('stats', {
                        matchId: am.match_id,
                        homeTeam: am.home_team,
                        awayTeam: am.away_team,
                        date: am.date,
                        score: am.score,
                        ah: am.ah,
                        ou: am.ou,
                        role: 'away',
                    }, 'B');
                }
                return;
            }

            const selTeamBtn = ev.target.closest('[data-fc-select-team]');
            if (selTeamBtn) {
                openTeamInComparator(
                    selTeamBtn.dataset.fcSelectTeam,
                    selTeamBtn.dataset.fcSide || 'A',
                    selTeamBtn.dataset.fcOpp || ''
                );
                return;
            }

            const selRivalBtn = ev.target.closest('[data-fc-select-rival]');
            if (selRivalBtn) {
                const t = state.data?.target || {};
                const fromSide = selRivalBtn.dataset.fcRivalSide || 'home';
                const rivalName = selRivalBtn.dataset.fcSelectRival;
                if (fromSide === 'home') {
                    openTeamInComparator(rivalName, 'A', t.away);
                } else {
                    openTeamInComparator(rivalName, 'B', t.home);
                }
                return;
            }

            const filterBtn = ev.target.closest('[data-fc-filter]');
            if (filterBtn) {
                state.filters[filterBtn.dataset.fcFilter] = filterBtn.dataset.val;
                renderActiveTab();
                return;
            }

            const toggleBtn = ev.target.closest('[data-fc-toggle]');
            if (toggleBtn) {
                const key = toggleBtn.dataset.fcToggle;
                state.filters[key] = !state.filters[key];
                renderActiveTab();
                return;
            }

            const compVenueBtn = ev.target.closest('[data-fc-comp-venue]');
            if (compVenueBtn) {
                const sKey = compVenueBtn.dataset.fcCompVenue;
                state.comparator[sKey].venue = compVenueBtn.dataset.val;
                renderActiveTab();
                return;
            }

            const ahModeBtn = ev.target.closest('[data-fc-ah-mode]');
            if (ahModeBtn) {
                state.ahViewMode = ahModeBtn.dataset.fcAhMode === 'nowgoal' ? 'nowgoal' : 'team';
                renderRow0();
                renderActiveTab();
                return;
            }

            const h2hFilterBtn = ev.target.closest('[data-fc-h2h-filter]');
            if (h2hFilterBtn) {
                state.h2hFilter = h2hFilterBtn.dataset.fcH2hFilter || 'all';
                renderActiveTab();
                return;
            }

            const compRoleBtn = ev.target.closest('[data-fc-comp-role]');
            if (compRoleBtn) {
                state.comparator.roleFilter = compRoleBtn.dataset.fcCompRole || 'all';
                renderActiveTab();
                return;
            }

            const compToggleBtn = ev.target.closest('[data-fc-comp-toggle]');
            if (compToggleBtn) {
                const key = compToggleBtn.dataset.fcCompToggle;
                if (key) {
                    state.comparator[key] = !state.comparator[key];
                    renderActiveTab();
                }
                return;
            }

            const stViewBtn = ev.target.closest('[data-fc-standings-view]');
            if (stViewBtn) {
                state.standingsView = stViewBtn.dataset.fcStandingsView;
                renderActiveTab();
                return;
            }

            if (ev.target.closest('[data-fc-standings-refresh]')) {
                ensureStandingsLoaded({ season: state.standingsSeason, forceRefresh: true });
                return;
            }

            if (ev.target.closest('#fc-comp-reset-targets')) {
                const t = state.data?.target || {};
                loadTeamComparatorSlot('A', t.home, t.away);
                loadTeamComparatorSlot('B', t.away, t.home);
                return;
            }

            if (ev.target.closest('#fc-comp-swap')) {
                const tmpA = { ...state.comparator.A };
                state.comparator.A = { ...state.comparator.B };
                state.comparator.B = tmpA;
                state.comparator.customCol3 = null;
                renderActiveTab();
                return;
            }

            if (ev.target.closest('#fc-comp-find-col3')) {
                const aName = state.comparator.A.teamName;
                const bName = state.comparator.B.teamName;
                const t = state.data?.target || {};
                if (!aName || !bName) return;
                state.comparator.customCol3Loading = true;
                renderActiveTab();
                try {
                    const res = await fetchJson('/api/custom_rival_compare', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({
                            parent_match_id: t.match_id || MATCH_ID,
                            rival_a_name: aName,
                            rival_b_name: bName,
                            league_id: t.league_id || '',
                            parent_home: t.home || '',
                            parent_away: t.away || '',
                            current_ah: t.ah || '',
                        }),
                    });
                    state.comparator.customCol3 = res;
                } catch (err) {
                    state.comparator.customCol3 = { h2h_col3: { status: 'not_found', resultado: err.message } };
                } finally {
                    state.comparator.customCol3Loading = false;
                    renderActiveTab();
                }
                return;
            }
        });

        // Search input & team dropdowns
        document.addEventListener('input', (ev) => {
            if (ev.target && ev.target.id === 'fc-search-rival') {
                const caretPos = ev.target.selectionStart;
                state.filters.search = ev.target.value;
                renderActiveTab();
                const restored = $('fc-search-rival');
                if (restored) {
                    restored.focus();
                    if (typeof caretPos === 'number') restored.setSelectionRange(caretPos, caretPos);
                }
            } else if (ev.target && ev.target.id === 'fc-comp-search-team') {
                const caretPos = ev.target.selectionStart;
                state.comparator.searchTeam = ev.target.value;
                renderActiveTab();
                const restored = $('fc-comp-search-team');
                if (restored) {
                    restored.focus();
                    if (typeof caretPos === 'number') restored.setSelectionRange(caretPos, caretPos);
                }
            } else if (ev.target && ev.target.dataset && ev.target.dataset.fcThSearch) {
                const sKey = ev.target.dataset.fcThSearch;
                const caretPos = ev.target.selectionStart;
                if (state.inlineHistory[sKey]) {
                    state.inlineHistory[sKey].search = ev.target.value;
                    refreshInlineCompareZoneDom();
                    const restored = document.querySelector(`[data-fc-th-search="${sKey}"]`);
                    if (restored) {
                        restored.focus();
                        if (typeof caretPos === 'number') restored.setSelectionRange(caretPos, caretPos);
                    }
                }
            }
        });

        document.addEventListener('change', (ev) => {
            if (ev.target && ev.target.dataset && ev.target.dataset.fcPickCb) {
                const role = ev.target.dataset.role || 'home';
                const rival = ev.target.dataset.rival || '';
                if (role === 'home') {
                    state.inlineCompare.teamA = ev.target.checked ? rival : '';
                } else {
                    state.inlineCompare.teamB = ev.target.checked ? rival : '';
                }
                runInlineCustomCompare();
                return;
            }
            if (ev.target && (ev.target.id === 'fc-pc-sel-a' || ev.target.id === 'fc-pc-sel-b')) {
                const selA = $('fc-pc-sel-a');
                const selB = $('fc-pc-sel-b');
                if (selA) state.inlineCompare.teamA = selA.value || '';
                if (selB) state.inlineCompare.teamB = selB.value || '';
                runInlineCustomCompare();
                return;
            }
            if (ev.target && ev.target.dataset && ev.target.dataset.fcThLeague) {
                const sKey = ev.target.dataset.fcThLeague;
                if (state.inlineHistory[sKey]) {
                    state.inlineHistory[sKey].sameLeagueOnly = !!ev.target.checked;
                    refreshInlineCompareZoneDom();
                }
                return;
            }
            const thSel = ev.target.closest('[data-fc-th-select]');
            if (thSel) {
                const sKey = thSel.dataset.fcThSelect;
                const otherKey = sKey === 'A' ? 'B' : 'A';
                const opp = state.inlineHistory[otherKey]?.teamName || state.inlineHistory[sKey]?.oppName || '';
                if (thSel.value && state.inlineHistory[sKey]) {
                    state.inlineHistory[sKey].venue = 'all';
                    state.inlineHistory[sKey].search = '';
                    loadInlineHistorySlot(sKey, thSel.value, opp, false);
                }
                return;
            }
            if (ev.target && ev.target.id === 'fc-filter-same-league') {
                state.filters.sameLeagueOnly = !!ev.target.checked;
                renderActiveTab();
                return;
            }
            if (ev.target && ev.target.id === 'fc-comp-same-league') {
                state.comparator.sameLeagueOnly = !!ev.target.checked;
                renderActiveTab();
                return;
            }
            if (ev.target && ev.target.id === 'fc-filter-role') {
                state.filters.roleFilter = ev.target.value || 'all';
                renderActiveTab();
                return;
            }
            if (ev.target && ev.target.id === 'fc-filter-outcome') {
                state.filters.outcomeFilter = ev.target.value || 'all';
                renderActiveTab();
                return;
            }
            const sel = ev.target.closest('[data-fc-comp-select]');
            if (sel) {
                const sKey = sel.dataset.fcCompSelect;
                const opp = state.comparator[sKey === 'A' ? 'B' : 'A'].teamName;
                loadTeamComparatorSlot(sKey, sel.value, opp);
                return;
            }
            if (ev.target && ev.target.dataset && ev.target.dataset.fcStandingsSeason) {
                const nextSeason = String(ev.target.value || '').trim();
                ensureStandingsLoaded({ season: nextSeason, forceRefresh: false });
                return;
            }
            if (ev.target && ev.target.dataset && ev.target.dataset.fcStandingsGroup) {
                state.standingsGroup = String(ev.target.value || '').trim();
                renderActiveTab();
                return;
            }
        });

        // Synchronized hover highlight for common rivals across both tables
        document.addEventListener('mouseover', (ev) => {
            const tr = ev.target.closest('tr[data-rival-norm]');
            if (!tr || !tr.dataset.rivalNorm) return;
            const norm = tr.dataset.rivalNorm;
            document.querySelectorAll('tr[data-rival-norm]').forEach((row) => {
                row.classList.toggle('fc-row-common-hover', row.dataset.rivalNorm === norm);
            });
        });

        document.addEventListener('mouseout', (ev) => {
            const tr = ev.target.closest('tr[data-rival-norm]');
            if (!tr) return;
            if (ev.relatedTarget && tr.contains(ev.relatedTarget)) return;
            document.querySelectorAll('tr.fc-row-common-hover').forEach((row) => {
                row.classList.remove('fc-row-common-hover');
            });
        });

        // Inspector Dock controls
        document.querySelectorAll('[data-slot-target]').forEach((btn) => {
            btn.addEventListener('click', () => {
                state.inspectorTarget = btn.dataset.slotTarget;
                document.querySelectorAll('[data-slot-target]').forEach((b) => {
                    b.classList.toggle('is-active', b.dataset.slotTarget === state.inspectorTarget);
                });
            });
        });

        $('fc-slot-a-clear')?.addEventListener('click', () => {
            state.inspectorSlots.A = null;
            updateInspectorDockUi();
        });
        $('fc-slot-b-clear')?.addEventListener('click', () => {
            state.inspectorSlots.B = null;
            updateInspectorDockUi();
        });
        $('fc-inspector-clear-all')?.addEventListener('click', () => {
            state.inspectorSlots.A = null;
            state.inspectorSlots.B = null;
            updateInspectorDockUi();
        });
        $('fc-inspector-collapse')?.addEventListener('click', () => {
            $('fc-inspector-dock')?.classList.toggle('is-collapsed');
        });
        $('fc-inspector-col3-ab')?.addEventListener('click', async () => {
            const slotA = state.inspectorSlots.A?.meta;
            const slotB = state.inspectorSlots.B?.meta;
            const t = state.data?.target || {};
            const pickTeam = (meta, fallbackTeam) => {
                if (!meta) return fallbackTeam;
                if (sameTeam(meta.homeTeam, t.home) || sameTeam(meta.homeTeam, t.away)) {
                    return meta.awayTeam || fallbackTeam;
                }
                if (sameTeam(meta.awayTeam, t.home) || sameTeam(meta.awayTeam, t.away)) {
                    return meta.homeTeam || fallbackTeam;
                }
                return meta.homeTeam || fallbackTeam;
            };
            const rivalA = pickTeam(slotA, t.home);
            const rivalB = pickTeam(slotB, t.away);
            if (!rivalA || !rivalB) return;

            state.inspectorSlots.A = {
                title: `COL3 · ${rivalA} vs ${rivalB}`,
                meta: { homeTeam: rivalA, awayTeam: rivalB },
                html: '<div class="fc-loading-inline"><i class="fa-solid fa-spinner fa-spin me-2"></i>Buscando H2H Col3 entre ambos...</div>',
            };
            updateInspectorDockUi();
            try {
                const res = await fetchJson('/api/custom_rival_compare', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        parent_match_id: t.match_id || MATCH_ID,
                        rival_a_name: rivalA,
                        rival_b_name: rivalB,
                        league_id: t.league_id || '',
                        parent_home: t.home || '',
                        parent_away: t.away || '',
                        current_ah: t.ah || '',
                    }),
                });
                state.inspectorSlots.A = {
                    title: `COL3 · ${rivalA} vs ${rivalB}`,
                    meta: { homeTeam: rivalA, awayTeam: rivalB },
                    html: renderCol3SlotHtml(res, { homeTeam: rivalA, awayTeam: rivalB }),
                };
            } catch (err) {
                state.inspectorSlots.A = {
                    title: `Error COL3 · ${rivalA} vs ${rivalB}`,
                    meta: { homeTeam: rivalA, awayTeam: rivalB },
                    html: `<div class="alert alert-danger m-0 p-2 small">${esc(err.message)}</div>`,
                };
            }
            updateInspectorDockUi();
        });
    }

    if (typeof window !== 'undefined') {
        window.FichaCompletaHelpers = {
            state,
            normLeagueId,
            rowMatchesTargetLeague,
            parseAhNum,
            formatNumClean,
            resolveRowTeamRole,
            formatAhPerspective,
            formatOrientedScore,
            formatMatchScore,
            formatMovBadge,
            findCommonBetweenSides,
            filterRowsByPerspectiveAndOutcome,
            calcSummaryFromRows,
            summaryPillsHtml,
            buildPreCacheoStatsCardHtml,
            buildPreCacheoCol3CardHtml,
            buildPreCacheoMovCardHtml,
            buildCustomPairCardHtml,
            renderInlineCompareZone,
            renderStatsSlotHtml,
            renderRow0,
            renderTabTables,
            renderCommonSideMiniTable,
            renderTabH2hHistory,
            renderTabTeams,
            renderTabStandings,
            renderMovSlotHtml,
            lookupTeamStanding,
            renderPosBadge,
            setStateForTest(patch) {
                if (!patch || typeof patch !== 'object') return;
                Object.keys(patch).forEach((k) => {
                    if (k === 'comparator' && patch.comparator) {
                        Object.assign(state.comparator, patch.comparator);
                    } else if (k === 'filters' && patch.filters) {
                        Object.assign(state.filters, patch.filters);
                    } else if (k === 'inlineCompare' && patch.inlineCompare) {
                        Object.assign(state.inlineCompare, patch.inlineCompare);
                    } else if (k === 'inlineHistory' && patch.inlineHistory) {
                        Object.assign(state.inlineHistory, patch.inlineHistory);
                    } else {
                        state[k] = patch[k];
                    }
                });
            },
        };
    }

    if (typeof document !== 'undefined') {
        document.addEventListener('DOMContentLoaded', () => {
            wireEvents();
            try {
                if (typeof localStorage !== 'undefined' && localStorage.getItem('fc_row0_collapsed') === '1') {
                    applyRow0CollapsedState(true);
                }
            } catch (_) {}
            loadMainPayload(false);
        });
    }
})();
