/* ==========================================================================
   Market Context Analyzer — Motor compartido O/U + Hándicap (Explorador + Pre-Cacheo)
   Objetivo UX: 100% del análisis cuantitativo con -80% de saturación visual.
   - Selector de enfoque persistido: Ambos | Solo Hándicap | Solo Over/Under
   - Tablero ejecutivo simétrico (1 veredicto + 3 KPIs limpios + desglose progresivo)
   - Tiras tipográficas limpias por equipo encima de cada tabla (Balance+AH y O/U)
   - Comparativa paralela unificada (AH + O/U) en Historial Rival y Rivales Comunes
   ========================================================================== */
(function (global) {
    'use strict';

    const LENS_STORAGE_KEY = 'ng_ctx_market_lens';
    const BOARD_EXPANDED_KEY = 'ng_ctx_board_expanded';
    const VALID_LENSES = new Set(['all', 'ah', 'ou']);

    function escHtml(value) {
        return String(value ?? '')
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function shortTeamName(name, maxLen = 14) {
        const clean = String(name || '').trim();
        if (!clean) return 'Equipo';
        if (clean.length <= maxLen) return clean;
        return `${clean.slice(0, maxLen - 1).trim()}…`;
    }

    function fmtAvg(val) {
        if (val === null || val === undefined || !Number.isFinite(val)) return '-';
        return val.toFixed(2).replace(/\.?0+$/, '');
    }

    function fmtSigned(val) {
        if (val === null || val === undefined || !Number.isFinite(val)) return '-';
        const rounded = Math.round(val * 100) / 100;
        if (Math.abs(rounded) < 0.01) return '0';
        const txt = rounded.toFixed(2).replace(/\.?0+$/, '');
        return rounded > 0 ? `+${txt}` : txt;
    }

    function normRivalKey(name) {
        return String(name || '')
            .toLowerCase()
            .normalize('NFD').replace(/[\u0300-\u036f]/g, '')
            .replace(/[^a-z0-9]+/g, ' ')
            .trim();
    }

    function getRoleTag(exigNum) {
        if (exigNum === null || exigNum === undefined || !Number.isFinite(exigNum)) return '';
        if (exigNum > 0.01) return 'Fav';
        if (exigNum < -0.01) return 'NF';
        return '0';
    }

    function roleHumanLabel(roleTag) {
        if (roleTag === 'Fav') return 'Fav';
        if (roleTag === 'NF') return 'No Fav';
        if (roleTag === '0') return 'AH 0';
        return '';
    }

    function fmtNetDelta(posCount, negCount, decidedCount) {
        if (!decidedCount) return '';
        const diff = posCount - negCount;
        if (diff > 0) return `+${diff}`;
        if (diff < 0) return String(diff);
        return '=';
    }

    function fmtNetSignOnly(posCount, negCount, decidedCount) {
        if (!decidedCount) return '';
        const diff = posCount - negCount;
        if (diff > 0) return '(+)';
        if (diff < 0) return '(-)';
        return '(=)';
    }

    function fmtCompactExig(exigNum) {
        if (exigNum === null || exigNum === undefined || !Number.isFinite(exigNum)) return '-';
        if (Math.abs(exigNum) < 0.01) return '0';
        const absStr = fmtAvg(Math.abs(exigNum));
        return exigNum > 0 ? `-${absStr}` : `+${absStr}`;
    }

    function formatSimHumanLine(sideLabel, roleTag, count, posCount, eqCount, negCount, posWord, negWord) {
        const rLabel = roleHumanLabel(roleTag);
        const rolePart = rLabel ? ` (${rLabel})` : '';
        if (!count) return `${sideLabel}${rolePart}: 0/0`;
        if (eqCount > 0) {
            return `${sideLabel}${rolePart}: ${posCount}/${count} ${posWord} (${eqCount} nulo${eqCount > 1 ? 's' : ''})`;
        }
        if (posCount === 0 && negCount > 0) {
            return `${sideLabel}${rolePart}: 0/${count} ${posWord} (${negCount} ${negWord})`;
        }
        return `${sideLabel}${rolePart}: ${posCount}/${count} ${posWord}`;
    }

    function formatBalanceHumanLine(sideLabel, totalCount, posCount, pushCount, negCount, posWord) {
        if (!totalCount) return `${sideLabel}: 0/0`;
        const decided = posCount + negCount;
        const sign = fmtNetSignOnly(posCount, negCount, decided);
        const nuloPart = pushCount > 0 ? ` · ${pushCount} nulo${pushCount > 1 ? 's' : ''}` : '';
        return `${sideLabel}: ${posCount}/${totalCount} ${posWord}${nuloPart}${sign ? ` ${sign}` : ''}`;
    }

    function parseDateToMs(raw) {
        const s = String(raw || '').trim();
        if (!s || s === '-' || s === 'N/A') return null;
        let mt = s.match(/^(\d{4})[-/](\d{1,2})[-/](\d{1,2})/);
        if (mt) {
            const ms = Date.UTC(parseInt(mt[1], 10), parseInt(mt[2], 10) - 1, parseInt(mt[3], 10));
            return Number.isFinite(ms) ? ms : null;
        }
        mt = s.match(/^(\d{1,2})[-/](\d{1,2})[-/](\d{2,4})/);
        if (mt) {
            let y = parseInt(mt[3], 10);
            if (y < 100) y += 2000;
            const ms = Date.UTC(y, parseInt(mt[2], 10) - 1, parseInt(mt[1], 10));
            return Number.isFinite(ms) ? ms : null;
        }
        return null;
    }

    function formatShortDateStr(raw) {
        const s = String(raw || '').trim();
        if (!s || s === '-' || s === 'N/A') return '';
        const mt = s.match(/^(\d{4})[-/](\d{1,2})[-/](\d{1,2})/);
        if (mt) return `${mt[3].padStart(2, '0')}/${mt[2].padStart(2, '0')}/${mt[1].slice(-2)}`;
        return s.slice(0, 10);
    }

    // ----------------------------------------------------------------------
    // Gestión del modo de enfoque (Ambos / Solo Hándicap / Solo Over/Under)
    // ----------------------------------------------------------------------
    function normalizeLens(lens) {
        const v = String(lens || '').trim().toLowerCase();
        return VALID_LENSES.has(v) ? v : 'all';
    }

    function getMarketLens() {
        try {
            return normalizeLens(global.localStorage ? global.localStorage.getItem(LENS_STORAGE_KEY) : 'all');
        } catch (_) {
            return 'all';
        }
    }

    function applyMarketLensToDom(lens) {
        const cleanLens = normalizeLens(lens);
        if (typeof document !== 'undefined') {
            if (document.body) {
                document.body.setAttribute('data-market-lens', cleanLens);
            }
            document.querySelectorAll('[data-market-lens-btn]').forEach(btn => {
                const isActive = btn.getAttribute('data-market-lens-btn') === cleanLens;
                btn.classList.toggle('is-active', isActive);
                btn.setAttribute('aria-pressed', isActive ? 'true' : 'false');
            });
        }
        return cleanLens;
    }

    function setMarketLens(lens) {
        const cleanLens = normalizeLens(lens);
        try {
            if (global.localStorage) {
                global.localStorage.setItem(LENS_STORAGE_KEY, cleanLens);
            }
        } catch (_) {}
        return applyMarketLensToDom(cleanLens);
    }

    function isBoardExpanded() {
        try {
            return global.localStorage ? global.localStorage.getItem(BOARD_EXPANDED_KEY) === '1' : false;
        } catch (_) {
            return false;
        }
    }

    function applyBoardExpandedToDom(expanded) {
        const isOpen = Boolean(expanded);
        if (typeof document !== 'undefined') {
            document.querySelectorAll('.mkt-exec-board').forEach(board => {
                board.classList.toggle('is-collapsed', !isOpen);
            });
            document.querySelectorAll('[data-mkt-board-toggle]').forEach(btn => {
                btn.setAttribute('aria-expanded', isOpen ? 'true' : 'false');
                btn.textContent = isOpen ? 'Minimizar ▴' : 'Expandir ▾';
            });
        }
        return isOpen;
    }

    function setBoardExpanded(flag) {
        const isOpen = Boolean(flag);
        try {
            if (global.localStorage) {
                global.localStorage.setItem(BOARD_EXPANDED_KEY, isOpen ? '1' : '0');
            }
        } catch (_) {}
        return applyBoardExpandedToDom(isOpen);
    }

    function renderLensSwitchHtml(activeLens) {
        const lens = normalizeLens(activeLens || getMarketLens());
        const opts = [
            { id: 'all', label: 'Ambos' },
            { id: 'ah', label: '⚖️ Solo Hándicap' },
            { id: 'ou', label: '⚽ Solo Over/Under' },
        ];
        return `
            <div class="mkt-lens-switch" role="group" aria-label="Enfoque de mercado">
                ${opts.map(opt => `
                    <button type="button"
                        class="mkt-lens-btn ${lens === opt.id ? 'is-active' : ''}"
                        data-market-lens-btn="${opt.id}"
                        aria-pressed="${lens === opt.id ? 'true' : 'false'}">${opt.label}</button>
                `).join('')}
            </div>
        `;
    }

    function initMarketInteractions() {
        if (typeof document === 'undefined') return;
        const initLens = getMarketLens();
        if (document.body) {
            applyMarketLensToDom(initLens);
        } else {
            document.addEventListener('DOMContentLoaded', () => applyMarketLensToDom(getMarketLens()), { once: true });
        }

        if (global.__mktCtxDelegatedInit) return;
        global.__mktCtxDelegatedInit = true;

        document.addEventListener('click', ev => {
            const lensBtn = ev.target && typeof ev.target.closest === 'function'
                ? ev.target.closest('[data-market-lens-btn]')
                : null;
            if (lensBtn) {
                ev.preventDefault();
                ev.stopPropagation();
                setMarketLens(lensBtn.getAttribute('data-market-lens-btn'));
                return;
            }

            const boardToggleBtn = ev.target && typeof ev.target.closest === 'function'
                ? ev.target.closest('[data-mkt-board-toggle]')
                : null;
            if (boardToggleBtn) {
                ev.preventDefault();
                ev.stopPropagation();
                setBoardExpanded(!isBoardExpanded());
                return;
            }

            const crBulkStatsBtn = ev.target && typeof ev.target.closest === 'function'
                ? ev.target.closest('[data-mkt-cr-bulk-stats]')
                : null;
            if (crBulkStatsBtn) {
                ev.preventDefault();
                ev.stopPropagation();
                const box = crBulkStatsBtn.closest('.mkt-cr-box');
                if (!box) return;
                const body = box.querySelector('[data-mkt-cr-body="1"]');
                if (body && body.hasAttribute('hidden')) {
                    body.removeAttribute('hidden');
                    const crCb = box.querySelector('input[data-mkt-cr-toggle]');
                    if (crCb) {
                        crCb.checked = true;
                        crCb.closest('.mkt-cr-toggle-cb-wrap')?.classList.add('is-checked');
                    }
                }
                const btns = Array.from(box.querySelectorAll('.mkt-cr-match-row .pre-context-stats-btn, .mkt-cr-match-row .fc-pc-stats-btn'));
                if (!btns.length) return;
                const allActive = btns.every(b => b.classList.contains('is-active'));
                btns.forEach(b => {
                    const isActive = b.classList.contains('is-active');
                    if (allActive ? isActive : !isActive) {
                        b.click();
                    }
                });
                crBulkStatsBtn.classList.toggle('is-active', !allActive);
                return;
            }

            const readCrPairMatchMeta = (pairWrap, sideRole) => {
                const isHomeSide = sideRole === 'home';
                const tr = pairWrap.querySelector(`tr.mkt-cr-match-row[data-cr-side="${sideRole}"]`);
                const btn = tr ? tr.querySelector('.pre-context-stats-btn, .fc-pc-stats-btn') : null;
                const ds = btn ? btn.dataset : {};
                return {
                    matchId: String(ds.matchId || ds.mid || '').replace(/\D/g, ''),
                    parentMatchId: String(ds.parentMatchId || pairWrap.getAttribute('data-parent-match-id') || '').replace(/\D/g, ''),
                    rowHome: ds.rowHome || ds.home || '',
                    rowAway: ds.rowAway || ds.away || '',
                    date: ds.rowDate || ds.date || '',
                    score: ds.rowScore || ds.score || pairWrap.getAttribute(isHomeSide ? 'data-left-score' : 'data-right-score') || '',
                    ah: ds.rowAh || ds.ah || pairWrap.getAttribute(isHomeSide ? 'data-left-ah' : 'data-right-ah') || '',
                    ou: ds.rowOu || ds.ou || pairWrap.getAttribute(isHomeSide ? 'data-left-ou' : 'data-right-ou') || '',
                    homeRed: ds.rowHomeRed ?? ds.homeRed ?? '',
                    awayRed: ds.rowAwayRed ?? ds.awayRed ?? '',
                    teamName: pairWrap.getAttribute(isHomeSide ? 'data-home-name' : 'data-away-name') || (isHomeSide ? 'Local' : 'Visitante'),
                    rivalName: pairWrap.getAttribute('data-rival-name') || '',
                    teamIsHome: pairWrap.getAttribute(isHomeSide ? 'data-left-is-home' : 'data-right-is-home') === '1',
                };
            };

            const syncCrCompareAllBtnState = (box) => {
                if (!box) return;
                const allBtn = box.querySelector('[data-mkt-cr-cmp-all]');
                if (!allBtn) return;
                const wraps = Array.from(box.querySelectorAll('.mkt-cr-pair-wrap'));
                const allOpen = wraps.length > 0 && wraps.every(w => {
                    const d = w.querySelector('[data-mkt-cr-cmp-drawer="1"]');
                    return d && !d.hasAttribute('hidden');
                });
                allBtn.classList.toggle('is-active', allOpen);
            };

            const toggleCrPairStatsCompare = async (pairWrap, { forceOpen = false, forceReload = false } = {}) => {
                if (!pairWrap) return;
                const drawer = pairWrap.querySelector('[data-mkt-cr-cmp-drawer="1"]');
                const pairBtn = pairWrap.querySelector('[data-mkt-cr-cmp-pair="1"]');
                const box = pairWrap.closest('.mkt-cr-box');
                if (!drawer) return;

                const isCurrentlyOpen = !drawer.hasAttribute('hidden');
                if (isCurrentlyOpen && !forceOpen && !forceReload) {
                    drawer.setAttribute('hidden', '');
                    if (pairBtn) pairBtn.classList.remove('is-active');
                    syncCrCompareAllBtnState(box);
                    return;
                }

                drawer.removeAttribute('hidden');
                if (pairBtn) pairBtn.classList.add('is-active');
                syncCrCompareAllBtnState(box);

                if (drawer.dataset.loaded === '1' && !forceReload) {
                    return;
                }

                const leftMeta = readCrPairMatchMeta(pairWrap, 'home');
                const rightMeta = readCrPairMatchMeta(pairWrap, 'away');
                const rivalName = pairWrap.getAttribute('data-rival-name') || '';
                const r3Winner = pairWrap.getAttribute('data-r3-winner') || 'equal';

                drawer.innerHTML = `<div class="mkt-cr-cmp-loading"><i class="fa-solid fa-spinner fa-spin me-1"></i>Cargando y comparando stats de ${escHtml(shortTeamName(leftMeta.teamName, 14))} y ${escHtml(shortTeamName(rightMeta.teamName, 14))} vs ${escHtml(rivalName)}...</div>`;

                const settled = await Promise.allSettled([
                    fetchCrMatchStatsCached(leftMeta, forceReload),
                    fetchCrMatchStatsCached(rightMeta, forceReload),
                ]);

                if (!drawer.isConnected) return;

                const leftRes = settled[0].status === 'fulfilled'
                    ? { ok: true, data: settled[0].value }
                    : { ok: false, error: settled[0].reason?.message || 'Error al cargar stats' };
                const rightRes = settled[1].status === 'fulfilled'
                    ? { ok: true, data: settled[1].value }
                    : { ok: false, error: settled[1].reason?.message || 'Error al cargar stats' };

                drawer.dataset.loaded = (leftRes.ok || rightRes.ok) ? '1' : '0';
                drawer.innerHTML = renderCrStatsCompare3ColHtml(leftRes, rightRes, leftMeta, rightMeta, {
                    rivalName,
                    r3Winner,
                });
            };

            const crCmpPairBtn = ev.target && typeof ev.target.closest === 'function'
                ? ev.target.closest('[data-mkt-cr-cmp-pair]')
                : null;
            if (crCmpPairBtn) {
                ev.preventDefault();
                ev.stopPropagation();
                toggleCrPairStatsCompare(crCmpPairBtn.closest('.mkt-cr-pair-wrap'));
                return;
            }

            const crCmpCloseBtn = ev.target && typeof ev.target.closest === 'function'
                ? ev.target.closest('[data-mkt-cr-cmp-close]')
                : null;
            if (crCmpCloseBtn) {
                ev.preventDefault();
                ev.stopPropagation();
                const wrap = crCmpCloseBtn.closest('.mkt-cr-pair-wrap');
                const drawer = wrap ? wrap.querySelector('[data-mkt-cr-cmp-drawer="1"]') : null;
                const pairBtn = wrap ? wrap.querySelector('[data-mkt-cr-cmp-pair="1"]') : null;
                if (drawer) drawer.setAttribute('hidden', '');
                if (pairBtn) pairBtn.classList.remove('is-active');
                syncCrCompareAllBtnState(wrap ? wrap.closest('.mkt-cr-box') : null);
                return;
            }

            const crCmpRetryBtn = ev.target && typeof ev.target.closest === 'function'
                ? ev.target.closest('[data-mkt-cr-cmp-retry]')
                : null;
            if (crCmpRetryBtn) {
                ev.preventDefault();
                ev.stopPropagation();
                toggleCrPairStatsCompare(crCmpRetryBtn.closest('.mkt-cr-pair-wrap'), { forceOpen: true, forceReload: true });
                return;
            }

            const crCmpAllBtn = ev.target && typeof ev.target.closest === 'function'
                ? ev.target.closest('[data-mkt-cr-cmp-all]')
                : null;
            if (crCmpAllBtn) {
                ev.preventDefault();
                ev.stopPropagation();
                const box = crCmpAllBtn.closest('.mkt-cr-box');
                if (!box) return;
                const body = box.querySelector('[data-mkt-cr-body="1"]');
                if (body && body.hasAttribute('hidden')) {
                    body.removeAttribute('hidden');
                    const crCb = box.querySelector('input[data-mkt-cr-toggle]');
                    if (crCb) {
                        crCb.checked = true;
                        crCb.closest('.mkt-cr-toggle-cb-wrap')?.classList.add('is-checked');
                    }
                }
                const wraps = Array.from(box.querySelectorAll('.mkt-cr-pair-wrap'));
                if (!wraps.length) return;
                const allOpen = wraps.every(w => {
                    const d = w.querySelector('[data-mkt-cr-cmp-drawer="1"]');
                    return d && !d.hasAttribute('hidden');
                });
                if (allOpen) {
                    wraps.forEach(w => {
                        const d = w.querySelector('[data-mkt-cr-cmp-drawer="1"]');
                        const b = w.querySelector('[data-mkt-cr-cmp-pair="1"]');
                        if (d) d.setAttribute('hidden', '');
                        if (b) b.classList.remove('is-active');
                    });
                } else {
                    wraps.forEach(w => {
                        const d = w.querySelector('[data-mkt-cr-cmp-drawer="1"]');
                        if (d && d.hasAttribute('hidden')) {
                            toggleCrPairStatsCompare(w, { forceOpen: true });
                        }
                    });
                }
                syncCrCompareAllBtnState(box);
                return;
            }

            const toggleBtn = ev.target && typeof ev.target.closest === 'function'
                ? ev.target.closest('[data-mkt-detail-toggle]')
                : null;
            if (toggleBtn) {
                ev.preventDefault();
                ev.stopPropagation();
                const scope = toggleBtn.closest('.mkt-card, .mkt-team-ah-wrap, .mkt-team-ou-wrap, .mkt-cmp-section, .pre-context-summary, .pre-context-ou-summary');
                if (!scope) return;
                const drawer = scope.querySelector('[data-mkt-detail-panel="1"]');
                if (!drawer) return;
                const willOpen = drawer.hasAttribute('hidden');
                if (willOpen) drawer.removeAttribute('hidden');
                else drawer.setAttribute('hidden', '');
                toggleBtn.setAttribute('aria-expanded', willOpen ? 'true' : 'false');
                if (toggleBtn.classList.contains('mkt-mini-more-btn')) {
                    toggleBtn.textContent = willOpen ? '−' : '+';
                } else {
                    toggleBtn.textContent = willOpen ? 'Ocultar ▴' : 'Desglose ▾';
                }
            }
        });

        document.addEventListener('change', ev => {
            const crCb = ev.target && typeof ev.target.closest === 'function'
                ? ev.target.closest('input[data-mkt-cr-toggle]')
                : null;
            if (!crCb) return;
            const box = crCb.closest('.mkt-cr-box');
            const body = box ? box.querySelector('[data-mkt-cr-body="1"]') : null;
            if (!body) return;
            if (crCb.checked) {
                body.removeAttribute('hidden');
            } else {
                body.setAttribute('hidden', '');
            }
            crCb.closest('.mkt-cr-toggle-cb-wrap')?.classList.toggle('is-checked', crCb.checked);
        });
    }

    // ----------------------------------------------------------------------
    // Parsers O/U y Hándicap Asiático (convención NowGoal)
    // ----------------------------------------------------------------------
    function parseOuNum(raw) {
        if (raw === undefined || raw === null || typeof raw === 'boolean') return null;
        const s = String(raw).trim().replace(/,/g, '.');
        if (!s) return null;
        const up = s.toUpperCase();
        if (up === '-' || up === '?' || up === 'N/A' || up === 'NULL' || up === 'NONE' || up === 'UNDEFINED' || up === 'N/D') {
            return null;
        }
        if (s.includes('/')) {
            const parts = s.split('/').map(p => parseFloat(p.trim())).filter(n => Number.isFinite(n));
            if (!parts.length) return null;
            const avg = parts.reduce((acc, v) => acc + v, 0) / parts.length;
            return (Number.isFinite(avg) && avg > 0) ? avg : null;
        }
        const num = parseFloat(s);
        return (Number.isFinite(num) && num > 0) ? num : null;
    }

    function pickValidOu(...vals) {
        for (let i = 0; i < vals.length; i += 1) {
            const v = vals[i];
            const num = parseOuNum(v);
            if (num !== null) {
                return String(v).trim().replace(/,/g, '.');
            }
        }
        return '';
    }

    function parseAhNum(raw) {
        if (raw === undefined || raw === null || typeof raw === 'boolean') return null;
        let s = String(raw).trim().replace(/,/g, '.');
        if (!s) return null;
        // Limpiar símbolos visuales si llegan de un nodo de texto
        s = s.replace(/[✓✕=]/g, '').trim();
        if (!s) return null;
        const up = s.toUpperCase();
        if (up === '-' || up === '?' || up === 'N/A' || up === 'NULL' || up === 'NONE' || up === 'UNDEFINED' || up === 'N/D') {
            return null;
        }
        if (s.includes('/')) {
            const parts = s.split('/').map(p => parseFloat(p.trim())).filter(n => Number.isFinite(n));
            if (!parts.length) return null;
            if (parts.length === 2 && s.startsWith('-') && parts[1] > 0) {
                parts[1] = -Math.abs(parts[1]);
            }
            const avg = parts.reduce((acc, v) => acc + v, 0) / parts.length;
            return Number.isFinite(avg) ? Math.round(avg * 100) / 100 : null;
        }
        const num = parseFloat(s);
        return Number.isFinite(num) ? Math.round(num * 100) / 100 : null;
    }

    function pickValidAh(...vals) {
        for (let i = 0; i < vals.length; i += 1) {
            const v = vals[i];
            const num = parseAhNum(v);
            if (num !== null) {
                return String(v).trim().replace(/,/g, '.').replace(/[✓✕=]/g, '').trim();
            }
        }
        return '';
    }

    function parseScorePair(scoreStr) {
        const mt = String(scoreStr || '').trim().match(/^(\d+)\s*[-:]\s*(\d+)$/);
        if (!mt) return null;
        return { home: parseInt(mt[1], 10), away: parseInt(mt[2], 10) };
    }

    function parseGoalsTotal(scoreStr) {
        const sc = parseScorePair(scoreStr);
        return sc ? (sc.home + sc.away) : null;
    }

    // ----------------------------------------------------------------------
    // Helpers de clúster y evaluación Over/Under
    // ----------------------------------------------------------------------
    function getOuCluster(rawOu) {
        const num = parseOuNum(rawOu);
        if (num === null || num <= 0) return null;
        const v = Math.round(num * 100) / 100;
        const base = Math.floor(v + 1e-6);
        const dec = Math.round((v - base) * 100) / 100;
        if (dec >= 0.24 && dec <= 0.76) {
            const b = base + 0.5;
            return {
                num: v,
                bucket: b,
                shortLabel: `~${b}`,
                rangeLabel: `${base + 0.25}/${b}/${base + 0.75}`,
                goalsToWin: base + 1,
                isHalfCluster: true,
            };
        }
        if (dec < 0.24) {
            return {
                num: v,
                bucket: base,
                shortLabel: String(base),
                rangeLabel: String(base),
                goalsToWin: base + 1,
                isHalfCluster: false,
            };
        }
        const nextBase = base + 1;
        return {
            num: v,
            bucket: nextBase,
            shortLabel: String(nextBase),
            rangeLabel: String(nextBase),
            goalsToWin: nextBase + 1,
            isHalfCluster: false,
        };
    }

    function evalOuOutcome(scoreStr, ouRaw) {
        const totalGoals = parseGoalsTotal(scoreStr);
        const ouNum = parseOuNum(ouRaw);
        if (totalGoals === null || ouNum === null) {
            return { totalGoals, ouNum, code: null, diff: null };
        }
        const diff = Math.round((totalGoals - ouNum) * 100) / 100;
        if (diff > 0.01) return { totalGoals, ouNum, code: 'OVER', diff };
        if (diff < -0.01) return { totalGoals, ouNum, code: 'UNDER', diff };
        return { totalGoals, ouNum, code: 'PUSH', diff: 0 };
    }

    // ----------------------------------------------------------------------
    // Helpers de clúster y evaluación Hándicap Asiático
    // exigNum = teamIsHome ? ahNum : -ahNum (>0 = Favorito da goles, <0 = Recibe goles)
    // ----------------------------------------------------------------------
    function getAhCluster(exigNum) {
        if (exigNum === null || exigNum === undefined || !Number.isFinite(exigNum)) return null;
        if (Math.abs(exigNum) < 0.01) {
            return {
                key: '0',
                role: 'DNB',
                sign: 0,
                bucket: 0,
                shortLabel: 'AH 0',
                rangeLabel: '0 (Sin ventaja)',
            };
        }
        const role = exigNum > 0 ? 'FAV' : 'DOG';
        const sign = exigNum > 0 ? 1 : -1;
        const absV = Math.abs(exigNum);
        if (absV >= 0.20 && absV <= 0.80) {
            return {
                key: `${role}_Q1`,
                role,
                sign,
                bucket: sign * 0.5,
                shortLabel: role === 'FAV' ? 'Fav -0.25/-0.75' : 'Dog +0.25/+0.75',
                rangeLabel: `${role === 'FAV' ? '-' : '+'}0.25/0.5/0.75`,
            };
        }
        if (absV >= 0.90 && absV <= 1.35) {
            return {
                key: `${role}_Q2`,
                role,
                sign,
                bucket: sign * 1.0,
                shortLabel: role === 'FAV' ? 'Fav -1/-1.25' : 'Dog +1/+1.25',
                rangeLabel: `${role === 'FAV' ? '-' : '+'}1.0/1.25`,
            };
        }
        if (absV >= 1.40 && absV <= 1.85) {
            return {
                key: `${role}_Q3`,
                role,
                sign,
                bucket: sign * 1.5,
                shortLabel: role === 'FAV' ? 'Fav -1.5/-1.75' : 'Dog +1.5/+1.75',
                rangeLabel: `${role === 'FAV' ? '-' : '+'}1.25/1.5/1.75`,
            };
        }
        return {
            key: `${role}_HI_${Math.round(absV * 4)}`,
            role,
            sign,
            bucket: sign * absV,
            shortLabel: role === 'FAV' ? `Fav -${fmtAvg(absV)}` : `Dog +${fmtAvg(absV)}`,
            rangeLabel: `${role === 'FAV' ? '-' : '+'}${fmtAvg(absV)}±0.25`,
        };
    }

    function isSameAhCluster(cA, cB, exigA, exigB) {
        if (!cA || !cB) return false;
        if (cA.role !== cB.role) return false;
        if (cA.role === 'DNB') return true;
        if (!cA.key.includes('_HI_') && !cB.key.includes('_HI_')) {
            return cA.key === cB.key;
        }
        if (exigA === null || exigB === null) return false;
        return Math.abs(Math.abs(exigA) - Math.abs(exigB)) <= 0.255;
    }

    function evalAhOutcome(gf, ga, exigNum) {
        if (gf === null || ga === null || exigNum === null || !Number.isFinite(exigNum)) {
            return { valid: false, code: null, isCover: false, isFail: false, isPush: false, margin: null, wdl: null, wdlRank: null, ahRank: null };
        }
        const wdl = gf > ga ? 'W' : (gf < ga ? 'L' : 'D');
        const wdlRank = wdl === 'W' ? 2 : (wdl === 'D' ? 1 : 0);
        const margin = Math.round(((gf - ga) - exigNum) * 100) / 100;
        if (margin > 0.01) {
            const isHalf = margin <= 0.30;
            return {
                valid: true,
                code: isHalf ? 'HALF_WIN' : 'COVER',
                isCover: true,
                isFail: false,
                isPush: false,
                margin,
                wdl,
                wdlRank,
                ahRank: isHalf ? 3 : 4,
            };
        }
        if (margin < -0.01) {
            const isHalf = margin >= -0.30;
            return {
                valid: true,
                code: isHalf ? 'HALF_LOSS' : 'NO_COVER',
                isCover: false,
                isFail: true,
                isPush: false,
                margin,
                wdl,
                wdlRank,
                ahRank: isHalf ? 1 : 0,
            };
        }
        return {
            valid: true,
            code: 'PUSH',
            isCover: false,
            isFail: false,
            isPush: true,
            margin: 0,
            wdl,
            wdlRank,
            ahRank: 2,
        };
    }

    function formatTeamExigLabel(exigNum) {
        if (exigNum === null || exigNum === undefined || !Number.isFinite(exigNum)) return 'N/D';
        if (Math.abs(exigNum) < 0.01) return 'AH 0';
        if (exigNum > 0) return `Fav -${fmtAvg(exigNum)}`;
        return `Recibe +${fmtAvg(Math.abs(exigNum))}`;
    }

    function formatMatchAhHeader(rawNowgoalAh, homeName, awayName) {
        const ah = parseAhNum(rawNowgoalAh);
        if (ah === null) return '';
        if (Math.abs(ah) < 0.01) return 'AH 0 (DNB)';
        const favName = ah > 0 ? shortTeamName(homeName || 'Local', 13) : shortTeamName(awayName || 'Visitante', 13);
        const rawDisp = ah > 0 ? `+${fmtAvg(ah)}` : fmtAvg(ah);
        return `AH ${rawDisp} · Fav ${favName}`;
    }

    // ----------------------------------------------------------------------
    // Análisis O/U por equipo (push-aware + última previa con rol)
    // ----------------------------------------------------------------------
    function analyzeTeamOuRows(rows, targetOuRaw = '') {
        const safeRows = Array.isArray(rows) ? rows : [];
        const targetCluster = getOuCluster(targetOuRaw);
        const targetNum = targetCluster ? targetCluster.num : null;
        const rawTargetClean = pickValidOu(targetOuRaw);
        const targetDisplay = rawTargetClean || (targetNum !== null ? fmtAvg(targetNum) : '');

        let totalScored = 0;
        let goalsSum = 0;
        let ouKnownCount = 0;
        let ouScoredCount = 0;
        let ouSum = 0;
        let ouScoredSum = 0;
        let loadingCount = 0;

        let ownOver = 0;
        let ownUnder = 0;
        let ownPush = 0;

        let sameCount = 0;
        let sameOver = 0;
        let sameUnder = 0;
        let samePush = 0;
        let sameGoalsSum = 0;

        let otherCount = 0;
        let otherOverToday = 0;
        let otherOuSum = 0;
        let otherLowerCount = 0;
        let otherLowerOver = 0;
        let otherHigherCount = 0;
        let otherHigherOver = 0;

        let noOuCount = 0;
        let noOuOverToday = 0;

        let totalOverToday = 0;
        let totalUnderToday = 0;
        let totalPushToday = 0;

        let lastMatch = null;

        safeRows.forEach(row => {
            if (!row) return;
            if (row.isLoading) loadingCount += 1;
            const totalGoals = parseGoalsTotal(row.score);
            const rowCluster = getOuCluster(row.ou);

            if (rowCluster) {
                ouKnownCount += 1;
                ouSum += rowCluster.num;
            }
            if (totalGoals === null) return;

            totalScored += 1;
            goalsSum += totalGoals;

            if (rowCluster) {
                ouScoredCount += 1;
                ouScoredSum += rowCluster.num;
                if (totalGoals > rowCluster.num + 0.01) ownOver += 1;
                else if (totalGoals < rowCluster.num - 0.01) ownUnder += 1;
                else ownPush += 1;
            }

            if (!lastMatch) {
                const refLine = rowCluster ? rowCluster.num : targetNum;
                let ouCode = null;
                if (refLine !== null) {
                    if (totalGoals > refLine + 0.01) ouCode = 'O';
                    else if (totalGoals < refLine - 0.01) ouCode = 'U';
                    else ouCode = '=';
                }
                const rowIsHome = row.teamIsHome !== undefined ? Boolean(row.teamIsHome) : true;
                const rowAhNum = parseAhNum(row.ah);
                const rowExig = rowAhNum !== null ? Math.round((rowIsHome ? rowAhNum : -rowAhNum) * 100) / 100 : null;
                lastMatch = {
                    score: row.score || '',
                    goals: totalGoals,
                    ou: rowCluster ? (pickValidOu(row.ou) || fmtAvg(rowCluster.num)) : '',
                    ouNum: rowCluster ? rowCluster.num : null,
                    ah: pickValidAh(row.ah),
                    rowExig,
                    prevRole: getRoleTag(rowExig),
                    ouCode,
                    ouOwnUsed: Boolean(rowCluster),
                };
            }

            if (targetNum !== null && targetCluster) {
                const beatsToday = totalGoals > targetNum + 0.01;
                const underToday = totalGoals < targetNum - 0.01;

                if (beatsToday) totalOverToday += 1;
                else if (underToday) totalUnderToday += 1;
                else totalPushToday += 1;

                if (rowCluster && Math.abs(rowCluster.bucket - targetCluster.bucket) < 0.01) {
                    sameCount += 1;
                    sameGoalsSum += totalGoals;
                    if (beatsToday) sameOver += 1;
                    else if (underToday) sameUnder += 1;
                    else samePush += 1;
                } else if (rowCluster) {
                    otherCount += 1;
                    otherOuSum += rowCluster.num;
                    if (beatsToday) otherOverToday += 1;
                    if (rowCluster.bucket < targetCluster.bucket) {
                        otherLowerCount += 1;
                        if (beatsToday) otherLowerOver += 1;
                    } else {
                        otherHigherCount += 1;
                        if (beatsToday) otherHigherOver += 1;
                    }
                } else {
                    noOuCount += 1;
                    if (beatsToday) noOuOverToday += 1;
                }
            }
        });

        const avgOu = ouKnownCount > 0 ? (ouSum / ouKnownCount) : null;
        const avgScoredOu = ouScoredCount > 0 ? (ouScoredSum / ouScoredCount) : avgOu;
        const avgGoals = totalScored > 0 ? (goalsSum / totalScored) : null;
        const expRealDiff = (avgGoals !== null && avgScoredOu !== null)
            ? Math.round((avgGoals - avgScoredOu) * 100) / 100
            : null;
        const todayVsHab = (targetNum !== null && avgOu !== null)
            ? Math.round((targetNum - avgOu) * 100) / 100
            : null;

        const ownDecided = ownOver + ownUnder;
        const ownOverPct = ownDecided > 0 ? Math.round((ownOver / ownDecided) * 100) : null;
        const netOwn = ownOver - ownUnder;
        const netOwnSign = ownDecided > 0 ? (netOwn > 0 ? '+' : (netOwn < 0 ? '-' : '=')) : '';

        const sameDecided = sameOver + sameUnder;
        const sameOverPct = sameDecided > 0 ? Math.round((sameOver / sameDecided) * 100) : null;
        const sameGoalsAvg = sameCount > 0 ? (sameGoalsSum / sameCount) : null;

        const totalDecidedToday = totalOverToday + totalUnderToday;
        const totalOverTodayPct = totalScored > 0 ? Math.round((totalOverToday / totalScored) * 100) : null;
        const totalOverDecidedPct = totalDecidedToday > 0 ? Math.round((totalOverToday / totalDecidedToday) * 100) : null;
        const netToday = totalOverToday - totalUnderToday;
        const netTodaySign = totalDecidedToday > 0 ? (netToday > 0 ? '+' : (netToday < 0 ? '-' : '=')) : '';

        return {
            rowCount: safeRows.length,
            targetCluster,
            targetNum,
            targetDisplay,
            totalScored,
            avgGoals,
            ouKnownCount,
            ouScoredCount,
            avgOu,
            avgScoredOu,
            expRealDiff,
            todayVsHab,
            loadingCount,
            ownOver,
            ownUnder,
            ownPush,
            ownDecided,
            ownOverPct,
            netOwn,
            netOwnSign,
            sameCount,
            sameOver,
            sameUnder,
            samePush,
            sameDecided,
            sameOverPct,
            sameGoalsAvg,
            otherCount,
            otherOverToday,
            otherOuAvg: otherCount > 0 ? (otherOuSum / otherCount) : null,
            otherLowerCount,
            otherLowerOver,
            otherHigherCount,
            otherHigherOver,
            noOuCount,
            noOuOverToday,
            totalOverToday,
            totalUnderToday,
            totalPushToday,
            totalDecidedToday,
            totalOverTodayPct,
            totalOverDecidedPct,
            netToday,
            netTodaySign,
            lastMatch,
        };
    }

    // ----------------------------------------------------------------------
    // Análisis Hándicap Asiático por equipo (push-aware + última previa con rol)
    // ----------------------------------------------------------------------
    function analyzeTeamAhRows(rows, targetNowgoalAhRaw = '', sideRole = 'home') {
        const safeRows = Array.isArray(rows) ? rows : [];
        const targetAhNum = parseAhNum(targetNowgoalAhRaw);
        const todayExig = targetAhNum !== null
            ? Math.round((sideRole === 'away' ? -targetAhNum : targetAhNum) * 100) / 100
            : null;
        const todayCluster = getAhCluster(todayExig);
        const todayRole = getRoleTag(todayExig);

        let wins = 0;
        let draws = 0;
        let losses = 0;
        let win2plus = 0;
        let loss2plus = 0;
        let scoredCount = 0;
        let gfSum = 0;
        let gaSum = 0;

        let ahKnownCount = 0;
        let ahScoredCount = 0;
        let exigSum = 0;
        let residualSum = 0;

        let ownCover = 0;
        let ownFail = 0;
        let ownPush = 0;

        let favCount = 0;
        let favCover = 0;
        let dogCount = 0;
        let dogCover = 0;
        let dnbCount = 0;
        let dnbCover = 0;

        let sameCount = 0;
        let sameCover = 0;
        let sameFail = 0;
        let samePush = 0;

        let simTodayTotal = 0;
        let simTodayCover = 0;
        let simTodayFail = 0;
        let simTodayPush = 0;

        let lastMatch = null;

        safeRows.forEach(row => {
            if (!row) return;
            const rowIsHome = row.teamIsHome !== undefined ? Boolean(row.teamIsHome) : (sideRole !== 'away');
            let gf = Number.isFinite(row.gf) ? row.gf : null;
            let ga = Number.isFinite(row.ga) ? row.ga : null;
            if (gf === null || ga === null) {
                const sc = parseScorePair(row.score);
                if (sc) {
                    gf = rowIsHome ? sc.home : sc.away;
                    ga = rowIsHome ? sc.away : sc.home;
                }
            }

            if (gf !== null && ga !== null) {
                scoredCount += 1;
                gfSum += gf;
                gaSum += ga;
                if (gf > ga) {
                    wins += 1;
                    if ((gf - ga) >= 2) win2plus += 1;
                } else if (gf < ga) {
                    losses += 1;
                    if ((ga - gf) >= 2) loss2plus += 1;
                } else {
                    draws += 1;
                }
            }

            const rowAhNum = parseAhNum(row.ah);
            const rowExig = rowAhNum !== null
                ? Math.round((rowIsHome ? rowAhNum : -rowAhNum) * 100) / 100
                : null;

            if (rowExig !== null) {
                ahKnownCount += 1;
                exigSum += rowExig;
            }

            let ownEv = null;
            if (rowExig !== null && gf !== null && ga !== null) {
                ownEv = evalAhOutcome(gf, ga, rowExig);
                if (ownEv.valid) {
                    ahScoredCount += 1;
                    residualSum += ownEv.margin;
                    if (ownEv.isCover) ownCover += 1;
                    else if (ownEv.isPush) ownPush += 1;
                    else ownFail += 1;

                    if (rowExig > 0.01) {
                        favCount += 1;
                        if (ownEv.isCover) favCover += 1;
                    } else if (rowExig < -0.01) {
                        dogCount += 1;
                        if (ownEv.isCover) dogCover += 1;
                    } else {
                        dnbCount += 1;
                        if (ownEv.isCover) dnbCover += 1;
                    }

                    if (todayCluster) {
                        const rowCluster = getAhCluster(rowExig);
                        if (isSameAhCluster(rowCluster, todayCluster, rowExig, todayExig)) {
                            sameCount += 1;
                            if (ownEv.isCover) sameCover += 1;
                            else if (ownEv.isPush) samePush += 1;
                            else sameFail += 1;
                        }
                    }
                }
            }

            if (!lastMatch && gf !== null && ga !== null) {
                lastMatch = {
                    score: row.score || '',
                    gf,
                    ga,
                    wdl: gf > ga ? 'G' : (gf < ga ? 'P' : 'E'),
                    ah: pickValidAh(row.ah),
                    rowExig,
                    prevRole: getRoleTag(rowExig),
                    ahCode: (ownEv && ownEv.valid) ? (ownEv.isCover ? '✓' : (ownEv.isPush ? '=' : '✕')) : null,
                };
            }

            if (todayExig !== null && gf !== null && ga !== null) {
                const simEv = evalAhOutcome(gf, ga, todayExig);
                if (simEv.valid) {
                    simTodayTotal += 1;
                    if (simEv.isCover) simTodayCover += 1;
                    else if (simEv.isPush) simTodayPush += 1;
                    else simTodayFail += 1;
                }
            }
        });

        const avgGf = scoredCount > 0 ? (gfSum / scoredCount) : null;
        const avgGa = scoredCount > 0 ? (gaSum / scoredCount) : null;
        const avgGoalDiff = scoredCount > 0 ? ((gfSum - gaSum) / scoredCount) : null;
        const avgExig = ahKnownCount > 0 ? (Math.round((exigSum / ahKnownCount) * 100) / 100) : null;
        const avgResidual = ahScoredCount > 0 ? (Math.round((residualSum / ahScoredCount) * 100) / 100) : null;
        const todayVsHab = (todayExig !== null && avgExig !== null)
            ? (Math.round((todayExig - avgExig) * 100) / 100)
            : null;

        const ownCoverPct = ahScoredCount > 0 ? Math.round((ownCover / ahScoredCount) * 100) : null;
        const ownDecided = ownCover + ownFail;
        const ownDecidedPct = ownDecided > 0 ? Math.round((ownCover / ownDecided) * 100) : null;
        const netOwn = ownCover - ownFail;
        const netOwnSign = ownDecided > 0 ? (netOwn > 0 ? '+' : (netOwn < 0 ? '-' : '=')) : '';

        const sameDecided = sameCover + sameFail;
        const sameCoverPct = sameCount > 0 ? Math.round((sameCover / sameCount) * 100) : null;
        const sameDecidedPct = sameDecided > 0 ? Math.round((sameCover / sameDecided) * 100) : null;

        const simTodayDecided = simTodayCover + simTodayFail;
        const simTodayCoverPct = simTodayTotal > 0 ? Math.round((simTodayCover / simTodayTotal) * 100) : null;
        const simTodayDecidedPct = simTodayDecided > 0 ? Math.round((simTodayCover / simTodayDecided) * 100) : null;

        const winRatio = scoredCount > 0 ? (wins / scoredCount) : null;
        const drawRatio = scoredCount > 0 ? (draws / scoredCount) : null;
        const lossRatio = scoredCount > 0 ? (losses / scoredCount) : null;
        const win2Ratio = scoredCount > 0 ? (win2plus / scoredCount) : null;
        const loss2Ratio = scoredCount > 0 ? (loss2plus / scoredCount) : null;

        return {
            rowCount: safeRows.length,
            sideRole,
            targetAhNum,
            todayExig,
            todayCluster,
            todayRole,
            wins,
            draws,
            losses,
            win2plus,
            loss2plus,
            winRatio,
            drawRatio,
            lossRatio,
            win2Ratio,
            loss2Ratio,
            scoredCount,
            avgGf,
            avgGa,
            avgGoalDiff,
            ahKnownCount,
            ahScoredCount,
            avgExig,
            avgResidual,
            todayVsHab,
            ownCover,
            ownFail,
            ownPush,
            ownDecided,
            ownCoverPct,
            ownDecidedPct,
            netOwn,
            netOwnSign,
            favCount,
            favCover,
            dogCount,
            dogCover,
            dnbCount,
            dnbCover,
            sameCount,
            sameCover,
            sameFail,
            samePush,
            sameDecided,
            sameCoverPct,
            sameDecidedPct,
            simTodayTotal,
            simTodayCover,
            simTodayFail,
            simTodayPush,
            simTodayDecided,
            simTodayCoverPct,
            simTodayDecidedPct,
            lastMatch,
        };
    }

    // ----------------------------------------------------------------------
    // Tiras limpias y legibles por equipo encima de cada tabla (nulos separados)
    // ----------------------------------------------------------------------
    function buildTeamAhSummaryHtml(rows, targetNowgoalAhRaw = '', sideRole = 'home', opts = {}) {
        const st = analyzeTeamAhRows(rows, targetNowgoalAhRaw, sideRole);
        if (!st.scoredCount && !st.ahKnownCount) return '';

        const netSign = fmtNetSignOnly(st.ownCover, st.ownFail, st.ownDecided);
        const covPctDec = st.ownDecidedPct !== null ? st.ownDecidedPct : st.ownCoverPct;
        const coverTone = st.ahScoredCount > 0
            ? ((st.netOwn > 0 || (covPctDec ?? 0) >= 60) ? 'is-pos' : ((st.netOwn < 0 || (covPctDec ?? 100) <= 35) ? 'is-neg' : ''))
            : 'is-muted';

        const simNet = st.simTodayCover - st.simTodayFail;
        const simTone = st.simTodayTotal > 0
            ? ((simNet > 0 || (st.simTodayDecidedPct ?? 0) >= 60) ? 'is-pos' : ((simNet < 0 || (st.simTodayDecidedPct ?? 100) <= 35) ? 'is-neg' : ''))
            : 'is-muted';

        const sameTone = st.sameCount > 0
            ? ((st.sameDecidedPct ?? st.sameCoverPct ?? 0) >= 60 ? 'is-pos' : ((st.sameDecidedPct ?? st.sameCoverPct ?? 100) <= 35 ? 'is-neg' : ''))
            : 'is-muted';

        const sameText = st.sameCount > 0
            ? `${st.sameCover}/${st.sameCount}${st.samePush ? ` (${st.samePush} nulo)` : ''}`
            : '0';

        const gfGaMeta = st.scoredCount > 0
            ? `<span class="mkt-inline-muted" title="Media de goles a favor y en contra por partido">(GF ${fmtAvg(st.avgGf)} · GC ${fmtAvg(st.avgGa)})</span>`
            : '';

        const extraItems = [];
        if (st.avgExig !== null) {
            extraItems.push(`<span>AH habitual: <strong>${escHtml(formatTeamExigLabel(st.avgExig))}</strong></span>`);
        }
        if (st.avgResidual !== null) {
            const resCls = st.avgResidual >= 0.20 ? 'is-pos' : (st.avgResidual <= -0.20 ? 'is-neg' : '');
            extraItems.push(`<span class="${resCls}">Margen vs línea: <strong>${escHtml(fmtSigned(st.avgResidual))}g</strong></span>`);
        }
        if (st.todayExig !== null && st.todayVsHab !== null) {
            let gapLabel = 'en rango';
            if (st.todayVsHab >= 0.25) gapLabel = `↑ más exigido (${fmtSigned(st.todayVsHab)})`;
            else if (st.todayVsHab <= -0.25) gapLabel = `↓ más aliviado (${fmtSigned(st.todayVsHab)})`;
            extraItems.push(`<span>Hoy (${escHtml(formatTeamExigLabel(st.todayExig))}): <strong>${escHtml(gapLabel)}</strong></span>`);
        }
        if (st.favCount > 0) extraItems.push(`<span>Como Fav: <strong>${st.favCover}/${st.favCount}</strong></span>`);
        if (st.dogCount > 0) extraItems.push(`<span>Como No Fav: <strong>${st.dogCover}/${st.dogCount}</strong></span>`);
        if (st.dnbCount > 0) extraItems.push(`<span>En AH 0: <strong>${st.dnbCover}/${st.dnbCount}</strong></span>`);

        const ahCoverTip = `Cobertura de su propia línea AH: ${st.ownCover} cubre · ${st.ownPush} nulo · ${st.ownFail} falla${netSign ? ` ${netSign}` : ''}${st.avgResidual !== null ? ` · Margen ${fmtSigned(st.avgResidual)}g` : ''}`;
        const sameHaTip = st.todayCluster
            ? `Mismo rango AH (${st.todayCluster.rangeLabel}): ${st.sameCover} cubre · ${st.samePush} nulo · ${st.sameFail} falla`
            : 'Partidos visibles con el mismo rango AH actual';
        const todaySimTip = st.todayExig !== null
            ? `Simulación frente a la exigencia de hoy (${formatTeamExigLabel(st.todayExig)}): ${st.simTodayCover} cubre · ${st.simTodayPush} nulo · ${st.simTodayFail} falla`
            : '';

        const ownPushPart = st.ownPush > 0 ? ` (${st.ownPush} nulo${st.ownPush > 1 ? 's' : ''})` : '';
        const hoySimStr = st.simTodayPush > 0
            ? `${st.simTodayCover}/${st.simTodayTotal} (${st.simTodayPush} nulo)`
            : `${st.simTodayCover}/${st.simTodayTotal}`;

        const mainRowHtml = `
            <div class="mkt-team-row">
                <div class="pre-summary-group mkt-wdl-group">
                    <span class="is-win" data-summary-result="W">V ${st.wins}</span>
                    <span class="is-draw" data-summary-result="D">E ${st.draws}</span>
                    <span class="is-loss" data-summary-result="L">D ${st.losses}</span>
                    ${gfGaMeta}
                </div>
                <div class="pre-summary-group mkt-ah-inline-part">
                    <span class="mkt-inline-label">⚖️ AH:</span>
                    <span class="mkt-inline-stat ${coverTone}" data-summary-ah-cover="1" title="${escHtml(ahCoverTip)}">
                        Cubre <strong>${st.ownCover}/${st.ahScoredCount}</strong>${escHtml(ownPushPart)}${netSign ? ` <strong>${escHtml(netSign)}</strong>` : ''}
                    </span>
                    ${st.todayExig !== null ? `<span class="mkt-dot">·</span><span class="mkt-inline-stat ${simTone}" title="${escHtml(todaySimTip)}">Hoy <strong>${escHtml(hoySimStr)}</strong></span>` : ''}
                    <span class="mkt-dot">·</span>
                    <span class="mkt-inline-stat ${sameTone}" data-summary-same-ha="1" title="${escHtml(sameHaTip)}">Mismo AH: <strong>${escHtml(sameText)}</strong></span>
                    ${extraItems.length ? `<button type="button" class="mkt-mini-more-btn" data-mkt-detail-toggle="1" aria-expanded="false" title="Ver desglose AH">+</button>` : ''}
                </div>
            </div>
        `;

        const extraHtml = extraItems.length
            ? `<div class="mkt-team-extra mkt-ah-inline-part" data-mkt-detail-panel="1" hidden>${extraItems.join('<span class="mkt-dot">·</span>')}</div>`
            : '';

        return `${mainRowHtml}${extraHtml}`;
    }

    function buildTeamOuSummaryHtml(rows, targetOuRaw = '', opts = {}) {
        const st = analyzeTeamOuRows(rows, targetOuRaw);
        if (!st.totalScored && !st.ouKnownCount && !st.loadingCount) return '';

        const avgOuStr = fmtAvg(st.avgOu);
        const avgGoalsStr = fmtAvg(st.avgGoals);
        const expOuStr = fmtAvg(st.avgScoredOu);
        const loadingBadge = st.loadingCount > 0
            ? `<span class="ou-sum-loading" title="Cargando líneas O/U...">···</span>`
            : '';

        if (!st.targetCluster || st.targetNum === null) {
            const targetPillText = opts.parentLoading ? 'O/U ···' : 'O/U';
            const expCls = st.expRealDiff !== null
                ? (st.expRealDiff >= 0.25 ? 'is-pos' : (st.expRealDiff <= -0.25 ? 'is-neg' : ''))
                : '';
            const netOwnSign = fmtNetSignOnly(st.ownOver, st.ownUnder, st.ownDecided);
            const ownPushTxt = st.ownPush > 0 ? ` · ${st.ownPush} nulo${st.ownPush > 1 ? 's' : ''}` : '';
            const extraNoTarget = [];
            if (st.ouKnownCount > 0) extraNoTarget.push(`<span>Ø Habitual: <strong>${avgOuStr}</strong></span>`);
            if (st.ouScoredCount > 0) extraNoTarget.push(`<span>Su línea: <strong>${st.ownOver} Over · ${st.ownPush} nulo · ${st.ownUnder} Under</strong></span>`);
            return `
                <div class="mkt-team-row">
                    <div class="mkt-inline-flow">
                        <span class="mkt-inline-label">⚽ ${escHtml(targetPillText)}:</span>
                        ${st.avgGoals !== null ? `<span class="mkt-inline-stat ${expCls}">Media <strong>${avgGoalsStr}g</strong>${st.ouKnownCount > 0 ? ` <span class="mkt-sub-muted">(esp. ${expOuStr})</span>` : ''}</span>` : ''}
                        ${st.ouScoredCount > 0 ? `<span class="mkt-dot">·</span><span class="mkt-inline-stat">Su línea <strong>${st.ownOver}/${st.ouScoredCount} Over</strong>${escHtml(ownPushTxt)}${netOwnSign ? ` <strong>${escHtml(netOwnSign)}</strong>` : ''}</span>` : ''}
                        ${loadingBadge}
                    </div>
                    ${extraNoTarget.length ? `<button type="button" class="mkt-mini-more-btn" data-mkt-detail-toggle="1" aria-expanded="false" title="Ver desglose O/U">+</button>` : ''}
                </div>
                ${extraNoTarget.length ? `<div class="mkt-team-extra" data-mkt-detail-panel="1" hidden>${extraNoTarget.join('<span class="mkt-dot">·</span>')}</div>` : ''}
            `;
        }

        const netTodaySign = fmtNetSignOnly(st.totalOverToday, st.totalUnderToday, st.totalDecidedToday);
        const totalCls = st.totalDecidedToday > 0
            ? ((st.netToday > 0 || (st.totalOverDecidedPct ?? 0) >= 60) ? 'is-pos' : ((st.netToday < 0 || (st.totalOverDecidedPct ?? 100) <= 35) ? 'is-neg' : ''))
            : 'is-muted';

        const expCls = st.expRealDiff !== null
            ? (st.expRealDiff >= 0.25 ? 'is-pos' : (st.expRealDiff <= -0.25 ? 'is-neg' : ''))
            : '';

        const simCls = st.sameCount > 0 && st.sameOverPct !== null
            ? (st.sameOverPct >= 60 ? 'is-pos' : (st.sameOverPct <= 35 ? 'is-neg' : ''))
            : 'is-muted';

        const simText = st.sameCount > 0
            ? (st.samePush > 0
                ? `${st.sameOver}/${st.sameCount} Over (${st.samePush} nulo)`
                : `${st.sameOver}/${st.sameCount} Over`)
            : `0/${st.ouKnownCount}`;

        const extraItems = [];
        if (st.ouKnownCount > 0 && st.todayVsHab !== null) {
            let habTxt = `en rango (${avgOuStr})`;
            let habCls = '';
            if (st.todayVsHab >= 0.30) { habTxt = `↑ exigente (${fmtSigned(st.todayVsHab)} vs ${avgOuStr})`; habCls = 'is-warn'; }
            else if (st.todayVsHab <= -0.30) { habTxt = `↓ accesible (${fmtSigned(st.todayVsHab)} vs ${avgOuStr})`; habCls = 'is-pos'; }
            else if (Math.abs(st.todayVsHab) >= 0.15) { habTxt = `${fmtSigned(st.todayVsHab)} vs ${avgOuStr}`; }
            extraItems.push(`<span class="${habCls}">Hoy vs Habitual: <strong>${escHtml(habTxt)}</strong></span>`);
        }
        if (st.ouScoredCount > 0) {
            extraItems.push(`<span>Propia línea: <strong>${st.ownOver} Over · ${st.ownPush} nulo · ${st.ownUnder} Under</strong></span>`);
        }
        if (st.otherCount > 0) {
            extraItems.push(`<span>Otras (${fmtAvg(st.otherOuAvg)}): <strong>&gt;${escHtml(st.targetDisplay)} ${st.otherOverToday}/${st.otherCount}</strong></span>`);
        }
        if (st.noOuCount > 0) {
            extraItems.push(`<span>Sin O/U: <strong>&gt;${escHtml(st.targetDisplay)} ${st.noOuOverToday}/${st.noOuCount}</strong></span>`);
        }

        const totalTip = `Frente a O/U ${st.targetDisplay}: ${st.totalOverToday} Over · ${st.totalPushToday} nulo · ${st.totalUnderToday} Under${netTodaySign ? ` ${netTodaySign}` : ''}`;
        const expTip = st.expRealDiff !== null
            ? `Media real ${avgGoalsStr}g vs Ø línea ${expOuStr} (${fmtSigned(st.expRealDiff)}g)`
            : `Media real: ${avgGoalsStr}g`;
        const simTip = `Líneas similares (${st.targetCluster.rangeLabel}): ${st.sameOver} Over · ${st.samePush} nulo · ${st.sameUnder} Under${st.sameGoalsAvg !== null ? ` · Ø ${fmtAvg(st.sameGoalsAvg)}g` : ''}`;
        const pushPart = st.totalPushToday > 0 ? ` · ${st.totalPushToday} nulo${st.totalPushToday > 1 ? 's' : ''}` : '';

        return `
            <div class="mkt-team-row">
                <div class="mkt-inline-flow">
                    <span class="mkt-inline-label" title="Línea O/U ${escHtml(st.targetDisplay)} (${st.targetCluster.goalsToWin}+ goles)">⚽ O/U ${escHtml(st.targetDisplay)}:</span>
                    <span class="mkt-inline-stat ${totalCls}" title="${escHtml(totalTip)}">Supera &gt;${escHtml(st.targetDisplay)}: <strong>${st.totalOverToday}/${st.totalScored}</strong>${escHtml(pushPart)}${netTodaySign ? ` <strong>${escHtml(netTodaySign)}</strong>` : ''}</span>
                    ${st.avgGoals !== null ? `<span class="mkt-dot">·</span><span class="mkt-inline-stat ${expCls}" title="${escHtml(expTip)}">Media: <strong>${avgGoalsStr}g</strong>${st.ouKnownCount > 0 ? ` <span class="mkt-sub-muted">(esp. ${avgOuStr})</span>` : ''}</span>` : ''}
                    <span class="mkt-dot">·</span>
                    <span class="mkt-inline-stat ${simCls}" title="${escHtml(simTip)}">Sim. ${escHtml(st.targetCluster.shortLabel)}: <strong>${escHtml(simText)}</strong></span>
                    ${loadingBadge}
                </div>
                ${extraItems.length ? `<button type="button" class="mkt-mini-more-btn" data-mkt-detail-toggle="1" aria-expanded="false" title="Ver desglose O/U">+</button>` : ''}
            </div>
            ${extraItems.length ? `<div class="mkt-team-extra" data-mkt-detail-panel="1" hidden>${extraItems.join('<span class="mkt-dot">·</span>')}</div>` : ''}
        `;
    }

    // ----------------------------------------------------------------------
    // Rivales comunes visibles (O/U y Hándicap)
    // ----------------------------------------------------------------------
    function findVisibleCommonRivalsOu(leftRows, rightRows, targetOuRaw = '') {
        const leftMap = new Map();
        (Array.isArray(leftRows) ? leftRows : []).forEach(r => {
            const key = normRivalKey(r?.rival);
            if (!key || leftMap.has(key)) return;
            leftMap.set(key, r);
        });

        const pairs = [];
        const seen = new Set();
        (Array.isArray(rightRows) ? rightRows : []).forEach(r => {
            const key = normRivalKey(r?.rival);
            if (!key || seen.has(key) || !leftMap.has(key)) return;
            seen.add(key);
            pairs.push({
                rival: r.rival || leftMap.get(key).rival || key,
                left: leftMap.get(key),
                right: r,
            });
        });

        const targetNum = parseOuNum(targetOuRaw);
        let totalScored = 0;
        let goalsSum = 0;
        let ouKnown = 0;
        let ouScored = 0;
        let ouSum = 0;
        let ouScoredSum = 0;
        let ownOver = 0;
        let ownUnder = 0;
        let overToday = 0;
        let underToday = 0;
        let leftGoalsSum = 0;
        let leftScored = 0;
        let rightGoalsSum = 0;
        let rightScored = 0;
        let leftOverOwn = 0;
        let rightOverOwn = 0;
        let leftOverToday = 0;
        let rightOverToday = 0;

        pairs.forEach(p => {
            const sides = [
                { side: 'left', row: p.left },
                { side: 'right', row: p.right },
            ];
            sides.forEach(({ side, row }) => {
                const g = parseGoalsTotal(row?.score);
                const ouNum = parseOuNum(row?.ou);
                if (ouNum !== null) {
                    ouKnown += 1;
                    ouSum += ouNum;
                }
                if (g === null) return;
                totalScored += 1;
                goalsSum += g;
                if (side === 'left') {
                    leftScored += 1;
                    leftGoalsSum += g;
                } else {
                    rightScored += 1;
                    rightGoalsSum += g;
                }
                if (ouNum !== null) {
                    ouScored += 1;
                    ouScoredSum += ouNum;
                    if (g > ouNum + 0.01) {
                        ownOver += 1;
                        if (side === 'left') leftOverOwn += 1;
                        else rightOverOwn += 1;
                    } else if (g < ouNum - 0.01) {
                        ownUnder += 1;
                    }
                }
                if (targetNum !== null) {
                    if (g > targetNum + 0.01) {
                        overToday += 1;
                        if (side === 'left') leftOverToday += 1;
                        else rightOverToday += 1;
                    } else if (g < targetNum - 0.01) {
                        underToday += 1;
                    }
                }
            });
        });

        const avgOu = ouKnown > 0 ? (ouSum / ouKnown) : null;
        const avgScoredOu = ouScored > 0 ? (ouScoredSum / ouScored) : avgOu;
        const avgGoals = totalScored > 0 ? (goalsSum / totalScored) : null;
        const expRealDiff = (avgGoals !== null && avgScoredOu !== null)
            ? Math.round((avgGoals - avgScoredOu) * 100) / 100
            : null;

        return {
            count: pairs.length,
            pairs,
            totalScored,
            ouKnown,
            avgOu,
            avgGoals,
            expRealDiff,
            ownOver,
            ownUnder,
            ownDecided: ownOver + ownUnder,
            overToday,
            underToday,
            decidedToday: overToday + underToday,
            leftGoalsAvg: leftScored > 0 ? (leftGoalsSum / leftScored) : null,
            rightGoalsAvg: rightScored > 0 ? (rightGoalsSum / rightScored) : null,
            leftOverOwn,
            rightOverOwn,
            leftOverToday,
            rightOverToday,
        };
    }

    function findVisibleCommonRivalsAh(leftRows, rightRows, leftDefaultHome = true, rightDefaultHome = false) {
        const evalRow = (row, fallbackHome) => {
            const isHome = row?.teamIsHome !== undefined ? Boolean(row.teamIsHome) : fallbackHome;
            const sc = parseScorePair(row?.score);
            if (!sc) return null;
            const gf = isHome ? sc.home : sc.away;
            const ga = isHome ? sc.away : sc.home;
            const wdl = gf > ga ? 'W' : (gf < ga ? 'L' : 'D');
            const wdlRank = wdl === 'W' ? 2 : (wdl === 'D' ? 1 : 0);
            const ahRaw = pickValidAh(row?.ah);
            const ahNum = parseAhNum(ahRaw);
            const exig = ahNum !== null ? (isHome ? ahNum : -ahNum) : null;
            const ahEv = evalAhOutcome(gf, ga, exig);
            const ouRaw = pickValidOu(row?.ou);
            const ouEv = evalOuOutcome(row?.score, ouRaw);
            const dateStr = String(row?.date || '').trim();
            const dateMs = parseDateToMs(dateStr);
            return {
                rival: String(row?.rival || '').trim(),
                score: String(row?.score || `${sc.home}:${sc.away}`).trim(),
                totalGoals: sc.home + sc.away,
                gf,
                ga,
                isHome,
                wdl,
                wdlRank,
                ahRaw,
                ahNum,
                exig,
                ahEv,
                ouRaw,
                ouEv,
                date: dateStr,
                shortDate: formatShortDateStr(dateStr),
                dateMs,
                matchId: String(row?.matchId || '').replace(/\D/g, ''),
                leagueId: String(row?.leagueId || '').trim(),
                parentMatchId: String(row?.parentMatchId || '').replace(/\D/g, ''),
                rowHome: String(row?.rowHome || '').trim(),
                rowAway: String(row?.rowAway || '').trim(),
                rowHomeId: String(row?.rowHomeId || '').trim(),
                rowAwayId: String(row?.rowAwayId || '').trim(),
                rowHomeRed: row?.rowHomeRed ?? '',
                rowAwayRed: row?.rowAwayRed ?? '',
                rowRole: String(row?.rowRole || '').trim(),
                parentHome: String(row?.parentHome || '').trim(),
                parentAway: String(row?.parentAway || '').trim(),
                currentAh: String(row?.currentAh || '').trim(),
                rawDate: String(row?.rawDate || row?.date || '').trim(),
            };
        };

        const groupByRival = (rows, fallbackHome) => {
            const map = new Map();
            (Array.isArray(rows) ? rows : []).forEach((r, idx) => {
                const key = normRivalKey(r?.rival);
                if (!key) return;
                const ev = evalRow(r, fallbackHome);
                if (!ev) return;
                ev._idx = idx;
                if (!map.has(key)) map.set(key, []);
                const arr = map.get(key);
                const dup = arr.some(x => x.date === ev.date && x.score === ev.score && x.isHome === ev.isHome);
                if (!dup) arr.push(ev);
            });
            map.forEach(arr => {
                arr.sort((a, b) => {
                    if (a.dateMs !== null && b.dateMs !== null && a.dateMs !== b.dateMs) {
                        return b.dateMs - a.dateMs;
                    }
                    if (a.dateMs !== null && b.dateMs === null) return -1;
                    if (a.dateMs === null && b.dateMs !== null) return 1;
                    return a._idx - b._idx;
                });
            });
            return map;
        };

        const leftMap = groupByRival(leftRows, leftDefaultHome);
        const rightMap = groupByRival(rightRows, rightDefaultHome);

        const rawPairs = [];
        rightMap.forEach((rList, key) => {
            if (!leftMap.has(key)) return;
            const lList = leftMap.get(key);

            let bestSame = null;
            let bestScore = Infinity;
            for (let i = 0; i < lList.length; i += 1) {
                for (let j = 0; j < rList.length; j += 1) {
                    if (lList[i].isHome === rList[j].isHome) {
                        const rank = Math.max(i, j) * 100 + (i + j);
                        if (rank < bestScore) {
                            bestScore = rank;
                            bestSame = { lRes: lList[i], rRes: rList[j] };
                        }
                    }
                }
            }
            const chosen = bestSame || { lRes: lList[0], rRes: rList[0] };
            rawPairs.push({
                key,
                rival: chosen.rRes.rival || chosen.lRes.rival || key,
                lRes: chosen.lRes,
                rRes: chosen.rRes,
            });
        });

        let leftBetter = 0;
        let rightBetter = 0;
        let equal = 0;
        let ahOnlyLeft = 0;
        let ahOnlyRight = 0;
        let leftCover = 0;
        let rightCover = 0;
        let leftValid = 0;
        let rightValid = 0;

        const adjExigDiffs = [];
        const rawExigDiffs = [];
        const gdDiffs = [];
        const resDiffs = [];
        const pairs = [];

        rawPairs.forEach(p => {
            const lRes = p.lRes;
            const rRes = p.rRes;
            if (lRes.ahEv.valid) {
                leftValid += 1;
                if (lRes.ahEv.isCover) leftCover += 1;
            }
            if (rRes.ahEv.valid) {
                rightValid += 1;
                if (rRes.ahEv.isCover) rightCover += 1;
            }

            const sameVenue = lRes.isHome === rRes.isHome;
            const lGd = lRes.gf - lRes.ga;
            const rGd = rRes.gf - rRes.ga;
            const gdDiff = lGd - rGd;
            gdDiffs.push(gdDiff);

            let rawExigDiff = null;
            let adjExigDiff = null;
            if (lRes.exig !== null && rRes.exig !== null) {
                rawExigDiff = Math.round((lRes.exig - rRes.exig) * 100) / 100;
                const lAdjEx = lRes.exig - (lRes.isHome ? 0.25 : -0.25);
                const rAdjEx = rRes.exig - (rRes.isHome ? 0.25 : -0.25);
                adjExigDiff = Math.round((lAdjEx - rAdjEx) * 100) / 100;
                rawExigDiffs.push(rawExigDiff);
                adjExigDiffs.push(adjExigDiff);
            }

            const lCovered = Boolean(lRes.ahEv && lRes.ahEv.valid && lRes.ahEv.isCover);
            const rCovered = Boolean(rRes.ahEv && rRes.ahEv.valid && rRes.ahEv.isCover);
            const lFailed = Boolean(lRes.ahEv && lRes.ahEv.valid && lRes.ahEv.isFail);
            const rFailed = Boolean(rRes.ahEv && rRes.ahEv.valid && rRes.ahEv.isFail);
            const bothLost = lRes.wdl === 'L' && rRes.wdl === 'L';
            const bothDrew = lRes.wdl === 'D' && rRes.wdl === 'D';
            const missingAnyAh = lRes.exig === null || rRes.exig === null;

            const resDiff = (lRes.ahEv.valid && rRes.ahEv.valid)
                ? Math.round((lRes.ahEv.margin - rRes.ahEv.margin) * 100) / 100
                : null;
            if (resDiff !== null && !(bothLost && !lCovered && !rCovered)) {
                resDiffs.push(resDiff);
            }

            let winnerSide = 'equal';
            let reasonTxt = 'Ninguno';
            if (lCovered && rFailed) {
                winnerSide = 'home';
                reasonTxt = 'Cubrió AH vs Falló';
            } else if (rCovered && lFailed) {
                winnerSide = 'away';
                reasonTxt = 'Cubrió AH vs Falló';
            } else if (lRes.wdlRank !== rRes.wdlRank) {
                const lTxt = lRes.wdl === 'W' ? 'Ganó' : (lRes.wdl === 'D' ? 'Empató' : 'Perdió');
                const rTxt = rRes.wdl === 'W' ? 'Ganó' : (rRes.wdl === 'D' ? 'Empató' : 'Perdió');
                if (lRes.wdlRank > rRes.wdlRank) {
                    winnerSide = 'home';
                    reasonTxt = `${lTxt} vs ${rTxt}`;
                } else {
                    winnerSide = 'away';
                    reasonTxt = `${rTxt} vs ${lTxt}`;
                }
            } else {
                winnerSide = 'equal';
                reasonTxt = bothLost
                    ? (missingAnyAh ? 'Ambos perdieron · sin AH' : 'Ambos perdieron')
                    : (bothDrew ? 'Ambos empataron' : 'Ambos ganaron');
            }

            let ahOnlySide = 'none';
            let ahOnlyDiff = null;
            let ahOnlyTxt = '';
            const ahThresh = sameVenue ? 0.25 : 0.50;
            if (winnerSide === 'equal' && adjExigDiff !== null && Math.abs(adjExigDiff) >= ahThresh) {
                ahOnlySide = adjExigDiff > 0 ? 'home' : 'away';
                ahOnlyDiff = Math.round(Math.abs(adjExigDiff) * 100) / 100;
                ahOnlyTxt = `Por AH (${fmtSigned(adjExigDiff)}g)`;
                if (ahOnlySide === 'home') ahOnlyLeft += 1;
                else ahOnlyRight += 1;
            }

            if (winnerSide === 'home') leftBetter += 1;
            else if (winnerSide === 'away') rightBetter += 1;
            else equal += 1;

            const pairDateMs = Math.max(lRes.dateMs || 0, rRes.dateMs || 0);
            pairs.push({
                rival: p.rival,
                left: lRes,
                right: rRes,
                lRes,
                rRes,
                sameVenue,
                gdDiff,
                rawExigDiff,
                adjExigDiff,
                resDiff,
                winnerSide,
                reasonTxt,
                ahOnlySide,
                ahOnlyDiff,
                ahOnlyTxt,
                pairDateMs,
            });
        });

        pairs.sort((a, b) => {
            if (a.sameVenue !== b.sameVenue) return a.sameVenue ? -1 : 1;
            return (b.pairDateMs || 0) - (a.pairDateMs || 0);
        });

        const avgArr = arr => (arr.length ? Math.round((arr.reduce((a, b) => a + b, 0) / arr.length) * 100) / 100 : null);

        return {
            count: pairs.length,
            pairs,
            leftBetter,
            rightBetter,
            equal,
            ahOnlyLeft,
            ahOnlyRight,
            ahOnlyCount: ahOnlyLeft + ahOnlyRight,
            leftCover,
            rightCover,
            leftValid,
            rightValid,
            exigGap: avgArr(adjExigDiffs),
            adjExigGap: avgArr(adjExigDiffs),
            rawExigGap: avgArr(rawExigDiffs),
            gdGap: avgArr(gdDiffs),
            resGap: avgArr(resDiffs),
            rivalNames: pairs.map(p => p.rival).slice(0, 4),
        };
    }

    // ----------------------------------------------------------------------
    // Extractores de Última Previa (+ Rol) y Movimiento H2H Reciente
    // ----------------------------------------------------------------------
    function extractLatestMatchSignal(rows, sideRole = 'home', targetOuRaw = '', targetNowgoalAhRaw = '') {
        const safeRows = Array.isArray(rows) ? rows : [];
        const targetAhNum = parseAhNum(targetNowgoalAhRaw);
        const todayExig = targetAhNum !== null
            ? Math.round((sideRole === 'away' ? -targetAhNum : targetAhNum) * 100) / 100
            : null;
        const todayRole = getRoleTag(todayExig);

        for (let i = 0; i < safeRows.length; i += 1) {
            const row = safeRows[i];
            if (!row) continue;
            const sc = parseScorePair(row.score);
            if (!sc) continue;

            const rowIsHome = row.teamIsHome !== undefined ? Boolean(row.teamIsHome) : (sideRole !== 'away');
            const gf = Number.isFinite(row.gf) ? row.gf : (rowIsHome ? sc.home : sc.away);
            const ga = Number.isFinite(row.ga) ? row.ga : (rowIsHome ? sc.away : sc.home);
            const totalGoals = sc.home + sc.away;

            const rowOu = pickValidOu(row.ou);
            const ouRef = parseOuNum(rowOu || targetOuRaw);
            let ouCode = null;
            if (ouRef !== null) {
                if (totalGoals > ouRef + 0.01) ouCode = 'O';
                else if (totalGoals < ouRef - 0.01) ouCode = 'U';
                else ouCode = '=';
            }

            const rowAh = pickValidAh(row.ah);
            const rowAhNum = parseAhNum(rowAh);
            const rowExig = rowAhNum !== null
                ? Math.round((rowIsHome ? rowAhNum : -rowAhNum) * 100) / 100
                : null;
            const prevRole = getRoleTag(rowExig);
            const ahEv = evalAhOutcome(gf, ga, rowExig);
            const ahCode = ahEv.valid ? (ahEv.isCover ? '✓' : (ahEv.isPush ? '=' : '✕')) : null;

            return {
                score: row.score || `${sc.home}:${sc.away}`,
                goals: totalGoals,
                gf,
                ga,
                rowOu,
                ouOwnUsed: Boolean(rowOu),
                ouCode,
                rowAh,
                rowExig,
                prevRole,
                todayExig,
                todayRole,
                ahCode,
                roleChangedToFav: prevRole === 'NF' && todayRole === 'Fav',
                roleChangedToDog: prevRole === 'Fav' && todayRole === 'NF',
            };
        }
        return null;
    }

    function extractRecentH2hInfo(parentMatchId, targetOuRaw = '', targetNowgoalAhRaw = '', ouCache = {}, homeName = '', awayName = '', ouUnavailable = {}) {
        const pMid = String(parentMatchId || '').replace(/\D/g, '');
        if (!pMid) return null;

        const pc = (global._preMatchContextMap && global._preMatchContextMap[pMid]) || null;
        const expItem = (typeof global.findExplorerRowItem === 'function') ? global.findExplorerRowItem(pMid) : null;
        const cache = ouCache || global._teamHistoryOuCache || {};
        const unavail = ouUnavailable || global._teamHistoryOuUnavailable || {};

        if (!pc && !expItem) return null;

        const madSt = pc?.market_analysis_data?.stadium || {};
        const rawSt = pc?.h2h_stadium || {};
        const expSt = expItem?.h2h_stadium || {};
        const stMid = String(madSt.match_id ?? rawSt.match1_id ?? rawSt.match_id ?? expSt.match_id ?? '').replace(/\D/g, '');

        const madGen = pc?.market_analysis_data?.general || {};
        const rawGen = pc?.h2h_general || {};
        const expGen = expItem?.h2h_general || {};
        const genMid = String(madGen.match_id ?? rawGen.match6_id ?? rawGen.match1_id ?? rawGen.match_id ?? expGen.match_id ?? '').replace(/\D/g, '');

        const cleanStr = v => {
            const s = String(v ?? '').trim();
            if (!s || s === 'N/A' || s === '?:?' || s === '?-?' || s === '-') return '';
            return s;
        };

        const stCand = {
            type: 'stadium',
            label: 'Estadio',
            date: cleanStr(madSt.date ?? rawSt.date1 ?? rawSt.date ?? expSt.date),
            score: cleanStr(madSt.result ?? madSt.score ?? rawSt.res1 ?? rawSt.score ?? expSt.score),
            matchId: stMid,
            ouRaw: pickValidOu(
                madSt.over_under_line_raw, madSt.ou_line, madSt.ou, madSt.ouLine,
                rawSt.ou1, rawSt.ou_line, rawSt.ou,
                expSt.over_under_line_raw, expSt.ou_line, expSt.ou,
                stMid ? cache[stMid] : ''
            ),
            ahMov: cleanStr(madSt.movement ?? rawSt.movement ?? expSt.movement ?? rawSt.ah1),
            h2hHome: cleanStr(rawSt.h2h_home || homeName),
        };

        const genCand = {
            type: 'general',
            label: 'General',
            date: cleanStr(madGen.date ?? rawGen.date6 ?? rawGen.date ?? expGen.date),
            score: cleanStr(madGen.result ?? madGen.score ?? rawGen.res6 ?? rawGen.res1 ?? rawGen.score ?? expGen.score),
            matchId: genMid,
            ouRaw: pickValidOu(
                madGen.over_under_line_raw, madGen.ou_line, madGen.ou, madGen.ouLine,
                rawGen.ou6, rawGen.ou1, rawGen.ou_line, rawGen.ou,
                expGen.over_under_line_raw, expGen.ou_line, expGen.ou,
                genMid ? cache[genMid] : ''
            ),
            ahMov: cleanStr(madGen.movement ?? rawGen.movement ?? expGen.movement ?? rawGen.ah6 ?? rawGen.ah1),
            h2hHome: cleanStr(rawGen.h2h_gen_home || ''),
        };

        const isValidCand = c => Boolean(parseScorePair(c.score) || c.ouRaw || c.ahMov);
        let cands = [stCand, genCand].filter(isValidCand);
        if (!cands.length) return null;

        if (cands.length === 2) {
            const normScore = s => String(s || '').replace(/\s+/g, '').replace('-', ':');
            const sameDate = stCand.date && genCand.date && stCand.date === genCand.date;
            const sameScore = stCand.score && genCand.score && normScore(stCand.score) === normScore(genCand.score);
            if (sameDate && sameScore) {
                cands = [{
                    ...stCand,
                    ouRaw: stCand.ouRaw || genCand.ouRaw,
                    ahMov: stCand.ahMov || genCand.ahMov,
                    matchId: stCand.matchId || genCand.matchId,
                }];
            }
        }

        cands.forEach(c => {
            c.dateMs = parseDateToMs(c.date);
        });
        cands.sort((a, b) => {
            if (a.dateMs !== null && b.dateMs !== null && b.dateMs !== a.dateMs) {
                return b.dateMs - a.dateMs;
            }
            if (a.dateMs !== null && b.dateMs === null) return -1;
            if (a.dateMs === null && b.dateMs !== null) return 1;
            return a.type === 'stadium' ? -1 : 1;
        });

        const best = cands[0];
        const ageDays = best.dateMs !== null
            ? Math.max(0, Math.round((Date.now() - best.dateMs) / 86400000))
            : null;
        const isRecent = ageDays === null ? true : ageDays <= 550;

        const currOuNum = parseOuNum(targetOuRaw);
        const currOuDisp = pickValidOu(targetOuRaw) || (currOuNum !== null ? fmtAvg(currOuNum) : '');
        const h2hOuNum = parseOuNum(best.ouRaw);
        const h2hOuDisp = best.ouRaw || (h2hOuNum !== null ? fmtAvg(h2hOuNum) : '');
        const ouEval = evalOuOutcome(best.score, h2hOuDisp || currOuDisp);
        const ouDelta = (h2hOuNum !== null && currOuNum !== null)
            ? Math.round((currOuNum - h2hOuNum) * 100) / 100
            : null;
        const ouPending = Boolean(best.matchId && !h2hOuDisp && !unavail[best.matchId]);

        let ouMoveText = '';
        if (h2hOuDisp && currOuDisp) {
            ouMoveText = (h2hOuNum !== null && currOuNum !== null && Math.abs(h2hOuNum - currOuNum) < 0.01)
                ? `=${currOuDisp}`
                : `${h2hOuDisp}→${currOuDisp}`;
        } else if (h2hOuDisp) {
            ouMoveText = `Lín ${h2hOuDisp}`;
        } else if (currOuDisp) {
            ouMoveText = ouPending ? `···→${currOuDisp}` : `vs ${currOuDisp}`;
        }

        const ahMovClean = best.ahMov
            ? best.ahMov.replace(/\s*->\s*/g, '→').replace(/\s*→\s*/g, '→').replace(/\s+/g, '')
            : '';
        const ahParts = ahMovClean ? ahMovClean.split('→') : [];
        const ahStart = ahParts.length >= 1 ? parseAhNum(ahParts[0]) : null;
        const ahEnd = ahParts.length >= 2 ? parseAhNum(ahParts[1]) : parseAhNum(targetNowgoalAhRaw);

        const currAhNum = parseAhNum(targetNowgoalAhRaw);
        const sc = parseScorePair(best.score);
        let isInverted = false;
        if (best.type === 'general') {
            if (best.h2hHome && awayName && normRivalKey(best.h2hHome) === normRivalKey(awayName)) {
                isInverted = true;
            } else if (best.h2hHome && homeName && normRivalKey(best.h2hHome) === normRivalKey(homeName)) {
                isInverted = false;
            } else {
                const sameAsSt = stCand.date && genCand.date && stCand.date === genCand.date && stCand.score === genCand.score;
                isInverted = !sameAsSt;
            }
        }

        let ahWinnerSide = null;
        let ahTodayEv = null;
        if (sc && currAhNum !== null) {
            const hGoals = isInverted ? sc.away : sc.home;
            const aGoals = isInverted ? sc.home : sc.away;
            ahTodayEv = evalAhOutcome(hGoals, aGoals, currAhNum);
            if (ahTodayEv.valid) {
                if (ahTodayEv.isCover) ahWinnerSide = 'home';
                else if (ahTodayEv.isFail) ahWinnerSide = 'away';
                else ahWinnerSide = 'push';
            }
        }

        return {
            type: best.type,
            label: best.label,
            date: best.date,
            shortDate: formatShortDateStr(best.date),
            ageDays,
            isRecent,
            matchId: best.matchId,
            score: best.score,
            totalGoals: ouEval.totalGoals,
            ouRaw: h2hOuDisp,
            ouNum: h2hOuNum,
            ouOwnUsed: Boolean(h2hOuDisp),
            ouPending,
            ouEval,
            ouDelta,
            ouMoveText,
            ahMovClean,
            ahStart,
            ahEnd,
            isInverted,
            ahWinnerSide,
            ahTodayEv,
        };
    }

    function getMissingH2hOuMatchIds(parentMatchId, ouCache = {}, ouUnavailable = {}) {
        const pMid = String(parentMatchId || '').replace(/\D/g, '');
        if (!pMid) return [];
        const pc = (global._preMatchContextMap && global._preMatchContextMap[pMid]) || null;
        const expItem = (typeof global.findExplorerRowItem === 'function') ? global.findExplorerRowItem(pMid) : null;
        if (!pc && !expItem) return [];

        const cache = ouCache || global._teamHistoryOuCache || {};
        const unavail = ouUnavailable || global._teamHistoryOuUnavailable || {};
        const candidates = [
            { mad: pc?.market_analysis_data?.stadium, raw: pc?.h2h_stadium, exp: expItem?.h2h_stadium, isSt: true },
            { mad: pc?.market_analysis_data?.general, raw: pc?.h2h_general, exp: expItem?.h2h_general, isSt: false },
        ];
        const ids = [];
        const seen = new Set();
        candidates.forEach(({ mad, raw, exp, isSt }) => {
            const m = mad || {};
            const r = raw || {};
            const e = exp || {};
            const mid = String(m.match_id ?? (isSt ? r.match1_id : (r.match6_id ?? r.match1_id)) ?? r.match_id ?? e.match_id ?? '').replace(/\D/g, '');
            if (!mid || seen.has(mid) || cache[mid] || unavail[mid]) return;
            const existingOu = pickValidOu(
                m.over_under_line_raw, m.ou_line, m.ou, m.ouLine,
                isSt ? r.ou1 : (r.ou6 ?? r.ou1), r.ou_line, r.ou,
                e.over_under_line_raw, e.ou_line, e.ou
            );
            if (!existingOu) {
                seen.add(mid);
                ids.push(mid);
            }
        });
        return ids;
    }

    // ----------------------------------------------------------------------
    // Veredictos combinados 0 a 5 (Semáforo visual claro y en español natural)
    // ----------------------------------------------------------------------
    function combineSideMetric(a, b) {
        if (a !== null && b !== null) return (a + b) / 2;
        if (a !== null) return a;
        if (b !== null) return b;
        return null;
    }

    function computeMatchOuVerdict(leftStats, rightStats, targetOuRaw = '', commonInfo = null, ctx = {}) {
        const targetCluster = getOuCluster(targetOuRaw);
        const targetNum = targetCluster ? targetCluster.num : null;
        const targetDisplay = pickValidOu(targetOuRaw) || (targetNum !== null ? fmtAvg(targetNum) : '');

        const combAvgOu = combineSideMetric(leftStats.avgOu, rightStats.avgOu);
        const combAvgScoredOu = combineSideMetric(leftStats.avgScoredOu, rightStats.avgScoredOu);
        const combAvgGoals = combineSideMetric(leftStats.avgGoals, rightStats.avgGoals);
        const expRealDiff = (combAvgGoals !== null && combAvgScoredOu !== null)
            ? Math.round((combAvgGoals - combAvgScoredOu) * 100) / 100
            : null;
        const todayVsHab = (targetNum !== null && combAvgOu !== null)
            ? Math.round((targetNum - combAvgOu) * 100) / 100
            : null;

        const simTotal = leftStats.sameCount + rightStats.sameCount;
        const simOver = leftStats.sameOver + rightStats.sameOver;
        const simUnder = leftStats.sameUnder + rightStats.sameUnder;
        const simPush = leftStats.samePush + rightStats.samePush;
        const simDecided = simOver + simUnder;
        const simOverPct = simDecided > 0 ? Math.round((simOver / simDecided) * 100) : null;

        const totalScored = leftStats.totalScored + rightStats.totalScored;
        const totalOverToday = leftStats.totalOverToday + rightStats.totalOverToday;
        const totalUnderToday = leftStats.totalUnderToday + rightStats.totalUnderToday;
        const totalPushToday = leftStats.totalPushToday + rightStats.totalPushToday;
        const totalDecidedToday = totalOverToday + totalUnderToday;
        const totalOverTodayPct = totalScored > 0 ? Math.round((totalOverToday / totalScored) * 100) : null;
        const totalOverDecidedPct = totalDecidedToday > 0 ? Math.round((totalOverToday / totalDecidedToday) * 100) : null;

        const ownOver = leftStats.ownOver + rightStats.ownOver;
        const ownUnder = leftStats.ownUnder + rightStats.ownUnder;
        const ownPush = leftStats.ownPush + rightStats.ownPush;
        const ownDecided = ownOver + ownUnder;
        const ownOverPct = ownDecided > 0 ? Math.round((ownOver / ownDecided) * 100) : null;

        const targetAhNum = parseAhNum(ctx.targetAhRaw || '');
        const leftRole = ctx.leftRole || (targetAhNum !== null ? getRoleTag(targetAhNum) : '');
        const rightRole = ctx.rightRole || (targetAhNum !== null ? getRoleTag(-targetAhNum) : '');
        const favIsAway = rightRole === 'Fav';
        const favIsHome = leftRole === 'Fav';
        const h2hInfo = ctx.h2hInfo || null;
        const leftLast = ctx.leftLast || (ctx.leftRows ? extractLatestMatchSignal(ctx.leftRows, 'home', targetOuRaw, ctx.targetAhRaw || '') : leftStats.lastMatch);
        const rightLast = ctx.rightLast || (ctx.rightRows ? extractLatestMatchSignal(ctx.rightRows, 'away', targetOuRaw, ctx.targetAhRaw || '') : rightStats.lastMatch);

        // --- Punto 1: Líneas similares (Fav primero si existe) ---
        let simOverPts = 0;
        let simUnderPts = 0;
        if (simDecided === 1) {
            if (simOver === 1) simOverPts = 1;
            else if (simUnder === 1) simUnderPts = 1;
        } else if (simDecided >= 2 && simOverPct !== null) {
            if (simOverPct >= 60) simOverPts = 1;
            else if (simOverPct <= 40) simUnderPts = 1;
            else {
                simOverPts = 0.5;
                simUnderPts = 0.5;
            }
        }
        const simLocalLine = formatSimHumanLine('Local', leftRole, leftStats.sameCount, leftStats.sameOver, leftStats.samePush, leftStats.sameUnder, 'Over', 'Under');
        const simVisLine = formatSimHumanLine('Vis', rightRole, rightStats.sameCount, rightStats.sameOver, rightStats.samePush, rightStats.sameUnder, 'Over', 'Under');
        const simV1 = favIsAway ? simVisLine : simLocalLine;
        const simV2 = favIsAway ? simLocalLine : simVisLine;
        const simTip = `Líneas similares (${targetCluster ? targetCluster.shortLabel : 'O/U'}): ${simLocalLine} | ${simVisLine}`;

        // --- Punto 2: Línea vs Media habitual y media real ---
        let avgOverPts = 0;
        let avgUnderPts = 0;
        if (combAvgGoals !== null) {
            if ((targetNum !== null && combAvgGoals >= targetNum && (expRealDiff ?? 0) >= 0.20)
                || (todayVsHab !== null && todayVsHab >= 0.25 && (expRealDiff ?? 0) >= 0.30)
                || (expRealDiff ?? 0) >= 0.45) {
                avgOverPts = 1;
            } else if ((targetNum !== null && combAvgGoals <= targetNum - 0.20 && (expRealDiff ?? 0) <= -0.15)
                || (expRealDiff ?? 0) <= -0.40) {
                avgUnderPts = 1;
            } else {
                if ((expRealDiff ?? 0) >= 0.18 || (todayVsHab !== null && todayVsHab <= -0.25 && combAvgGoals >= (targetNum ?? 0))) {
                    avgOverPts = 0.5;
                }
                if ((expRealDiff ?? 0) <= -0.18 || (todayVsHab !== null && todayVsHab >= 0.25 && targetNum !== null && combAvgGoals < targetNum)) {
                    avgUnderPts = 0.5;
                }
            }
        }
        const habArrow = todayVsHab !== null ? (todayVsHab >= 0.15 ? '↑' : (todayVsHab <= -0.15 ? '↓' : '=')) : '';
        let avgV1 = 'Sin referencia';
        if (targetDisplay && combAvgOu !== null) {
            avgV1 = `Hoy ${targetDisplay} ${habArrow} (${fmtSigned(todayVsHab)} vs ${fmtAvg(combAvgOu)})`;
        } else if (targetDisplay) {
            avgV1 = `Hoy: ${targetDisplay}`;
        } else if (combAvgOu !== null) {
            avgV1 = `Ø Línea: ${fmtAvg(combAvgOu)}`;
        }
        const avgV2 = combAvgGoals !== null
            ? `Media real: ${fmtAvg(combAvgGoals)}g${expRealDiff !== null ? ` (${fmtSigned(expRealDiff)})` : ''}`
            : 'Sin marcador';
        const avgTip = `Línea hoy ${targetDisplay || 'N/D'} vs Media habitual ${fmtAvg(combAvgOu)} (${fmtSigned(todayVsHab)}) · Media real ${fmtAvg(combAvgGoals)} goles (vs esperada ${fmtSigned(expRealDiff)}g)`;

        // --- Punto 3: Supera línea >X (con nulos separados por equipo) ---
        const useTargetForBal = Boolean(targetNum !== null && totalScored > 0);
        const lO = useTargetForBal ? leftStats.totalOverToday : leftStats.ownOver;
        const lP = useTargetForBal ? leftStats.totalPushToday : leftStats.ownPush;
        const lU = useTargetForBal ? leftStats.totalUnderToday : leftStats.ownUnder;
        const lTotal = useTargetForBal ? leftStats.totalScored : leftStats.ouScoredCount;
        const rO = useTargetForBal ? rightStats.totalOverToday : rightStats.ownOver;
        const rP = useTargetForBal ? rightStats.totalPushToday : rightStats.ownPush;
        const rU = useTargetForBal ? rightStats.totalUnderToday : rightStats.ownUnder;
        const rTotal = useTargetForBal ? rightStats.totalScored : rightStats.ouScoredCount;

        const combO = lO + rO;
        const combU = lU + rU;
        const combDec = combO + combU;
        const combNet = combO - combU;
        const combDecPct = combDec > 0 ? Math.round((combO / combDec) * 100) : null;
        const lNet = lO - lU;
        const rNet = rO - rU;
        const favNet = favIsAway ? rNet : (favIsHome ? lNet : null);

        let balOverPts = 0;
        let balUnderPts = 0;
        if (combDec >= 2) {
            if (combNet >= 2 || (combDecPct !== null && combDecPct >= 60) || (combNet >= 0 && favNet !== null && favNet > 0)) {
                balOverPts = 1;
            } else if (combNet <= -2 || (combDecPct !== null && combDecPct <= 40) || (combNet <= 0 && favNet !== null && favNet < 0)) {
                balUnderPts = 1;
            } else if (combNet > 0) {
                balOverPts = 0.5;
            } else if (combNet < 0) {
                balUnderPts = 0.5;
            }
        } else if (combDec === 1) {
            if (combNet > 0) balOverPts = 0.5;
            else if (combNet < 0) balUnderPts = 0.5;
        }
        const balLocalLine = formatBalanceHumanLine('Local', lTotal, lO, lP, lU, 'Over');
        const balVisLine = formatBalanceHumanLine('Vis', rTotal, rO, rP, rU, 'Over');
        const balV1 = favIsAway ? balVisLine : balLocalLine;
        const balV2 = favIsAway ? balLocalLine : balVisLine;
        const balKey = targetDisplay ? `Supera línea >${targetDisplay}` : 'Supera su línea';
        const balTip = `${balKey} (los nulos no cuentan como fallo): ${balLocalLine} | ${balVisLine}`;

        // --- Punto 4: Mov. H2H reciente ---
        let h2hOverPts = 0;
        let h2hUnderPts = 0;
        let h2hV1 = 'Sin H2H previo';
        let h2hV2 = 'Sin cruce directo';
        let h2hTip = 'Sin enfrentamiento directo previo registrado';
        if (h2hInfo) {
            const fullPts = (h2hInfo.ageDays === null || h2hInfo.ageDays <= 730) ? 1 : 0.5;
            if (h2hInfo.ouEval?.code === 'OVER') h2hOverPts = fullPts;
            else if (h2hInfo.ouEval?.code === 'UNDER') h2hUnderPts = fullPts;

            const resWord = h2hInfo.ouEval?.code === 'OVER'
                ? 'Tras Over'
                : (h2hInfo.ouEval?.code === 'UNDER' ? 'Tras Under' : (h2hInfo.ouEval?.code === 'PUSH' ? 'Nulo' : ''));
            if (h2hInfo.ouRaw && targetDisplay) {
                h2hV1 = (h2hInfo.ouNum !== null && targetNum !== null && Math.abs(h2hInfo.ouNum - targetNum) < 0.01)
                    ? `Igual ${targetDisplay}`
                    : `${h2hInfo.ouRaw} → ${targetDisplay}`;
            } else if (h2hInfo.ouMoveText) {
                h2hV1 = h2hInfo.ouMoveText;
            } else {
                h2hV1 = h2hInfo.date ? `H2H ${h2hInfo.shortDate}` : 'H2H directo';
            }
            h2hV2 = h2hInfo.score
                ? `${h2hInfo.score}${resWord ? ` · ${resWord}` : ''}`
                : (h2hInfo.shortDate || 'Sin marcador');
            h2hTip = `H2H más reciente (${h2hInfo.label}${h2hInfo.date ? ` · ${h2hInfo.date}` : ''}): Línea ${h2hInfo.ouRaw || '?'} → Hoy ${targetDisplay || '?'} · Marcador ${h2hInfo.score || '-'}${resWord ? ` (${resWord})` : ''}`;
        }

        // --- Punto 5: Viene de (Último partido + Rol) ---
        let lastOverPts = 0;
        let lastUnderPts = 0;
        const fmtLastOuHuman = (sideLabel, sig) => {
            if (!sig || !sig.ouCode) return `${sideLabel}: Sin dato`;
            const word = sig.ouCode === 'O' ? 'Over' : (sig.ouCode === 'U' ? 'Under' : 'Nulo');
            if (sig.roleChangedToFav && sig.ouCode === 'U') {
                return `${sideLabel}: Under (era No Fav)`;
            }
            const rLabel = roleHumanLabel(sig.prevRole);
            return rLabel ? `${sideLabel}: ${word} (${rLabel})` : `${sideLabel}: ${word}`;
        };

        const lCode = leftLast?.ouCode || null;
        const rCode = rightLast?.ouCode || null;
        const lChangedFavUnder = Boolean(leftLast?.roleChangedToFav && lCode === 'U');
        const rChangedFavUnder = Boolean(rightLast?.roleChangedToFav && rCode === 'U');

        if (lCode && rCode) {
            if (lCode === 'O' && rCode === 'O') {
                lastOverPts = 1;
            } else if ((lCode === 'O' && (rCode === '=' || rChangedFavUnder)) || (rCode === 'O' && (lCode === '=' || lChangedFavUnder))) {
                lastOverPts = 1;
            } else if (lCode === 'O' || rCode === 'O') {
                lastOverPts = 0.5;
                if (lCode === 'U' && !lChangedFavUnder) lastUnderPts = 0.5;
                if (rCode === 'U' && !rChangedFavUnder) lastUnderPts = 0.5;
            } else if (lCode === 'U' && rCode === 'U') {
                if (lChangedFavUnder || rChangedFavUnder) {
                    lastOverPts = 0;
                    lastUnderPts = 0;
                } else {
                    lastUnderPts = 1;
                }
            } else if ((lCode === 'U' && !lChangedFavUnder) || (rCode === 'U' && !rChangedFavUnder)) {
                lastUnderPts = 0.5;
            }
        } else {
            const single = lCode ? leftLast : (rCode ? rightLast : null);
            if (single) {
                if (single.ouCode === 'O') lastOverPts = 0.5;
                else if (single.ouCode === 'U' && !single.roleChangedToFav) lastUnderPts = 0.5;
            }
        }

        const lastLocalLine = fmtLastOuHuman('Local', leftLast);
        const lastVisLine = fmtLastOuHuman('Vis', rightLast);
        const lastV1 = favIsAway ? lastVisLine : lastLocalLine;
        const lastV2 = favIsAway ? lastLocalLine : lastVisLine;
        const lastTip = [
            leftLast ? `Último Local (${leftLast.score}): ${fmtLastOuHuman('Local', leftLast)} · hoy ${roleHumanLabel(leftLast.todayRole) || 's/AH'}` : 'Último Local: sin dato',
            rightLast ? `Último Vis (${rightLast.score}): ${fmtLastOuHuman('Vis', rightLast)} · hoy ${roleHumanLabel(rightLast.todayRole) || 's/AH'}` : 'Último Vis: sin dato',
        ].join(' | ');

        const rawChecks = [
            { k: 'Líneas similares', v1: simV1, v2: simV2, overPts: simOverPts, underPts: simUnderPts, tip: simTip, isEmpty: simTotal === 0 },
            { k: 'Línea vs Media', v1: avgV1, v2: avgV2, overPts: avgOverPts, underPts: avgUnderPts, tip: avgTip, isEmpty: combAvgGoals === null && combAvgOu === null },
            { k: balKey, v1: balV1, v2: balV2, overPts: balOverPts, underPts: balUnderPts, tip: balTip, isEmpty: totalScored === 0 && ownDecided === 0 },
            { k: 'Mov. H2H reciente', v1: h2hV1, v2: h2hV2, overPts: h2hOverPts, underPts: h2hUnderPts, tip: h2hTip, isEmpty: !h2hInfo },
            { k: 'Viene de (Último)', v1: lastV1, v2: lastV2, overPts: lastOverPts, underPts: lastUnderPts, tip: lastTip, isEmpty: !leftLast && !rightLast },
        ];

        const overTotal = Math.round(rawChecks.reduce((acc, c) => acc + c.overPts, 0) * 2) / 2;
        const underTotal = Math.round(rawChecks.reduce((acc, c) => acc + c.underPts, 0) * 2) / 2;

        let dir = 'NEUTRAL';
        let score5 = Math.max(overTotal, underTotal);
        if (overTotal > underTotal) {
            dir = 'OVER';
            score5 = overTotal;
        } else if (underTotal > overTotal) {
            dir = 'UNDER';
            score5 = underTotal;
        } else if (expRealDiff !== null && Math.abs(expRealDiff) >= 0.15) {
            dir = expRealDiff > 0 ? 'OVER' : 'UNDER';
            score5 = overTotal;
        }
        const margin = Math.abs(overTotal - underTotal);
        const h2hContraOver = Boolean(h2hInfo && h2hInfo.ouEval?.code === 'UNDER');
        const h2hContraUnder = Boolean(h2hInfo && h2hInfo.ouEval?.code === 'OVER');

        let verdict = { code: 'NEUTRAL', label: '⚖️ NO BET', cls: 'is-neutral' };
        if (totalScored < 3) {
            verdict = { code: 'LOW_SAMPLE', label: '⏳ Muestra corta', cls: 'is-low-sample' };
            score5 = 0;
        } else if (dir === 'OVER') {
            if ((score5 >= 4.5 && margin >= 2.5) || (score5 >= 4.0 && margin >= 2.0 && !h2hContraOver)) {
                verdict = { code: 'STRONG_OVER', label: '🔥 ++OVER', cls: 'is-strong-over' };
            } else if (score5 >= 3.5 && margin >= 1.5) {
                verdict = { code: 'OVER', label: '▲ +OVER', cls: 'is-over' };
            }
        } else if (dir === 'UNDER') {
            if ((score5 >= 4.5 && margin >= 2.5) || (score5 >= 4.0 && margin >= 2.0 && !h2hContraUnder)) {
                verdict = { code: 'STRONG_UNDER', label: '❄️ ++UNDER', cls: 'is-strong-under' };
            } else if (score5 >= 3.5 && margin >= 1.5) {
                verdict = { code: 'UNDER', label: '▼ +UNDER', cls: 'is-under' };
            }
        }

        const checks = rawChecks.map(c => {
            if (c.isEmpty) {
                return { ...c, tone: 'is-empty', icon: '○' };
            }
            if (dir === 'OVER' || dir === 'UNDER') {
                const favPts = dir === 'OVER' ? c.overPts : c.underPts;
                const oppPts = dir === 'OVER' ? c.underPts : c.overPts;
                if (favPts >= 1 && oppPts === 0) return { ...c, tone: 'is-ok', icon: '✔' };
                if (oppPts >= 1 && favPts === 0) return { ...c, tone: 'is-contra', icon: '✖' };
                return { ...c, tone: 'is-mid', icon: '➖' };
            }
            return { ...c, tone: 'is-mid', icon: '➖' };
        });

        const isMixedContrast = Boolean(
            leftStats.expRealDiff !== null
            && rightStats.expRealDiff !== null
            && ((leftStats.expRealDiff >= 0.35 && rightStats.expRealDiff <= -0.35)
                || (leftStats.expRealDiff <= -0.35 && rightStats.expRealDiff >= 0.35))
        );

        return {
            score: score5,
            score5,
            overTotal,
            underTotal,
            dir,
            verdict,
            checks,
            targetCluster,
            targetNum,
            targetDisplay,
            combAvgOu,
            combAvgScoredOu,
            combAvgGoals,
            expRealDiff,
            todayVsHab,
            simTotal,
            simOver,
            simUnder,
            simPush,
            simDecided,
            simOverPct,
            totalScored,
            totalOverToday,
            totalUnderToday,
            totalPushToday,
            totalDecidedToday,
            totalOverTodayPct,
            totalOverDecidedPct,
            ownOver,
            ownUnder,
            ownPush,
            ownDecided,
            ownOverPct,
            isMixedContrast,
            h2hInfo,
            commonInfo,
        };
    }

    // ----------------------------------------------------------------------
    // Motor Calibrado por Categoría AH (Entrenado en 37.313 partidos SQLite)
    // ----------------------------------------------------------------------
    function resolveAhCategoryKey(targetAhNum) {
        if (targetAhNum === null || targetAhNum === undefined || !Number.isFinite(targetAhNum) || Math.abs(targetAhNum) < 0.01) {
            return 'AH_0';
        }
        const absV = Math.abs(targetAhNum);
        const isHomeFav = targetAhNum > 0;
        if (absV <= 0.75) return isHomeFav ? 'AH_P05' : 'AH_M05';
        if (absV <= 1.75) return isHomeFav ? 'AH_P15' : 'AH_M15';
        return isHomeFav ? 'AH_P20' : 'AH_M20';
    }

    function getCategoryEngineConfig(catKey) {
        const cats = global.AH_CATEGORY_ENGINE_DATA && global.AH_CATEGORY_ENGINE_DATA.categories;
        if (cats && cats[catKey]) return cats[catKey];
        return {
            id: catKey,
            label: catKey,
            sample_size: 0,
            baseline: { home_cover_wr: 50, away_cover_wr: 50, push_pct: 0 },
            weights_5pt: {
                eff_win_gap: 1.0,
                sim_gap: 1.0,
                status_vs_line: 0.6,
                common_exig_gap: 1.0,
                common_gd_gap: 0.5,
                gd_gap: 0.5,
                win2_gap: 0.2,
                h2h_win: 0.2,
            },
            validated_rules: [],
        };
    }

    function parseIntSafe(v) {
        if (v === null || v === undefined) return null;
        const s = String(v).trim();
        if (!/^-?\d+$/.test(s)) return null;
        const n = parseInt(s, 10);
        return Number.isFinite(n) ? n : null;
    }

    function extractStatsDiffFromLastObj(lastObj, defaultIsHome) {
        if (!lastObj || typeof lastObj !== 'object' || !Array.isArray(lastObj.stats_rows)) {
            return { shotsDiff: null, daDiff: null };
        }
        const isH = lastObj.subject_is_home !== undefined ? Boolean(lastObj.subject_is_home) : defaultIsHome;
        let shotsDiff = null;
        let daDiff = null;
        lastObj.stats_rows.forEach(sr => {
            const lbl = String(sr?.label || sr?.name || '').trim().toLowerCase();
            const vh = parseFloat(String(sr?.home ?? '').replace('%', '').trim());
            const va = parseFloat(String(sr?.away ?? '').replace('%', '').trim());
            if (!Number.isFinite(vh) || !Number.isFinite(va)) return;
            const d = isH ? (vh - va) : (va - vh);
            if (lbl === 'tiros') shotsDiff = d;
            else if (lbl.includes('peligros')) daDiff = d;
        });
        return { shotsDiff, daDiff };
    }

    function extractExtraMatchContext(parentMatchId, meta = {}) {
        const pMid = String(parentMatchId || meta.parentMatchId || '').replace(/\D/g, '');
        const pc = (pMid && global._preMatchContextMap && global._preMatchContextMap[pMid]) || null;
        const expItem = (pMid && typeof global.findExplorerRowItem === 'function') ? global.findExplorerRowItem(pMid) : null;

        const hs = meta.homeStandings || pc?.home_standings || expItem?.home_standings || null;
        const as = meta.awayStandings || pc?.away_standings || expItem?.away_standings || null;

        const parseSt = st => {
            if (!st || typeof st !== 'object') return { wp: null, dp: null, pj: null, v: null };
            const pj = parseIntSafe(st.total_pj ?? st.played ?? st.matches);
            const v = parseIntSafe(st.total_v ?? st.wins);
            const e = parseIntSafe(st.total_e ?? st.draws);
            if (!pj || pj < 3 || v === null) return { wp: null, dp: null, pj, v };
            return {
                wp: v / pj,
                dp: e !== null ? (e / pj) : null,
                pj,
                v,
            };
        };

        const hSt = parseSt(hs);
        const aSt = parseSt(as);

        const isNeutralVenue = Boolean(
            meta.isNeutralVenue
            ?? pc?.current?.is_neutral_venue
            ?? pc?.is_neutral_venue
            ?? expItem?.is_neutral_venue
        );

        const hVol = meta.homeLastVol || extractStatsDiffFromLastObj(pc?.last_home_match || expItem?.last_home_match, true);
        const aVol = meta.awayLastVol || extractStatsDiffFromLastObj(pc?.last_away_match || expItem?.last_away_match, false);

        return {
            hSt,
            aSt,
            isNeutralVenue,
            hShotsDiff: hVol.shotsDiff,
            hDaDiff: hVol.daDiff,
            aShotsDiff: aVol.shotsDiff,
            aDaDiff: aVol.daDiff,
        };
    }

    const CATEGORY_RULE_PREDICATES = {
        CT_HOME_DOG_INFLATED_LOW_WINS: r => (r.h_rec_wp !== null && r.h_rec_wp <= 0.34 && (r.h_own_cov_p ?? 0) >= 0.65 && (r.h_jump ?? 0) >= 0.50),
        CT_AWAY_DOG_INFLATED_LOW_WINS: r => (r.a_rec_wp !== null && r.a_rec_wp <= 0.34 && (r.a_own_cov_p ?? 0) >= 0.65 && (r.a_jump ?? 0) >= 0.50),
        CT_HOME_WON_AS_DOG_JUMP_UP: r => (r.h_last_wdl === 'W' && (r.h_last_exig !== null && r.h_last_exig <= -0.25) && (r.h_jump ?? 0) >= 0.50 && (r.h_wp === null || r.h_wp <= 0.42)),
        CT_AWAY_WON_AS_DOG_JUMP_UP: r => (r.a_last_wdl === 'W' && (r.a_last_exig !== null && r.a_last_exig <= -0.25) && (r.a_jump ?? 0) >= 0.50 && (r.a_wp === null || r.a_wp <= 0.42)),
        CT_AWAY_SUPERIOR_COMMON_AFTER_LOSS: r => (r.a_last_cov === -1 && ((r.common_exig_gap !== null && r.common_exig_gap <= -0.50) || (r.status_vs_line !== null && r.status_vs_line <= -0.60))),
        CT_HOME_SUPERIOR_COMMON_AFTER_LOSS: r => (r.h_last_cov === -1 && ((r.common_exig_gap !== null && r.common_exig_gap >= 0.50) || (r.status_vs_line !== null && r.status_vs_line >= 0.60))),
        CT_FAKE_HOME_COVER_VS_REAL_AWAY_STATUS: r => ((r.own_cov_gap ?? 0) >= 0.20 && r.status_vs_line !== null && r.status_vs_line <= -0.50),
        CT_FAKE_AWAY_COVER_VS_REAL_HOME_STATUS: r => ((r.own_cov_gap ?? 0) <= -0.20 && r.status_vs_line !== null && r.status_vs_line >= 0.50),
        CT_HOME_FAV_NO_WIN_HABIT: r => (r.target_ah >= 0.25 && r.h_wp !== null && r.h_wp <= 0.30 && (r.eff_win_gap ?? 0) <= -0.05),
        CT_AWAY_FAV_NO_WIN_HABIT: r => (r.target_ah <= -0.25 && r.a_wp !== null && r.a_wp <= 0.30 && (r.eff_win_gap ?? 0) >= 0.05),
        CT_HOME_HIDDEN_VOLUME_UNLUCKY: r => ((r.h_last_wdl === 'D' || r.h_last_wdl === 'L') && ((r.h_shots_diff !== null && r.h_shots_diff >= 6) || (r.h_da_diff !== null && r.h_da_diff >= 25))),
        CT_AWAY_HIDDEN_VOLUME_UNLUCKY: r => ((r.a_last_wdl === 'D' || r.a_last_wdl === 'L') && ((r.a_shots_diff !== null && r.a_shots_diff >= 6) || (r.a_da_diff !== null && r.a_da_diff >= 25))),
        CT_HEAVY_FAV_MINIMAL_WINS_TRAP_HOME: r => (r.target_ah >= 1.0 && r.h_win2_p !== null && r.h_win2_p <= 0.20 && r.a_loss2_p !== null && r.a_loss2_p <= 0.25),
        CT_HEAVY_FAV_MINIMAL_WINS_TRAP_AWAY: r => (r.target_ah <= -1.0 && r.a_win2_p !== null && r.a_win2_p <= 0.20 && r.h_loss2_p !== null && r.h_loss2_p <= 0.25),
        CT_DRAW_MAGNET_AGAINST_HALF_GOAL_HOME: r => (r.target_ah >= 0.25 && r.target_ah <= 0.75 && (r.h_draw_p ?? 0) >= 0.34 && (r.a_draw_p ?? 0) >= 0.34),
        CT_DRAW_MAGNET_AGAINST_HALF_GOAL_AWAY: r => (r.target_ah >= -0.75 && r.target_ah <= -0.25 && (r.h_draw_p ?? 0) >= 0.34 && (r.a_draw_p ?? 0) >= 0.34),
        DIR_HOME_WIN_DOMINANCE_AND_SIM: r => ((r.eff_win_gap ?? 0) >= 0.20 && (r.sim_gap ?? 0) >= 0.25),
        DIR_AWAY_WIN_DOMINANCE_AND_SIM: r => ((r.eff_win_gap ?? 0) <= -0.20 && (r.sim_gap ?? 0) <= -0.25),
        DIR_COMMON_HIERARCHY_PRO_HOME: r => (r.common_count >= 1 && (r.common_exig_gap ?? 0) >= 0.50 && (r.common_gd_gap ?? 0) >= 0.5),
        DIR_COMMON_HIERARCHY_PRO_AWAY: r => (r.common_count >= 1 && (r.common_exig_gap ?? 0) <= -0.50 && (r.common_gd_gap ?? 0) <= -0.5),
        DIR_DISCOUNTED_FAV_HOME_REPRICING: r => (r.h2h_win === 1 && (r.h2h_shift !== null && r.h2h_shift <= 0.0) && (r.status_vs_line ?? 0) >= 0.0),
        DIR_DISCOUNTED_FAV_AWAY_REPRICING: r => (r.h2h_win === -1 && (r.h2h_shift !== null && r.h2h_shift >= 0.0) && (r.status_vs_line ?? 0) <= 0.0),
        DIR_BLOWOUT_ENGINE_HOME: r => ((r.h_win2_p ?? 0) >= 0.45 && (r.a_loss2_p ?? 0) >= 0.40),
        DIR_BLOWOUT_ENGINE_AWAY: r => ((r.a_win2_p ?? 0) >= 0.45 && (r.h_loss2_p ?? 0) >= 0.40),
        DIR_UNDERVALUED_STATUS_HOME: r => ((r.status_vs_line ?? 0) >= 0.75 && (r.eff_win_gap ?? 0) >= 0.10),
        DIR_UNDERVALUED_STATUS_AWAY: r => ((r.status_vs_line ?? 0) <= -0.75 && (r.eff_win_gap ?? 0) <= -0.10),
    };

    function evaluateMatchTrainedRules(catCfg, feat) {
        const fired = [];
        const rules = Array.isArray(catCfg?.validated_rules) ? catCfg.validated_rules : [];
        const firedIds = new Set();

        rules.forEach(rule => {
            const pred = CATEGORY_RULE_PREDICATES[rule.id];
            if (typeof pred === 'function' && pred(feat)) {
                fired.push({ ...rule });
                firedIds.add(rule.id);
            }
        });

        // Detector transversal de Inflación por Último Resultado vs Jerarquía en Rivales Comunes
        // (Captura cruces donde un perro con pocas victorias sube tras ganar como No Fav frente a rival con mucho más rango en comunes)
        const homeInflatedDog = (
            (feat.h_rec_wp !== null && feat.h_rec_wp <= 0.35)
            && ((feat.h_own_cov_p ?? 0) >= 0.65 || (feat.h_last_wdl === 'W' && feat.h_last_exig !== null && feat.h_last_exig <= -0.25))
            && (feat.h_jump ?? 0) >= 0.50
        );
        const awayInflatedDog = (
            (feat.a_rec_wp !== null && feat.a_rec_wp <= 0.35)
            && ((feat.a_own_cov_p ?? 0) >= 0.65 || (feat.a_last_wdl === 'W' && feat.a_last_exig !== null && feat.a_last_exig <= -0.25))
            && (feat.a_jump ?? 0) >= 0.50
        );

        if (homeInflatedDog && feat.common_count >= 1 && (feat.common_exig_gap ?? 0) <= -0.75 && !firedIds.has('CT_HOME_DOG_INFLATED_LOW_WINS')) {
            fired.unshift({
                id: 'CT_STRUCTURAL_INFLATION_TRAP_HOME',
                kind: 'CONTRA',
                side: 'AWAY',
                title: 'Trampa Local Inflado vs Mayor Jerarquía Visitante en Comunes',
                desc: `Local viene cubriendo como perro con pocas victorias y sube fuerte de línea, pero ante rivales comunes el mercado dio ${fmtAvg(Math.abs(feat.common_exig_gap))}g más de rango al Visitante.`,
                wr: 58.4,
                lift_pp: 7.5,
                n: 279,
                test_wr: 58.5,
                impact_pts: 1.25,
            });
        } else if (awayInflatedDog && feat.common_count >= 1 && (feat.common_exig_gap ?? 0) >= 0.75 && !firedIds.has('CT_AWAY_DOG_INFLATED_LOW_WINS')) {
            fired.unshift({
                id: 'CT_STRUCTURAL_INFLATION_TRAP_AWAY',
                kind: 'CONTRA',
                side: 'HOME',
                title: 'Trampa Visitante Inflado vs Mayor Jerarquía Local en Comunes',
                desc: `Visitante viene inflado por cubrir líneas blandas con pocas victorias, pero ante rivales comunes el Local tuvo +${fmtAvg(feat.common_exig_gap)}g más de rango.`,
                wr: 58.4,
                lift_pp: 7.5,
                n: 279,
                test_wr: 58.5,
                impact_pts: 1.25,
            });
        }

        return fired;
    }

    function computeMatchAhVerdict(leftAh, rightAh, targetNowgoalAhRaw = '', commonAh = null, meta = {}) {
        const leftName = meta.homeName || meta.leftName || 'Local';
        const rightName = meta.awayName || meta.rightName || 'Visitante';
        const leftShort = shortTeamName(leftName, 12);
        const rightShort = shortTeamName(rightName, 12);
        const targetAhNum = parseAhNum(targetNowgoalAhRaw);
        const targetDisp = pickValidAh(targetNowgoalAhRaw);
        const totalScored = leftAh.scoredCount + rightAh.scoredCount;

        const catKey = resolveAhCategoryKey(targetAhNum);
        const catCfg = getCategoryEngineConfig(catKey);
        const w = catCfg.weights_5pt || {};
        const extraCtx = extractExtraMatchContext(meta.parentMatchId, meta);

        const leftRole = leftAh.todayRole || (targetAhNum !== null ? getRoleTag(targetAhNum) : '');
        const rightRole = rightAh.todayRole || (targetAhNum !== null ? getRoleTag(-targetAhNum) : '');
        const h2hInfo = meta.h2hInfo || null;
        const leftLast = meta.leftLast || (meta.leftRows ? extractLatestMatchSignal(meta.leftRows, 'home', '', targetNowgoalAhRaw) : leftAh.lastMatch);
        const rightLast = meta.rightLast || (meta.rightRows ? extractLatestMatchSignal(meta.rightRows, 'away', '', targetNowgoalAhRaw) : rightAh.lastMatch);

        const lCovPct = leftAh.ownDecided > 0 ? leftAh.ownDecidedPct : leftAh.ownCoverPct;
        const rCovPct = rightAh.ownDecided > 0 ? rightAh.ownDecidedPct : rightAh.ownCoverPct;
        const lSimPct = leftAh.simTodayDecided > 0 ? leftAh.simTodayDecidedPct : leftAh.simTodayCoverPct;
        const rSimPct = rightAh.simTodayDecided > 0 ? rightAh.simTodayDecidedPct : rightAh.simTodayCoverPct;

        const hWp = extraCtx.hSt.wp !== null ? extraCtx.hSt.wp : leftAh.winRatio;
        const aWp = extraCtx.aSt.wp !== null ? extraCtx.aSt.wp : rightAh.winRatio;
        const effWinGap = (hWp !== null && aWp !== null) ? (hWp - aWp) : null;
        const simGapRatio = (lSimPct !== null && rSimPct !== null) ? ((lSimPct - rSimPct) / 100) : null;
        const ownCovGapRatio = (lCovPct !== null && rCovPct !== null) ? ((lCovPct - rCovPct) / 100) : null;
        const statusVsLine = (leftAh.avgExig !== null && rightAh.avgExig !== null && targetAhNum !== null)
            ? Math.round(((leftAh.avgExig - rightAh.avgExig) - targetAhNum) * 100) / 100
            : null;
        const gdGap = (leftAh.avgGoalDiff !== null && rightAh.avgGoalDiff !== null)
            ? Math.round((leftAh.avgGoalDiff - rightAh.avgGoalDiff) * 100) / 100
            : null;
        const win2Gap = (leftAh.win2Ratio !== null && rightAh.win2Ratio !== null)
            ? (leftAh.win2Ratio - rightAh.win2Ratio)
            : null;

        const mapLastWdl = sig => {
            if (!sig) return null;
            if (sig.gf !== undefined && sig.ga !== undefined && sig.gf !== null && sig.ga !== null) {
                return sig.gf > sig.ga ? 'W' : (sig.gf < sig.ga ? 'L' : 'D');
            }
            if (sig.wdl === 'G' || sig.wdl === 'W') return 'W';
            if (sig.wdl === 'P' || sig.wdl === 'L') return 'L';
            if (sig.wdl === 'E' || sig.wdl === 'D') return 'D';
            return null;
        };
        const mapLastCov = sig => (sig?.ahCode === '✓' ? 1 : (sig?.ahCode === '✕' ? -1 : (sig?.ahCode === '=' ? 0 : null)));

        let h2hWinCode = null;
        let h2hShift = null;
        if (h2hInfo) {
            if (h2hInfo.ahWinnerSide === 'home') h2hWinCode = 1;
            else if (h2hInfo.ahWinnerSide === 'away') h2hWinCode = -1;
            else if (h2hInfo.ahWinnerSide === 'push') h2hWinCode = 0;
            if (typeof h2hInfo.ahDeltaNum === 'number' && Number.isFinite(h2hInfo.ahDeltaNum)) {
                h2hShift = h2hInfo.ahDeltaNum;
            }
        }

        const feat = {
            target_ah: targetAhNum ?? 0,
            eff_win_gap: effWinGap,
            sim_gap: simGapRatio,
            own_cov_gap: ownCovGapRatio,
            status_vs_line: statusVsLine,
            common_count: commonAh?.count || 0,
            common_exig_gap: commonAh?.exigGap ?? null,
            common_gd_gap: commonAh?.gdGap ?? null,
            gd_gap: gdGap,
            win2_gap: win2Gap,
            h2h_win: h2hWinCode,
            h2h_shift: h2hShift,
            h_wp: hWp,
            a_wp: aWp,
            h_rec_wp: leftAh.winRatio,
            a_rec_wp: rightAh.winRatio,
            h_win2_p: leftAh.win2Ratio,
            a_win2_p: rightAh.win2Ratio,
            h_loss2_p: leftAh.loss2Ratio,
            a_loss2_p: rightAh.loss2Ratio,
            h_draw_p: extraCtx.hSt.dp ?? leftAh.drawRatio,
            a_draw_p: extraCtx.aSt.dp ?? rightAh.drawRatio,
            h_own_cov_p: lCovPct !== null ? (lCovPct / 100) : null,
            a_own_cov_p: rCovPct !== null ? (rCovPct / 100) : null,
            h_jump: leftAh.todayVsHab,
            a_jump: rightAh.todayVsHab,
            h_last_wdl: mapLastWdl(leftLast),
            a_last_wdl: mapLastWdl(rightLast),
            h_last_exig: leftLast?.rowExig ?? null,
            a_last_exig: rightLast?.rowExig ?? null,
            h_last_cov: mapLastCov(leftLast),
            a_last_cov: mapLastCov(rightLast),
            h_shots_diff: extraCtx.hShotsDiff,
            a_shots_diff: extraCtx.aShotsDiff,
            h_da_diff: extraCtx.hDaDiff,
            a_da_diff: extraCtx.aDaDiff,
        };

        // Pesos calibrados de los 5 bloques según la categoría activa (normalizados a ~5.0)
        const rawB1 = Math.max(0.45, (w.eff_win_gap || 0) + (w.win2_gap || 0) + 0.35 * (w.gd_gap || 0));
        const rawB2 = Math.max(0.55, (w.common_exig_gap || 0) + (w.common_gd_gap || 0));
        const rawB3 = Math.max(0.55, (w.status_vs_line || 0) + 0.45 * (w.gd_gap || 0));
        const rawB4 = Math.max(0.55, (w.sim_gap || 0));
        const rawB5 = Math.max(0.40, (w.h2h_win || 0) + 0.35);
        const rawSum = rawB1 + rawB2 + rawB3 + rawB4 + rawB5;
        const scaleW = v => Math.round((v / rawSum) * 5.0 * 100) / 100;
        const wWins = scaleW(rawB1);
        const wCom = scaleW(rawB2);
        const wStat = scaleW(rawB3);
        const wSim = scaleW(rawB4);
        const wCtx = scaleW(rawB5);

        const absTarget = targetAhNum !== null ? Math.abs(targetAhNum) : 0;

        // --- Pilar 1: Victorias Reales y Pegada (no cobertura cosmética) ---
        let winHomePts = 0;
        let winAwayPts = 0;
        if (effWinGap !== null) {
            if (effWinGap >= 0.22) winHomePts = wWins;
            else if (effWinGap >= 0.11) winHomePts = wWins * 0.55;
            else if (effWinGap <= -0.22) winAwayPts = wWins;
            else if (effWinGap <= -0.11) winAwayPts = wWins * 0.55;
        }
        if (absTarget >= 1.0 && win2Gap !== null) {
            if (win2Gap >= 0.25) winHomePts = Math.max(winHomePts, wWins);
            else if (win2Gap <= -0.25) winAwayPts = Math.max(winAwayPts, wWins);
        }
        const hWinTxt = extraCtx.hSt.v !== null && extraCtx.hSt.pj
            ? `Loc: ${leftAh.wins}/${leftAh.scoredCount} rec · Liga ${extraCtx.hSt.v}/${extraCtx.hSt.pj}V`
            : `Local: V${leftAh.wins} E${leftAh.draws} D${leftAh.losses}${absTarget >= 1.0 ? ` (2+g: ${leftAh.win2plus})` : ''}`;
        const aWinTxt = extraCtx.aSt.v !== null && extraCtx.aSt.pj
            ? `Vis: ${rightAh.wins}/${rightAh.scoredCount} rec · Liga ${extraCtx.aSt.v}/${extraCtx.aSt.pj}V`
            : `Vis: V${rightAh.wins} E${rightAh.draws} D${rightAh.losses}${absTarget >= 1.0 ? ` (2+g: ${rightAh.win2plus})` : ''}`;
        const winTip = `Factor Cantidad de Victorias (peso ${wWins}pt en ${catKey}): ${hWinTxt} | ${aWinTxt}`;

        // --- Pilar 2: Jerarquía en Rivales Comunes (Regla de 3 real ajustada por sede) ---
        let comHomePts = 0;
        let comAwayPts = 0;
        let comV1 = 'Sin rivales comunes';
        let comV2 = 'Sin referencia cruzada';
        let comTip = 'Sin rivales comunes en la liga';
        if (commonAh && commonAh.count > 0) {
            const exG = commonAh.exigGap;
            const resG = commonAh.resGap ?? null;
            const gdG = commonAh.gdGap ?? 0;
            const hasSameVenuePair = Boolean(commonAh.pairs && commonAh.pairs.some(p => p.sameVenue));
            const venueBoost = hasSameVenuePair ? 1.0 : 0.85;

            if (resG !== null && Math.abs(resG) >= 0.45) {
                if (resG >= 0.75 || (resG >= 0.45 && ((exG ?? 0) >= 0 || commonAh.leftBetter > commonAh.rightBetter))) {
                    comHomePts = wCom * venueBoost;
                } else if (resG <= -0.75 || (resG <= -0.45 && ((exG ?? 0) <= 0 || commonAh.rightBetter > commonAh.leftBetter))) {
                    comAwayPts = wCom * venueBoost;
                } else if (resG >= 0.45) {
                    comHomePts = wCom * 0.65;
                } else {
                    comAwayPts = wCom * 0.65;
                }
            } else if (exG !== null) {
                if (exG >= 0.75 || (exG >= 0.45 && gdG >= 0.5)) comHomePts = wCom * venueBoost;
                else if (exG >= 0.35) comHomePts = wCom * 0.55;
                else if (exG <= -0.75 || (exG <= -0.45 && gdG <= -0.5)) comAwayPts = wCom * venueBoost;
                else if (exG <= -0.35) comAwayPts = wCom * 0.55;
                else if (commonAh.leftBetter > commonAh.rightBetter) comHomePts = wCom * 0.50;
                else if (commonAh.rightBetter > commonAh.leftBetter) comAwayPts = wCom * 0.50;
            } else {
                if (commonAh.leftBetter > commonAh.rightBetter) comHomePts = wCom * 0.60;
                else if (commonAh.rightBetter > commonAh.leftBetter) comAwayPts = wCom * 0.60;
            }

            let mainGapTxt = `${commonAh.count} comunes`;
            if (resG !== null && Math.abs(resG) >= 0.30) {
                mainGapTxt = resG > 0 ? `Loc +${fmtAvg(resG)}g vs lín.` : `Vis +${fmtAvg(Math.abs(resG))}g vs lín.`;
            } else if (exG !== null) {
                mainGapTxt = Math.abs(exG) < 0.15 ? 'Rango parejo' : (exG > 0 ? `Loc +${fmtAvg(exG)}g aj.` : `Vis +${fmtAvg(Math.abs(exG))}g aj.`);
            }
            comV1 = `${commonAh.count} com. · ${mainGapTxt}`;
            const ahOnlyPart = (commonAh.ahOnlyCount || 0) > 0
                ? ` · Solo AH ${commonAh.ahOnlyLeft}-${commonAh.ahOnlyRight}`
                : '';
            comV2 = `Regla de 3: Loc ${commonAh.leftBetter} · Ning ${commonAh.equal} · Vis ${commonAh.rightBetter}${ahOnlyPart}${hasSameVenuePair ? ' (misma sede)' : ''}`;
            comTip = `Rivales comunes (${commonAh.rivalNames ? commonAh.rivalNames.join(', ') : commonAh.count}, peso ${wCom}pt): ΔResidual = ${fmtSigned(resG)}g · ΔAH aj. = ${fmtSigned(exG)}g · ΔGoles = ${fmtSigned(commonAh.gdGap)}g`;
        }

        // --- Pilar 3: Estatus Habitual vs Línea de Hoy (Detector de Inflación) ---
        let statHomePts = 0;
        let statAwayPts = 0;
        const hInflated = (leftAh.todayVsHab ?? 0) >= 0.50 && (leftAh.winRatio ?? 1) <= 0.35;
        const aInflated = (rightAh.todayVsHab ?? 0) >= 0.50 && (rightAh.winRatio ?? 1) <= 0.35;
        if (hInflated && !aInflated) {
            statAwayPts = wStat;
        } else if (aInflated && !hInflated) {
            statHomePts = wStat;
        } else if (statusVsLine !== null) {
            if (statusVsLine >= 0.60) statHomePts = wStat;
            else if (statusVsLine >= 0.30) statHomePts = wStat * 0.55;
            else if (statusVsLine <= -0.60) statAwayPts = wStat;
            else if (statusVsLine <= -0.30) statAwayPts = wStat * 0.55;
        } else if (gdGap !== null) {
            if (gdGap >= 0.75) statHomePts = wStat * 0.6;
            else if (gdGap <= -0.75) statAwayPts = wStat * 0.6;
        }
        const fmtJump = (avgEx, jump, inf) => {
            if (avgEx === null) return 's/d';
            const base = formatTeamExigLabel(avgEx);
            if (inf) return `${base} (⚠️ inflado)`;
            if (jump === null) return base;
            if (jump >= 0.35) return `${base} (+exig)`;
            if (jump <= -0.35) return `${base} (aliviado)`;
            return `${base} (media)`;
        };
        const statV1 = `Local: ${fmtJump(leftAh.avgExig, leftAh.todayVsHab, hInflated)}`;
        const statV2 = `Vis: ${fmtJump(rightAh.avgExig, rightAh.todayVsHab, aInflated)}`;
        const statTip = `Estatus AH habitual vs Línea de hoy (peso ${wStat}pt): Local ${formatTeamExigLabel(leftAh.avgExig)} → ${formatTeamExigLabel(leftAh.todayExig)} | Vis ${formatTeamExigLabel(rightAh.avgExig)} → ${formatTeamExigLabel(rightAh.todayExig)}. Penaliza subidas infladas con pocas victorias.`;

        // --- Pilar 4: Simulación a la Línea Exacta de Hoy (sin trampa de n=1) ---
        let simHomePts = 0;
        let simAwayPts = 0;
        if (leftAh.simTodayDecided >= 2 && rightAh.simTodayDecided >= 2 && simGapRatio !== null) {
            if (simGapRatio >= 0.30) simHomePts = wSim;
            else if (simGapRatio >= 0.16) simHomePts = wSim * 0.55;
            else if (simGapRatio <= -0.30) simAwayPts = wSim;
            else if (simGapRatio <= -0.16) simAwayPts = wSim * 0.55;
        } else if (leftAh.sameDecided >= 2 && rightAh.sameDecided >= 2 && leftAh.sameDecidedPct !== null && rightAh.sameDecidedPct !== null) {
            const sGap = leftAh.sameDecidedPct - rightAh.sameDecidedPct;
            if (sGap >= 25) simHomePts = wSim * 0.8;
            else if (sGap <= -25) simAwayPts = wSim * 0.8;
        }
        const simV1 = targetAhNum !== null
            ? `Loc Hoy: ${leftAh.simTodayCover}/${leftAh.simTodayTotal} (Propia ${leftAh.ownCover}/${leftAh.ahScoredCount})`
            : `Local: ${leftAh.ownCover}/${leftAh.ahScoredCount} cubre`;
        const simV2 = targetAhNum !== null
            ? `Vis Hoy: ${rightAh.simTodayCover}/${rightAh.simTodayTotal} (Propia ${rightAh.ownCover}/${rightAh.ahScoredCount})`
            : `Vis: ${rightAh.ownCover}/${rightAh.ahScoredCount} cubre`;
        const simTip = `Simulación exacta con la línea de hoy (peso ${wSim}pt, exige muestra >=2 para evitar falsos 0/1): ${simV1} | ${simV2}`;

        // --- Pilar 5: Último Partido + Volumen + H2H Directo ---
        let ctxHomePts = 0;
        let ctxAwayPts = 0;
        if (h2hWinCode === 1) ctxHomePts += wCtx * 0.55;
        else if (h2hWinCode === -1) ctxAwayPts += wCtx * 0.55;

        // No premiar haber ganado como No Favorito si hoy salta inflado con pocas victorias
        const lLastWonDogInflated = feat.h_last_wdl === 'W' && (feat.h_last_exig ?? 0) <= -0.25 && hInflated;
        const rLastWonDogInflated = feat.a_last_wdl === 'W' && (feat.a_last_exig ?? 0) <= -0.25 && aInflated;
        if (!lLastWonDogInflated && leftLast?.ahCode === '✓' && rightLast?.ahCode === '✕' && (feat.common_exig_gap ?? 0) > -0.5) {
            ctxHomePts += wCtx * 0.45;
        } else if (!rLastWonDogInflated && rightLast?.ahCode === '✓' && leftLast?.ahCode === '✕' && (feat.common_exig_gap ?? 0) < 0.5) {
            ctxAwayPts += wCtx * 0.45;
        }
        if ((feat.h_shots_diff ?? 0) >= 6 || (feat.h_da_diff ?? 0) >= 25) ctxHomePts += wCtx * 0.4;
        if ((feat.a_shots_diff ?? 0) >= 6 || (feat.a_da_diff ?? 0) >= 25) ctxAwayPts += wCtx * 0.4;
        ctxHomePts = Math.min(wCtx, ctxHomePts);
        ctxAwayPts = Math.min(wCtx, ctxAwayPts);

        const fmtLastSmart = (lbl, sig, infFlag) => {
            if (!sig || !sig.ahCode) return `${lbl}: s/d`;
            const wWord = sig.ahCode === '✓' ? 'Cubrió' : (sig.ahCode === '✕' ? 'Falló' : 'Nulo');
            const rTag = roleHumanLabel(sig.prevRole);
            return `${lbl}: ${wWord}${rTag ? ` (${rTag})` : ''}${infFlag ? ' ⚠️' : ''}`;
        };
        const ctxV1 = h2hInfo && h2hInfo.score
            ? `H2H ${h2hInfo.score} · ${fmtLastSmart('Loc', leftLast, lLastWonDogInflated)}`
            : fmtLastSmart('Local', leftLast, lLastWonDogInflated);
        const ctxV2 = fmtLastSmart('Vis', rightLast, rLastWonDogInflated);
        const ctxTip = `Contexto Última Previa + H2H (peso ${wCtx}pt): ${ctxV1} | ${ctxV2}${extraCtx.isNeutralVenue ? ' · Sede neutra detectada' : ''}`;

        const rawChecks = [
            { k: 'Victorias y Pegada', v1: hWinTxt, v2: aWinTxt, homePts: winHomePts, awayPts: winAwayPts, tip: winTip, isEmpty: totalScored === 0 },
            { k: 'Rivales Comunes', v1: comV1, v2: comV2, homePts: comHomePts, awayPts: comAwayPts, tip: comTip, isEmpty: !commonAh || commonAh.count === 0 },
            { k: 'Estatus vs Línea', v1: statV1, v2: statV2, homePts: statHomePts, awayPts: statAwayPts, tip: statTip, isEmpty: leftAh.avgExig === null && rightAh.avgExig === null },
            { k: 'Simulación Hoy', v1: simV1, v2: simV2, homePts: simHomePts, awayPts: simAwayPts, tip: simTip, isEmpty: leftAh.ahScoredCount === 0 && rightAh.ahScoredCount === 0 },
            { k: 'Último y H2H', v1: ctxV1, v2: ctxV2, homePts: ctxHomePts, awayPts: ctxAwayPts, tip: ctxTip, isEmpty: !leftLast && !rightLast && !h2hInfo },
        ];

        // --- Evaluar Reglas Entrenadas (Contraintuitivas + Directas) de esta Categoría ---
        const triggeredRules = evaluateMatchTrainedRules(catCfg, feat);
        let ruleHomeBonus = 0;
        let ruleAwayBonus = 0;
        let hasContraHome = false; // regla CONTRA que va a favor de HOME (contra AWAY)
        let hasContraAway = false; // regla CONTRA que va a favor de AWAY (contra HOME)

        triggeredRules.forEach(tr => {
            const pts = Number(tr.impact_pts) || 0.6;
            if (tr.side === 'HOME') {
                ruleHomeBonus += pts;
                if (tr.kind === 'CONTRA') hasContraHome = true;
            } else if (tr.side === 'AWAY') {
                ruleAwayBonus += pts;
                if (tr.kind === 'CONTRA') hasContraAway = true;
            }
        });
        ruleHomeBonus = Math.min(2.0, ruleHomeBonus);
        ruleAwayBonus = Math.min(2.0, ruleAwayBonus);

        // Si es sede neutra, eliminamos cualquier micro-sesgo por localía
        let rawHome = rawChecks.reduce((acc, c) => acc + c.homePts, 0) + ruleHomeBonus;
        let rawAway = rawChecks.reduce((acc, c) => acc + c.awayPts, 0) + ruleAwayBonus;
        if (hasContraAway && !hasContraHome) rawHome *= 0.65;
        if (hasContraHome && !hasContraAway) rawAway *= 0.65;

        const homeTotal = Math.min(5, Math.round(rawHome * 2) / 2);
        const awayTotal = Math.min(5, Math.round(rawAway * 2) / 2);

        let dir = 'NEUTRAL';
        let score5 = Math.max(homeTotal, awayTotal);
        if (homeTotal > awayTotal) {
            dir = 'HOME';
            score5 = homeTotal;
        } else if (awayTotal > homeTotal) {
            dir = 'AWAY';
            score5 = awayTotal;
        }
        const margin = Math.round(Math.abs(homeTotal - awayTotal) * 10) / 10;

        // Probabilidad estimada calibrada sobre la base empírica real de esta categoría
        const baseHomeWr = Number(catCfg.baseline?.home_cover_wr) || 50;
        const baseAwayWr = Number(catCfg.baseline?.away_cover_wr) || 50;
        let estWinPct = null;
        if (dir === 'HOME') {
            const bestRuleWr = triggeredRules.filter(r => r.side === 'HOME').reduce((m, r) => Math.max(m, Number(r.wr) || 0), 0);
            estWinPct = Math.min(72, Math.round(Math.max(baseHomeWr + margin * 3.2, bestRuleWr)));
        } else if (dir === 'AWAY') {
            const bestRuleWr = triggeredRules.filter(r => r.side === 'AWAY').reduce((m, r) => Math.max(m, Number(r.wr) || 0), 0);
            estWinPct = Math.min(72, Math.round(Math.max(baseAwayWr + margin * 3.2, bestRuleWr)));
        }

        const hasValidatedHomeRule = triggeredRules.some(r => r.side === 'HOME');
        const hasValidatedAwayRule = triggeredRules.some(r => r.side === 'AWAY');
        const commonBlocksHome = Boolean(commonAh && commonAh.count > 0 && (commonAh.rightBetter > commonAh.leftBetter || (commonAh.resGap !== null && commonAh.resGap <= -0.50)));
        const commonBlocksAway = Boolean(commonAh && commonAh.count > 0 && (commonAh.leftBetter > commonAh.rightBetter || (commonAh.resGap !== null && commonAh.resGap >= 0.50)));
        const commonSupportsHome = Boolean(commonAh && commonAh.count > 0 && commonAh.leftBetter > commonAh.rightBetter && (commonAh.resGap === null || commonAh.resGap >= 0.25));
        const commonSupportsAway = Boolean(commonAh && commonAh.count > 0 && commonAh.rightBetter > commonAh.leftBetter && (commonAh.resGap === null || commonAh.resGap <= -0.25));

        const lSimRate = leftAh.simTodayDecided > 0 ? (leftAh.simTodayCover / leftAh.simTodayDecided) : null;
        const rSimRate = rightAh.simTodayDecided > 0 ? (rightAh.simTodayCover / rightAh.simTodayDecided) : null;
        const homeWeakLock = Boolean(
            leftAh.scoredCount >= 4
            && leftAh.winRatio !== null && leftAh.winRatio <= 0.25
            && leftAh.simTodayDecided >= 3 && lSimRate !== null && lSimRate <= 0.25
            && !(hasContraHome && commonSupportsHome)
        );
        const awayWeakLock = Boolean(
            rightAh.scoredCount >= 4
            && rightAh.winRatio !== null && rightAh.winRatio <= 0.25
            && rightAh.simTodayDecided >= 3 && rSimRate !== null && rSimRate <= 0.25
            && !(hasContraAway && commonSupportsAway)
        );

        let verdict = { code: 'NEUTRAL', label: '⚖️ NO BET', cls: 'is-neutral' };
        if (totalScored < 3 || (leftAh.ahScoredCount === 0 && rightAh.ahScoredCount === 0)) {
            verdict = { code: 'LOW_SAMPLE', label: '⏳ Muestra corta', cls: 'is-low-sample' };
            score5 = 0;
        } else if (dir === 'HOME' && !homeWeakLock) {
            if (score5 >= 4.0 && margin >= 2.0) {
                verdict = { code: 'STRONG_HOME_AH', label: `${hasContraHome ? '⚡ ' : '🔥 '}++${leftShort}`, cls: 'is-strong-home' };
            } else if ((score5 >= 3.5 && margin >= 1.5) || (score5 >= 3.0 && margin >= 1.5 && hasValidatedHomeRule && !commonBlocksHome)) {
                verdict = { code: 'HOME_AH', label: `${hasContraHome ? '⚡ ' : '▲ '}+${leftShort}`, cls: 'is-home' };
            }
        } else if (dir === 'AWAY' && !awayWeakLock) {
            if (score5 >= 4.0 && margin >= 2.0) {
                verdict = { code: 'STRONG_AWAY_AH', label: `${hasContraAway ? '⚡ ' : '🔥 '}++${rightShort}`, cls: 'is-strong-away' };
            } else if ((score5 >= 3.5 && margin >= 1.5) || (score5 >= 3.0 && margin >= 1.5 && hasValidatedAwayRule && !commonBlocksAway)) {
                verdict = { code: 'AWAY_AH', label: `${hasContraAway ? '⚡ ' : '▲ '}+${rightShort}`, cls: 'is-away' };
            }
        }

        const checks = rawChecks.map(c => {
            if (c.isEmpty) {
                return { ...c, tone: 'is-empty', icon: '○' };
            }
            if (dir === 'HOME' || dir === 'AWAY') {
                const favPts = dir === 'HOME' ? c.homePts : c.awayPts;
                const oppPts = dir === 'HOME' ? c.awayPts : c.homePts;
                if (favPts > oppPts + 0.15) return { ...c, tone: 'is-ok', icon: '✔' };
                if (oppPts > favPts + 0.15) return { ...c, tone: 'is-contra', icon: '✖' };
                return { ...c, tone: 'is-mid', icon: '➖' };
            }
            if (c.homePts > c.awayPts + 0.15) return { ...c, tone: 'is-ok', icon: '▲' };
            if (c.awayPts > c.homePts + 0.15) return { ...c, tone: 'is-contra', icon: '▼' };
            return { ...c, tone: 'is-mid', icon: '➖' };
        });

        const weightsSummary = `Victorias ${wWins} · Comunes ${wCom} · Estatus ${wStat} · Sim.Hoy ${wSim} · Previa/H2H ${wCtx}`;

        return {
            score: score5,
            score5,
            homeTotal,
            awayTotal,
            dir,
            verdict,
            checks,
            targetAhNum,
            targetDisp,
            headerLabel: formatMatchAhHeader(targetNowgoalAhRaw, leftName, rightName),
            leftShort,
            rightShort,
            h2hInfo,
            commonAh,
            catKey,
            catCfg,
            triggeredRules,
            estWinPct,
            isNeutralVenue: extraCtx.isNeutralVenue,
            weightsSummary,
        };
    }

    // ----------------------------------------------------------------------
    // Tablero Semáforo Visual Grande 0-5 (Nota grande izquierda + 5 checks claros)
    // ----------------------------------------------------------------------
    function renderDotsOnlyHtml(score5, toneCls = 'is-neutral', titleText = '') {
        const val = Math.max(0, Math.min(5, Number(score5) || 0));
        const valText = Number.isInteger(val) ? `${val}/5` : `${val.toFixed(1)}/5`;
        const pips = [];
        for (let i = 1; i <= 5; i += 1) {
            const rem = val - (i - 1);
            let pipCls = 'is-empty';
            if (rem >= 0.99) pipCls = 'is-full';
            else if (rem >= 0.45) pipCls = 'is-half';
            pips.push(`<span class="mkt-dot-pip ${pipCls}"></span>`);
        }
        return `<span class="mkt-dots ${escHtml(toneCls)}" title="${escHtml(titleText || `Puntuación ${valText}`)}">${pips.join('')}</span>`;
    }

    function renderFiveDotsHtml(score5, toneCls = 'is-neutral', titleText = '') {
        const val = Math.max(0, Math.min(5, Number(score5) || 0));
        const valText = Number.isInteger(val) ? `${val}/5` : `${val.toFixed(1)}/5`;
        return `<span class="mkt-score-gauge ${escHtml(toneCls)}" title="${escHtml(titleText || `Puntuación ${valText}`)}">${renderDotsOnlyHtml(val, toneCls, titleText)}<span class="mkt-score-num">${valText}</span></span>`;
    }

    function renderFiveChecksHtml(checks) {
        return `<div class="mkt-checks-5">${checks.map(c => `
            <div class="mkt-chk ${escHtml(c.tone)}" title="${escHtml(c.tip || '')}">
                <div class="mkt-chk-head">
                    <span class="mkt-chk-icon" aria-hidden="true">${escHtml(c.icon || '○')}</span>
                    <span class="mkt-chk-k">${escHtml(c.k)}</span>
                </div>
                <div class="mkt-chk-v">${escHtml(c.v1)}</div>
                ${c.v2 ? `<div class="mkt-chk-sub">${escHtml(c.v2)}</div>` : ''}
            </div>`).join('')}</div>`;
    }

    async function fetchCrMatchStatsCached(meta, forceReload = false) {
        const cache = global.__mktMatchStatsCache || (global.__mktMatchStatsCache = new Map());
        const mid = String(meta?.matchId || '').replace(/\D/g, '');
        const cKeyId = mid ? `id:${mid}` : '';
        const cKeyMeta = `meta:${meta?.rowHome || ''}|${meta?.rowAway || ''}|${meta?.date || ''}|${meta?.score || ''}`;
        if (!forceReload) {
            const hit = (cKeyId && cache.get(cKeyId)) || cache.get(cKeyMeta);
            if (hit) return hit;
        }
        const resp = await fetch('/api/match_stats', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                match_id: mid,
                parent_match_id: String(meta?.parentMatchId || '').replace(/\D/g, ''),
                row_date: meta?.date || '',
                row_home: meta?.rowHome || '',
                row_away: meta?.rowAway || '',
                row_score: meta?.score || '',
                row_ah: meta?.ah || '',
                row_ou: meta?.ou || '',
                row_home_red: meta?.homeRed ?? '',
                row_away_red: meta?.awayRed ?? '',
            }),
        });
        const data = await resp.json();
        if (!resp.ok || data.status !== 'success') {
            throw new Error(data.error || 'No se pudieron descargar las estadísticas');
        }
        const finalId = String(data.match_id || mid || '').replace(/\D/g, '');
        if (finalId) cache.set(`id:${finalId}`, data);
        if (cKeyId) cache.set(cKeyId, data);
        cache.set(cKeyMeta, data);
        return data;
    }

    function parseCrMatchStatsForTeam(apiData, meta) {
        const parseIntStat = (v) => {
            if (v === undefined || v === null || v === '') return null;
            const m = String(v).match(/(\d+)/);
            return m ? parseInt(m[0], 10) : null;
        };

        const kTeam = normRivalKey(meta?.teamName || '');
        const kRowHome = normRivalKey(meta?.rowHome || '');
        const kRowAway = normRivalKey(meta?.rowAway || '');
        let teamIsHome = Boolean(meta?.teamIsHome);
        if (kTeam && kRowHome && kTeam === kRowHome) {
            teamIsHome = true;
        } else if (kTeam && kRowAway && kTeam === kRowAway) {
            teamIsHome = false;
        }

        const rawPairs = {
            shotsTarget: null,
            shotsTotal: null,
            dangerousAttacks: null,
            totalAttacks: null,
            corners: null,
            possession: null,
        };
        let rawReds = null;

        const statsList = Array.isArray(apiData?.stats) ? apiData.stats : [];
        statsList.forEach(s => {
            if (!s) return;
            const name = String(s.name || s.label || s.stat_name || '').toLowerCase().trim();
            const h = parseIntStat(s.home);
            const a = parseIntStat(s.away);
            if (h === null || a === null) return;

            if ((name.includes('puerta') || name.includes('target') || name.includes('shots on goal')) && rawPairs.shotsTarget === null) {
                rawPairs.shotsTarget = [h, a];
            } else if ((name.includes('tiro') || name.includes('shot'))
                && !name.includes('puerta') && !name.includes('target')
                && !name.includes('off') && !name.includes('fuera')
                && !name.includes('blocked') && !name.includes('bloque')
                && rawPairs.shotsTotal === null) {
                rawPairs.shotsTotal = [h, a];
            } else if ((name.includes('peligros') || name.includes('dangerous')) && rawPairs.dangerousAttacks === null) {
                rawPairs.dangerousAttacks = [h, a];
            } else if ((name.includes('ataque') || name.includes('attack'))
                && !name.includes('peligros') && !name.includes('dangerous')
                && rawPairs.totalAttacks === null) {
                rawPairs.totalAttacks = [h, a];
            } else if ((name.includes('córner') || name.includes('corner') || name.includes('saque de esquina')) && rawPairs.corners === null) {
                rawPairs.corners = [h, a];
            } else if ((name.includes('posesi') || name.includes('possession')) && rawPairs.possession === null) {
                rawPairs.possession = [h, a];
            } else if ((s.is_red_card || name.includes('roja') || name.includes('red card') || name === 'rcard') && rawReds === null) {
                rawReds = [h, a];
            }
        });

        if (rawReds === null) {
            const hr = parseIntStat(apiData?.home_red ?? meta?.homeRed);
            const ar = parseIntStat(apiData?.away_red ?? meta?.awayRed);
            if (hr !== null || ar !== null) {
                rawReds = [hr ?? 0, ar ?? 0];
            }
        }

        const orientPair = (pair) => {
            if (!pair) return null;
            const forVal = teamIsHome ? pair[0] : pair[1];
            const agVal = teamIsHome ? pair[1] : pair[0];
            return { forVal, agVal, net: forVal - agVal };
        };

        const metrics = {
            shotsTarget: orientPair(rawPairs.shotsTarget),
            shotsTotal: orientPair(rawPairs.shotsTotal),
            dangerousAttacks: orientPair(rawPairs.dangerousAttacks),
            totalAttacks: orientPair(rawPairs.totalAttacks),
            corners: orientPair(rawPairs.corners),
            possession: orientPair(rawPairs.possession),
        };
        const reds = rawReds
            ? { forVal: teamIsHome ? rawReds[0] : rawReds[1], agVal: teamIsHome ? rawReds[1] : rawReds[0] }
            : { forVal: 0, agVal: 0 };

        const hasAny = Boolean(
            metrics.shotsTarget || metrics.shotsTotal || metrics.dangerousAttacks
            || metrics.totalAttacks || metrics.corners || metrics.possession
        );

        const ouLine = pickValidOu(apiData?.ou_line, meta?.ou || '');
        const ahLine = pickValidAh(apiData?.ah_line, meta?.ah || '');
        return { hasAny, teamIsHome, metrics, reds, ouLine, ahLine };
    }

    function renderCrMiniStatsCardHtml(parsed, meta, sideRole, errorMsg = '') {
        const sideCls = sideRole === 'home' ? 'is-home' : 'is-away';
        const sideLabel = sideRole === 'home' ? 'LOC' : 'VIS';
        const isOurHome = Boolean(parsed ? parsed.teamIsHome : meta?.teamIsHome);
        const teamShort = shortTeamName(meta?.teamName || '', 14);
        const rivalShort = shortTeamName(meta?.rivalName || '', 14);
        const homeNameReal = shortTeamName(meta?.rowHome || (isOurHome ? meta?.teamName : meta?.rivalName) || '', 14);
        const awayNameReal = shortTeamName(meta?.rowAway || (isOurHome ? meta?.rivalName : meta?.teamName) || '', 14);
        const venueChar = isOurHome ? 'H' : 'V';
        const venueCls = venueChar === 'H' ? 'is-h' : 'is-v';
        const scoreDisp = meta?.score || '-';
        const ouDisp = parsed?.ouLine || meta?.ou || '';
        const ahDisp = parsed?.ahLine || meta?.ah || '';
        const reds = parsed?.reds || { forVal: 0, agVal: 0 };
        const hasRed = reds.forVal > 0 || reds.agVal > 0;
        const redPillHtml = hasRed
            ? `<span class="mkt-cr-mini-red" title="Tarjetas rojas (${teamShort} ${reds.forVal} - ${reds.agVal} ${rivalShort})">🟥 ${reds.forVal}:${reds.agVal}</span>`
            : '';

        const leftNameHtml = isOurHome
            ? `<strong class="mkt-cr-mini-tname">${escHtml(homeNameReal)}</strong>`
            : `<span class="mkt-cr-mini-rname">${escHtml(homeNameReal)}</span>`;
        const rightNameHtml = isOurHome
            ? `<span class="mkt-cr-mini-rname">${escHtml(awayNameReal)}</span>`
            : `<strong class="mkt-cr-mini-tname">${escHtml(awayNameReal)}</strong>`;

        const headerHtml = `
            <div class="mkt-cr-mini-head">
                <div class="mkt-cr-mini-title">
                    <span class="mkt-cr-side-tag ${sideCls}">${sideLabel}</span>
                    <span class="mkt-cr-venue-badge ${venueCls}">${venueChar}</span>
                    ${leftNameHtml}
                    <span class="mkt-cr-mini-score">${escHtml(scoreDisp)}</span>
                    ${rightNameHtml}
                </div>
                <div class="mkt-cr-mini-badges">
                    ${ahDisp ? `<span class="mkt-cr-mini-chip">AH ${escHtml(ahDisp)}</span>` : ''}
                    ${ouDisp ? `<span class="mkt-cr-mini-chip is-ou">O/U ${escHtml(ouDisp)}</span>` : ''}
                    ${redPillHtml}
                </div>
            </div>
        `;

        if (errorMsg || !parsed || !parsed.hasAny) {
            return `
                <div class="mkt-cr-mini-card ${sideCls}">
                    ${headerHtml}
                    <div class="mkt-cr-mini-empty">
                        <span>${escHtml(errorMsg || 'Sin stats disponibles en NowGoal')}</span>
                        <button type="button" class="mkt-cr-mini-retry-btn" data-mkt-cr-cmp-retry="1" title="Reintentar descargar estadísticas">🔄 Reintentar</button>
                    </div>
                </div>
            `;
        }

        const shotsTotalMetric = parsed.metrics.shotsTotal;
        const rowDefs = [
            { key: 'shotsTotal', icon: '⚽', label: 'Tiros' },
            { key: 'shotsTarget', icon: '🎯', label: 'A Puerta' },
            { key: 'dangerousAttacks', icon: '⚡', label: 'At. Peligrosos' },
            { key: 'totalAttacks', icon: '↗', label: 'Ataques' },
        ];

        const rowsHtml = rowDefs.map(def => {
            const m = parsed.metrics[def.key];
            if (!m) return '';
            const total = m.forVal + m.agVal;
            const forPct = total > 0 ? Math.round((m.forVal / total) * 100) : 50;
            const agPct = total > 0 ? (100 - forPct) : 50;
            const forCls = m.net > 0 ? 'is-win' : (m.net < 0 ? 'is-loss' : 'is-tie');
            const agCls = m.net < 0 ? 'is-win' : (m.net > 0 ? 'is-loss' : 'is-tie');
            const netCls = m.net > 0 ? 'is-pos' : (m.net < 0 ? 'is-neg' : 'is-zero');
            const netTxt = m.net > 0 ? `+${m.net}` : `${m.net}`;
            const accBadge = (def.key === 'shotsTarget' && shotsTotalMetric && shotsTotalMetric.forVal > 0)
                ? `<span class="mkt-cr-stat-acc" title="Puntería a puerta: ${m.forVal}/${shotsTotalMetric.forVal}">${Math.round((m.forVal / shotsTotalMetric.forVal) * 100)}%</span>`
                : '';
            const rowCls = def.key === 'totalAttacks' ? 'mkt-cr-stat-row is-secondary' : 'mkt-cr-stat-row';

            return `
                <div class="${rowCls}">
                    <span class="mkt-cr-stat-lbl">${def.icon} ${def.label}${accBadge}</span>
                    <div class="mkt-cr-stat-vals">
                        <span class="mkt-cr-stat-num ${forCls}">${m.forVal}</span>
                        <div class="mkt-cr-stat-bar" title="${escHtml(teamShort)} ${m.forVal} (${forPct}%) vs ${m.agVal} (${agPct}%) ${escHtml(rivalShort)}">
                            <span class="mkt-cr-bar-for ${sideCls}" style="width:${forPct}%"></span>
                            <span class="mkt-cr-bar-ag" style="width:${agPct}%"></span>
                        </div>
                        <span class="mkt-cr-stat-num ${agCls}">${m.agVal}</span>
                        <span class="mkt-cr-stat-net ${netCls}" title="Balance neto (${teamShort} − ${rivalShort})">${netTxt}</span>
                    </div>
                </div>
            `;
        }).filter(Boolean).join('');

        const footParts = [];
        if (parsed.metrics.corners) {
            footParts.push(`🚩 Córners ${parsed.metrics.corners.forVal}-${parsed.metrics.corners.agVal}`);
        }
        if (parsed.metrics.possession) {
            footParts.push(`🕒 Pos. ${parsed.metrics.possession.forVal}%`);
        }
        const footHtml = footParts.length
            ? `<div class="mkt-cr-mini-foot">${footParts.map(p => `<span>${escHtml(p)}</span>`).join('')}</div>`
            : '';

        return `
            <div class="mkt-cr-mini-card ${sideCls}">
                ${headerHtml}
                <div class="mkt-cr-stat-rows">${rowsHtml}</div>
                ${footHtml}
            </div>
        `;
    }

    function renderCrStatsComparisonVerdictHtml(leftParsed, rightParsed, leftMeta, rightMeta, ctx = {}) {
        const homeShort = shortTeamName(leftMeta?.teamName || 'Local', 14);
        const awayShort = shortTeamName(rightMeta?.teamName || 'Visitante', 14);
        const r3Winner = ctx.r3Winner || 'equal';

        const leftOk = Boolean(leftParsed && leftParsed.hasAny);
        const rightOk = Boolean(rightParsed && rightParsed.hasAny);

        if (!leftOk || !rightOk) {
            return `
                <div class="mkt-cr-cmp-verdict-card is-eq">
                    <span class="mkt-cr-cmp-vlabel">Quién mejora en Stats</span>
                    <span class="mkt-cr-cmp-win-badge is-eq">● Faltan stats</span>
                    <p class="mkt-cr-cmp-missing-note">
                        ${!leftOk && !rightOk ? 'Ninguno de los dos partidos tiene estadísticas detalladas disponibles en NowGoal.' : `No hay estadísticas detalladas para ${escHtml(!leftOk ? homeShort : awayShort)}, por lo que no se puede comparar el balance métrica a métrica.`}
                    </p>
                </div>
            `;
        }

        const blockDefs = [
            { key: 'shotsTotal', icon: '⚽', label: 'Tiros', weight: 2.0, threshold: 2, showDetail: true },
            { key: 'shotsTarget', icon: '🎯', label: 'A Puerta', weight: 2.5, threshold: 1, showAcc: true },
            { key: 'dangerousAttacks', icon: '⚡', label: 'At. Peligrosos', weight: 2.0, threshold: 5, showDetail: true },
        ];
        const secDef = { key: 'totalAttacks', label: 'Ataques', weight: 0.5, threshold: 8 };

        let homePts = 0;
        let awayPts = 0;
        let homeWins = 0;
        let awayWins = 0;
        let ties = 0;

        const scorePair = (lM, rM, weight, threshold) => {
            const netDiff = lM.net - rM.net;
            let rowWinner = 'eq';
            let pillTxt = '=';
            if (Math.abs(netDiff) >= threshold) {
                if (netDiff > 0) {
                    homePts += weight;
                    homeWins += 1;
                    rowWinner = 'home';
                    pillTxt = `+${netDiff} Loc`;
                } else {
                    awayPts += weight;
                    awayWins += 1;
                    rowWinner = 'away';
                    pillTxt = `+${Math.abs(netDiff)} Vis`;
                }
            } else {
                ties += 1;
            }
            return { rowWinner, pillTxt };
        };

        const blocksHtml = blockDefs.map(def => {
            const lM = leftParsed.metrics[def.key];
            const rM = rightParsed.metrics[def.key];
            if (!lM || !rM) return '';

            const { rowWinner, pillTxt } = scorePair(lM, rM, def.weight, def.threshold);
            const lNetStr = lM.net > 0 ? `+${lM.net}` : `${lM.net}`;
            const rNetStr = rM.net > 0 ? `+${rM.net}` : `${rM.net}`;

            let lAccStr = '';
            let rAccStr = '';
            if (def.showAcc) {
                const lShots = leftParsed.metrics.shotsTotal?.forVal || 0;
                const rShots = rightParsed.metrics.shotsTotal?.forVal || 0;
                if (lShots > 0) lAccStr = `, ${Math.round((lM.forVal / lShots) * 100)}%`;
                if (rShots > 0) rAccStr = `, ${Math.round((rM.forVal / rShots) * 100)}%`;
            }

            const detailLineHtml = def.showDetail
                ? `<div class="mkt-cr-cmp-subline">Favor ${lM.forVal} vs ${rM.forVal} · Recib. ${lM.agVal} vs ${rM.agVal}</div>`
                : '';

            return `
                <div class="mkt-cr-cmp-block">
                    <div class="mkt-cr-cmp-btop">
                        <span class="mkt-cr-cmp-dk">${def.icon} ${def.label}</span>
                        <span class="mkt-cr-cmp-dpill is-${rowWinner}">${pillTxt}</span>
                    </div>
                    <div class="mkt-cr-cmp-faceoff">
                        <span>Loc: <strong>${lM.forVal}-${lM.agVal}</strong> (${lNetStr}${lAccStr})</span>
                        <span class="mkt-cr-vs">vs</span>
                        <span>Vis: <strong>${rM.forVal}-${rM.agVal}</strong> (${rNetStr}${rAccStr})</span>
                    </div>
                    ${detailLineHtml}
                </div>
            `;
        }).filter(Boolean).join('');

        let secLineHtml = '';
        const lAtt = leftParsed.metrics[secDef.key];
        const rAtt = rightParsed.metrics[secDef.key];
        if (lAtt && rAtt) {
            const { rowWinner, pillTxt } = scorePair(lAtt, rAtt, secDef.weight, secDef.threshold);
            const lNetStr = lAtt.net > 0 ? `+${lAtt.net}` : `${lAtt.net}`;
            const rNetStr = rAtt.net > 0 ? `+${rAtt.net}` : `${rAtt.net}`;
            secLineHtml = `
                <div class="mkt-cr-cmp-diff-row">
                    <span class="mkt-cr-cmp-dk">${secDef.label}</span>
                    <span class="mkt-cr-cmp-dnets">${lNetStr} vs ${rNetStr}</span>
                    <span class="mkt-cr-cmp-dpill is-${rowWinner}">${pillTxt}</span>
                </div>
            `;
        }

        let statsWinner = 'equal';
        let winBadgeCls = 'is-eq';
        let winBadgeTxt = '● Parejos';
        if (homePts - awayPts >= 1.5) {
            statsWinner = 'home';
            winBadgeCls = 'is-home';
            winBadgeTxt = `▲ Mejora +${homeShort}`;
        } else if (awayPts - homePts >= 1.5) {
            statsWinner = 'away';
            winBadgeCls = 'is-away';
            winBadgeTxt = `▼ Mejora +${awayShort}`;
        }

        let cohCls = 'is-flat';
        let cohTxt = '● Parejos';
        if (statsWinner !== 'equal' && statsWinner === r3Winner) {
            cohCls = 'is-confirm';
            cohTxt = '✅ Confirma';
        } else if (statsWinner !== 'equal' && r3Winner !== 'equal' && statsWinner !== r3Winner) {
            cohCls = 'is-diverge';
            cohTxt = '⚡ Volumen oculto';
        } else if (statsWinner !== 'equal' && r3Winner === 'equal') {
            cohCls = 'is-tiebreak';
            cohTxt = '📌 Desempata';
        }

        const redNotes = [];
        if (leftParsed.reds.forVal > 0 || leftParsed.reds.agVal > 0) {
            redNotes.push(`${homeShort} (${leftParsed.reds.forVal}:${leftParsed.reds.agVal})`);
        }
        if (rightParsed.reds.forVal > 0 || rightParsed.reds.agVal > 0) {
            redNotes.push(`${awayShort} (${rightParsed.reds.forVal}:${rightParsed.reds.agVal})`);
        }
        const redWarnHtml = redNotes.length
            ? `<div class="mkt-cr-cmp-red-warn">🟥 Roja: ${escHtml(redNotes.join(' · '))}</div>`
            : '';

        return `
            <div class="mkt-cr-cmp-verdict-card ${winBadgeCls}">
                <div class="mkt-cr-cmp-vhead">
                    <span class="mkt-cr-cmp-vlabel">Quién mejora en Stats</span>
                    <span class="mkt-cr-cmp-score-tag" title="Bloques ganados: ${escHtml(homeShort)} ${homeWins} · Empate ${ties} · ${escHtml(awayShort)} ${awayWins}">${homeWins}L · ${ties}= · ${awayWins}V</span>
                </div>
                <div class="mkt-cr-cmp-verdict-row">
                    <span class="mkt-cr-cmp-win-badge ${winBadgeCls}">${escHtml(winBadgeTxt)}</span>
                    <span class="mkt-cr-cmp-coh ${cohCls}">${cohTxt}</span>
                </div>
                ${redWarnHtml}
                <div class="mkt-cr-cmp-diff-list">
                    ${blocksHtml}
                    ${secLineHtml}
                </div>
            </div>
        `;
    }

    function renderCrStatsCompare3ColHtml(leftRes, rightRes, leftMeta, rightMeta, ctx = {}) {
        const leftParsed = leftRes?.ok ? parseCrMatchStatsForTeam(leftRes.data, leftMeta) : null;
        const rightParsed = rightRes?.ok ? parseCrMatchStatsForTeam(rightRes.data, rightMeta) : null;

        const col1Html = renderCrMiniStatsCardHtml(leftParsed, leftMeta, 'home', leftRes?.ok ? '' : (leftRes?.error || 'Error al cargar'));
        const col2Html = renderCrMiniStatsCardHtml(rightParsed, rightMeta, 'away', rightRes?.ok ? '' : (rightRes?.error || 'Error al cargar'));
        const col3Html = renderCrStatsComparisonVerdictHtml(leftParsed, rightParsed, leftMeta, rightMeta, ctx);

        return `
            <div class="mkt-cr-cmp-panel">
                <div class="mkt-cr-cmp-bar">
                    <span class="mkt-cr-cmp-bar-title">⚖️ Comparativa de Stats vs ${escHtml(ctx.rivalName || 'Rival común')}</span>
                    <div class="mkt-cr-cmp-bar-actions">
                        <button type="button" class="mkt-cr-cmp-icon-btn" data-mkt-cr-cmp-retry="1" title="Recargar estadísticas">🔄</button>
                        <button type="button" class="mkt-cr-cmp-close-btn" data-mkt-cr-cmp-close="1" title="Cerrar comparativa">✕ Cerrar</button>
                    </div>
                </div>
                <div class="mkt-cr-cmp-grid">
                    ${col1Html}
                    ${col2Html}
                    ${col3Html}
                </div>
            </div>
        `;
    }

    function renderCompactCommonRivalsSectionHtml(commonAh, homeName, awayName, targetOuRaw = '', opts = {}) {
        if (!commonAh || !Array.isArray(commonAh.pairs) || !commonAh.pairs.length) {
            return '';
        }
        const isFicha = Boolean(
            opts.isFichaCompleta
            || (typeof global.loadPreContextRowMatchStats !== 'function'
                && typeof global.document !== 'undefined'
                && global.document.querySelector('.fc-pc-table'))
        );
        const isNeutralVenue = Boolean(opts.isNeutralVenue);
        const homeShort = shortTeamName(homeName, 14);
        const awayShort = shortTeamName(awayName, 14);
        const targetOuNum = parseOuNum(targetOuRaw);
        const targetOuDisp = pickValidOu(targetOuRaw) || (targetOuNum !== null ? fmtAvg(targetOuNum) : '');

        let ouOverCount = 0;
        let ouDecidedCount = 0;
        commonAh.pairs.forEach(p => {
            [p.lRes, p.rRes].forEach(res => {
                if (!res || res.totalGoals === null || res.totalGoals === undefined) return;
                if (targetOuNum !== null) {
                    if (res.totalGoals > targetOuNum + 0.01) {
                        ouOverCount += 1;
                        ouDecidedCount += 1;
                    } else if (res.totalGoals < targetOuNum - 0.01) {
                        ouDecidedCount += 1;
                    }
                } else if (res.ouEv && (res.ouEv.code === 'OVER' || res.ouEv.code === 'UNDER')) {
                    if (res.ouEv.code === 'OVER') ouOverCount += 1;
                    ouDecidedCount += 1;
                }
            });
        });

        const initiallyOpen = Boolean(opts.initiallyOpen);
        const buildMatchCellTableHtml = (res, teamName, sideRole, rivalName, showHead = false) => {
            if (!res) {
                return `<div class="mkt-cr-cell-empty">—</div>`;
            }
            const rowHome = res.rowHome || (res.isHome ? teamName : rivalName);
            const rowAway = res.rowAway || (res.isHome ? rivalName : teamName);
            const rowDate = res.rawDate || res.date || '';
            const shortDate = res.shortDate || formatShortDateStr(rowDate) || rowDate || '-';
            const pMid = res.parentMatchId || opts.parentMatchId || '';
            const pHome = res.parentHome || homeName;
            const pAway = res.parentAway || awayName;
            const cAh = res.currentAh || opts.targetAhRaw || '';
            const slotPref = sideRole === 'home' ? 'A' : 'B';
            const effOu = res.ouRaw || '';

            const isOurHome = Boolean(res.isHome);
            const homeDisp = shortTeamName(rowHome, 15);
            const awayDisp = shortTeamName(rowAway, 15);
            const shortDateCompact = shortDate ? shortDate.slice(0, 5) : '-';
            const wdlCls = res.wdl === 'W' ? 'W' : (res.wdl === 'L' ? 'L' : 'D');
            const vBadgeHtml = isNeutralVenue ? '' : (res.isHome
                ? '<span class="mkt-cr-venue-badge is-h" title="Jugó en Casa (Local)">H</span>'
                : '<span class="mkt-cr-venue-badge is-v" title="Jugó Fuera (Visitante)">V</span>');

            const homePartHtml = isOurHome
                ? `<strong class="mkt-cr-our-team">${escHtml(homeDisp)}</strong>`
                : `<span class="mkt-cr-opp-team">${escHtml(homeDisp)}</span>`;
            const awayPartHtml = isOurHome
                ? `<span class="mkt-cr-opp-team">${escHtml(awayDisp)}</span>`
                : `<strong class="mkt-cr-our-team">${escHtml(awayDisp)}</strong>`;

            let ouCellCls = 'is-push';
            let ouCellHtml = '<span class="mkt-cr-ou-empty">-</span>';
            if (effOu) {
                const ouEv = res.ouEv || {};
                ouCellCls = ouEv.code === 'OVER' ? 'is-over' : (ouEv.code === 'UNDER' ? 'is-under' : 'is-push');
                const ouMark = ouEv.code === 'OVER' ? '↑' : (ouEv.code === 'UNDER' ? '↓' : (ouEv.code === 'PUSH' ? '=' : ''));
                ouCellHtml = `<span class="mkt-cr-ou-pill ${ouCellCls}" title="O/U ${escHtml(effOu)} (${res.totalGoals}g)">${escHtml(effOu)}${ouMark ? ` ${ouMark}` : ''}</span>`;
            }

            let ahCellHtml = '<span class="text-muted">-</span>';
            if (res.ahRaw) {
                const ahEv = res.ahEv || {};
                const ahCls = ahEv.valid ? (ahEv.isCover ? 'is-cover' : (ahEv.isPush ? 'is-push' : 'is-fail')) : 'is-push';
                const ahMark = ahEv.valid ? (ahEv.isCover ? ' ✓' : (ahEv.isPush ? ' =' : ' ✕')) : '';
                const ahTitle = ahEv.valid ? `AH ${res.ahRaw} (margen ${fmtSigned(ahEv.margin)}g)` : `AH ${res.ahRaw}`;
                ahCellHtml = `<span class="ctx-ah-chip ${ahCls}" title="${escHtml(ahTitle)}">${escHtml(res.ahRaw)}${ahMark}</span>`;
            }

            const fcAttrs = [
                `data-mid="${escHtml(res.matchId || '')}"`,
                `data-home="${escHtml(rowHome)}"`,
                `data-away="${escHtml(rowAway)}"`,
                `data-date="${escHtml(rowDate)}"`,
                `data-score="${escHtml(res.score || '')}"`,
                `data-ah="${escHtml(res.ahRaw || '')}"`,
                `data-ou="${escHtml(effOu)}"`,
                `data-league="${escHtml(res.leagueId || '')}"`,
                `data-home-red="${escHtml(res.rowHomeRed ?? '')}"`,
                `data-away-red="${escHtml(res.rowAwayRed ?? '')}"`,
                `data-role="${escHtml(sideRole)}"`,
                `data-slot="${slotPref}"`,
            ].join(' ');

            const bothBtnHtml = isFicha
                ? `<button type="button" class="fc-pc-both-btn mkt-cr-both-btn" data-fc-row-action="both" ${fcAttrs} title="Desplegar Stats + Col3 + Mov. de este partido"><i class="fa-solid fa-bolt"></i></button>`
                : `<button type="button" class="pre-context-both-btn mkt-cr-both-btn" onclick="togglePreContextRowBoth(this, event)" title="Desplegar Stats + Col3 + Mov. debajo"><i class="fa-solid fa-bolt"></i></button>`;

            const statsBtnHtml = isFicha
                ? `<button type="button" class="fc-pc-stats-btn" data-fc-row-action="stats" ${fcAttrs} title="Ver Ataques peligrosos y estadísticas"><i class="fa-solid fa-chart-simple me-1"></i>Stats</button>`
                : `<button type="button" class="pre-context-stats-btn" data-match-id="${escHtml(res.matchId || '')}" data-parent-match-id="${escHtml(pMid)}" data-row-home="${escHtml(rowHome)}" data-row-away="${escHtml(rowAway)}" data-row-score="${escHtml(res.score || '')}" data-row-date="${escHtml(rowDate)}" data-row-ah="${escHtml(res.ahRaw || '')}" data-row-ou="${escHtml(effOu)}" data-row-home-red="${escHtml(res.rowHomeRed ?? '')}" data-row-away-red="${escHtml(res.rowAwayRed ?? '')}" data-league-id="${escHtml(res.leagueId || '')}" onclick="loadPreContextRowMatchStats(this, event)" title="Ver Ataques peligrosos, Tiros y Córners"><i class="fa-solid fa-chart-simple me-1"></i>Stats</button>`;

            const col3BtnHtml = isFicha
                ? `<button type="button" class="fc-pc-col3-btn" data-fc-row-action="col3" ${fcAttrs} title="Ver ficha H2H Col3 debajo"><i class="fa-regular fa-eye me-1"></i>Col3</button>`
                : `<button type="button" class="pre-context-col3-btn" data-match-id="${escHtml(res.matchId || '')}" data-parent-match-id="${escHtml(pMid)}" data-parent-home="${escHtml(pHome)}" data-parent-away="${escHtml(pAway)}" data-current-ah="${escHtml(cAh)}" data-row-role="${escHtml(res.rowRole || sideRole)}" data-row-date="${escHtml(rowDate)}" data-row-home="${escHtml(rowHome)}" data-row-away="${escHtml(rowAway)}" data-row-home-id="${escHtml(res.rowHomeId || '')}" data-row-away-id="${escHtml(res.rowAwayId || '')}" data-row-score="${escHtml(res.score || '')}" data-row-ah="${escHtml(res.ahRaw || '')}" data-row-ou="${escHtml(effOu)}" onclick="loadPreContextRowCol3(this, event)" title="Ver ficha H2H Col3 debajo"><i class="fa-regular fa-eye me-1"></i>Col3</button>`;

            const movBtnHtml = isFicha
                ? `<button type="button" class="fc-pc-mov-btn" data-fc-row-action="mov" ${fcAttrs} title="Ver Movimiento H2H histórico debajo"><i class="fa-solid fa-chart-line me-1"></i>Mov.</button>`
                : `<button type="button" class="pre-context-mov-btn" data-match-id="${escHtml(res.matchId || '')}" data-parent-match-id="${escHtml(pMid)}" data-current-ah="${escHtml(cAh)}" data-row-date="${escHtml(rowDate)}" data-row-home="${escHtml(rowHome)}" data-row-away="${escHtml(rowAway)}" data-row-score="${escHtml(res.score || '')}" data-row-ah="${escHtml(res.ahRaw || '')}" data-row-ou="${escHtml(effOu)}" onclick="loadPreContextRowMovHistorico(this, event)" title="Ver H2H histórico directo debajo"><i class="fa-solid fa-chart-line me-1"></i>Mov.</button>`;

            const detailRowHtml = isFicha
                ? `<tr class="fc-pc-detail-row" data-row-side="${sideRole}" style="display:none;">
                        <td colspan="8" class="fc-pc-detail-cell">
                            <div class="fc-pc-detail-container">
                                <div class="fc-pc-detail-slot match-stats-slot" style="display:none;"></div>
                                <div class="fc-pc-detail-slot col3-slot" style="display:none;"></div>
                                <div class="fc-pc-detail-slot mov-slot" style="display:none;"></div>
                            </div>
                        </td>
                    </tr>`
                : `<tr class="pre-context-detail-row" style="display:none;" hidden>
                        <td colspan="8" class="pre-context-detail-cell">
                            <div class="pre-context-detail-container">
                                <div class="pre-context-detail-slot match-stats-slot" style="display:none;" onclick="closeDetailSlot(this, event)" title="Clic para cerrar / ocultar esta ficha"></div>
                                <div class="pre-context-detail-slot col3-slot" style="display:none;" onclick="closeDetailSlot(this, event)" title="Clic para cerrar / ocultar esta ficha"></div>
                                <div class="pre-context-detail-slot mov-slot" style="display:none;" onclick="closeDetailSlot(this, event)" title="Clic para cerrar / ocultar esta ficha"></div>
                            </div>
                        </td>
                    </tr>`;

            const miniHeadHtml = showHead
                ? `<thead>
                        <tr>
                            <th class="mkt-cr-h-date">Fecha</th>
                            <th class="mkt-cr-h-match">Partido</th>
                            <th class="mkt-cr-h-ou">O/U</th>
                            <th class="mkt-cr-h-res">Res</th>
                            <th class="mkt-cr-h-ah">AH</th>
                            <th class="mkt-cr-h-stats">Stats</th>
                            <th class="mkt-cr-h-col3">Col3</th>
                            <th class="mkt-cr-h-mov">Mov.</th>
                        </tr>
                    </thead>`
                : '';

            return `
                <table class="mkt-cr-cell-table">
                    <colgroup>
                        <col class="mkt-cr-col8-date">
                        <col class="mkt-cr-col8-match">
                        <col class="mkt-cr-col8-ou">
                        <col class="mkt-cr-col8-res">
                        <col class="mkt-cr-col8-ah">
                        <col class="mkt-cr-col8-stats">
                        <col class="mkt-cr-col8-col3">
                        <col class="mkt-cr-col8-mov">
                    </colgroup>
                    ${miniHeadHtml}
                    <tbody>
                        <tr class="mkt-cr-match-row pre-context-result-${wdlCls}" data-cr-side="${sideRole}">
                            <td class="mkt-cr-td-date" title="${escHtml(rowDate || shortDate)}">
                                <span class="mkt-cr-cell-meta">${vBadgeHtml}<span class="mkt-cr-date-txt">${escHtml(shortDateCompact)}</span></span>
                            </td>
                            <td class="mkt-cr-td-match" title="${escHtml(rowHome)} ${escHtml(res.score || '-')} ${escHtml(rowAway)} (${escHtml(rowDate || shortDate)})">
                                <div class="mkt-cr-match-inline">${homePartHtml}<span class="mkt-cr-dash">-</span>${awayPartHtml}${bothBtnHtml}</div>
                            </td>
                            <td class="mkt-cr-td-ou ${ouCellCls}">${ouCellHtml}</td>
                            <td class="mkt-cr-td-res is-${wdlCls}">${escHtml(res.score || '-')}</td>
                            <td class="mkt-cr-td-ah">${ahCellHtml}</td>
                            <td class="mkt-cr-td-btn">${statsBtnHtml}</td>
                            <td class="mkt-cr-td-btn">${col3BtnHtml}</td>
                            <td class="mkt-cr-td-btn">${movBtnHtml}</td>
                        </tr>
                        ${detailRowHtml}
                    </tbody>
                </table>
            `;
        };

        const pairCardsHtml = commonAh.pairs.map((p, idx) => {
            let vCls = 'is-eq';
            let vTxt = '● Ninguno';
            if (p.winnerSide === 'home') {
                vCls = 'is-home';
                vTxt = `▲ +${homeShort}`;
            } else if (p.winnerSide === 'away') {
                vCls = 'is-away';
                vTxt = `▼ +${awayShort}`;
            }
            const hasAhOnly = p.winnerSide === 'equal' && p.ahOnlySide && p.ahOnlySide !== 'none';
            let ahOnlyHtml = '';
            if (hasAhOnly) {
                const ahOnlyTeam = p.ahOnlySide === 'home' ? homeShort : awayShort;
                const ahOnlyCls = p.ahOnlySide === 'home' ? 'is-home' : 'is-away';
                const ahOnlyFull = p.ahOnlySide === 'home' ? homeName : awayName;
                const ahOnlyTip = `Mismo resultado (${p.reasonTxt}), pero el mercado dio mejor hándicap a ${ahOnlyFull} (el otro llevó hándicap inferior en ${fmtAvg(p.ahOnlyDiff)}g ajustados)`;
                ahOnlyHtml = `<span class="mkt-cr-ah-only-pill ${ahOnlyCls}" title="${escHtml(ahOnlyTip)}">⚖️ Por AH: +${escHtml(ahOnlyTeam)} (+${fmtAvg(p.ahOnlyDiff)}g)</span>`;
            }

            const vFlagCls = p.sameVenue ? 'is-same-venue' : 'is-diff-venue';
            const vFlagTxt = p.sameVenue ? (p.lRes.isHome ? 'H=H' : 'V=V') : 'H≠V';
            const vFlagTip = p.sameVenue ? 'Misma sede (comparación directa pura)' : 'Sede distinta (línea ajustada por factor campo)';

            const fullSideTip = `#${idx + 1} vs ${p.rival} · ${vTxt} (${p.reasonTxt})${p.adjExigDiff !== null ? ` · ΔAH aj. ${fmtSigned(p.adjExigDiff)}g` : ''}${(p.lRes.totalGoals !== undefined && p.rRes.totalGoals !== undefined) ? ` · Goles ${p.lRes.totalGoals}g/${p.rRes.totalGoals}g` : ''}`;

            return `
                <div class="mkt-cr-pair-wrap" data-parent-match-id="${escHtml(opts.parentMatchId || '')}" data-home-name="${escHtml(homeName)}" data-away-name="${escHtml(awayName)}" data-rival-name="${escHtml(p.rival)}" data-r3-winner="${escHtml(p.winnerSide)}" data-left-is-home="${p.lRes.isHome ? '1' : '0'}" data-right-is-home="${p.rRes.isHome ? '1' : '0'}" data-left-score="${escHtml(p.lRes.score || '')}" data-right-score="${escHtml(p.rRes.score || '')}" data-left-ah="${escHtml(p.lRes.ahRaw || '')}" data-right-ah="${escHtml(p.rRes.ahRaw || '')}" data-left-ou="${escHtml(p.lRes.ouRaw || '')}" data-right-ou="${escHtml(p.rRes.ouRaw || '')}">
                    <div class="mkt-cr-pair-3col">
                        <div class="mkt-cr-col-team-box is-home">${buildMatchCellTableHtml(p.lRes, homeName, 'home', p.rival, idx === 0)}</div>
                        <div class="mkt-cr-col-team-box is-away">${buildMatchCellTableHtml(p.rRes, awayName, 'away', p.rival, idx === 0)}</div>
                        <aside class="mkt-cr-pair-right ${vCls}${hasAhOnly ? ' has-ah-only' : ''}" title="${escHtml(fullSideTip)}">
                            <div class="mkt-cr-benef-only">
                                <span class="mkt-cr-benef-badge ${vCls}">${escHtml(vTxt)}</span>
                                ${ahOnlyHtml}
                            </div>
                            <div class="mkt-cr-benef-foot">
                                <span class="mkt-cr-vflag ${vFlagCls}" title="${escHtml(vFlagTip)}">${vFlagTxt}</span>
                                <button type="button" class="mkt-cr-cmp-pair-btn" data-mkt-cr-cmp-pair="1" title="Comparar Tiros y Ataques Peligrosos lado a lado"><i class="fa-solid fa-scale-balanced me-1"></i>Comparar</button>
                            </div>
                        </aside>
                    </div>
                    <div class="mkt-cr-cmp-drawer" data-mkt-cr-cmp-drawer="1" hidden></div>
                </div>
            `;
        }).join('');

        const headPills = [];
        if (commonAh.leftBetter > 0) headPills.push(`<span class="mkt-cr-hpill is-home">▲ ${commonAh.leftBetter} ${escHtml(homeShort)}</span>`);
        if (commonAh.equal > 0) headPills.push(`<span class="mkt-cr-hpill is-eq">● ${commonAh.equal} Ninguno</span>`);
        if (commonAh.rightBetter > 0) headPills.push(`<span class="mkt-cr-hpill is-away">▼ ${commonAh.rightBetter} ${escHtml(awayShort)}</span>`);
        if (((commonAh.ahOnlyLeft || 0) + (commonAh.ahOnlyRight || 0)) > 0) {
            const parts = [];
            if (commonAh.ahOnlyLeft > 0) parts.push(`${commonAh.ahOnlyLeft} ${escHtml(homeShort)}`);
            if (commonAh.ahOnlyRight > 0) parts.push(`${commonAh.ahOnlyRight} ${escHtml(awayShort)}`);
            headPills.push(`<span class="mkt-cr-hpill is-ah-only" title="Pares donde el resultado fue igual (Ninguno) pero uno llevó mejor hándicap">⚖️ Solo AH: ${parts.join(' / ')}</span>`);
        }
        if (commonAh.exigGap !== null) {
            const dCls = commonAh.exigGap >= 0.30 ? 'is-home' : (commonAh.exigGap <= -0.30 ? 'is-away' : 'is-eq');
            headPills.push(`<span class="mkt-cr-hpill ${dCls}" title="Diferencia media de línea AH ajustada por localía">ΔAH aj. ${escHtml(fmtSigned(commonAh.exigGap))}g</span>`);
        }
        if (ouDecidedCount > 0) {
            const ouLbl = targetOuDisp ? `O/U >${targetOuDisp}` : 'O/U';
            headPills.push(`<span class="mkt-cr-hpill is-ou">${escHtml(ouLbl)}: ${ouOverCount}/${ouDecidedCount} Over</span>`);
        }

        return `
            <div class="mkt-cr-box">
                <div class="mkt-cr-head">
                    <div class="mkt-cr-head-left">
                        <span class="mkt-cr-title">🤝 Rivales comunes · Regla de 3</span>
                        <span class="mkt-cr-count">${commonAh.count}</span>
                        <div class="mkt-cr-hpills">${headPills.join('')}</div>
                    </div>
                    <div class="mkt-cr-head-right">
                        <button type="button" class="mkt-cr-cmp-all-btn" data-mkt-cr-cmp-all="1" title="Abrir comparativa de stats 3 columnas en todos los rivales comunes"><i class="fa-solid fa-scale-balanced me-1"></i>Comparar Stats</button>
                        <button type="button" class="mkt-cr-bulk-stats-btn" data-mkt-cr-bulk-stats="1" title="Desplegar o cerrar las Stats de todos los partidos de rivales comunes"><i class="fa-solid fa-chart-simple me-1"></i>Stats todos</button>
                        <label class="mkt-cr-toggle-cb-wrap${initiallyOpen ? ' is-checked' : ''}" title="Marcar para desplegar la tabla de Rivales comunes · Regla de 3">
                            <input type="checkbox" class="mkt-cr-toggle-cb" data-mkt-cr-toggle="1"${initiallyOpen ? ' checked' : ''}>
                            <span>Mostrar</span>
                        </label>
                    </div>
                </div>
                <div class="mkt-cr-body" data-mkt-cr-body="1"${initiallyOpen ? '' : ' hidden'}>
                    <div class="mkt-cr-3col-head">
                        <div class="mkt-cr-3col-th is-home"><span class="mkt-cr-side-tag is-home">LOC</span> ${escHtml(homeShort)} <small>(${commonAh.leftCover}/${commonAh.leftValid} AH)</small></div>
                        <div class="mkt-cr-3col-th is-away"><span class="mkt-cr-side-tag is-away">VIS</span> ${escHtml(awayShort)} <small>(${commonAh.rightCover}/${commonAh.rightValid} AH)</small></div>
                        <div class="mkt-cr-3col-th is-r3">Beneficiado</div>
                    </div>
                    ${pairCardsHtml}
                </div>
            </div>
        `;
    }

    function renderMatchMarketBoardHtml(leftRows, rightRows, targetOuRaw = '', targetAhRaw = '', meta = {}) {
        const homeName = meta.homeName || 'Local';
        const awayName = meta.awayName || 'Visitante';
        const homeShort = shortTeamName(homeName, 12);
        const awayShort = shortTeamName(awayName, 12);
        const parentMatchId = meta.parentMatchId || '';
        const ouCache = meta.ouCache || {};
        const ouUnavailable = meta.ouUnavailable || {};

        const leftOu = analyzeTeamOuRows(leftRows, targetOuRaw);
        const rightOu = analyzeTeamOuRows(rightRows, targetOuRaw);
        const leftAh = analyzeTeamAhRows(leftRows, targetAhRaw, 'home');
        const rightAh = analyzeTeamAhRows(rightRows, targetAhRaw, 'away');

        const hasOu = leftOu.totalScored > 0 || rightOu.totalScored > 0 || leftOu.ouKnownCount > 0 || rightOu.ouKnownCount > 0;
        const hasAh = leftAh.scoredCount > 0 || rightAh.scoredCount > 0 || leftAh.ahKnownCount > 0 || rightAh.ahKnownCount > 0;
        if (!hasOu && !hasAh) return '';

        const h2hInfo = meta.h2hInfo || (parentMatchId
            ? extractRecentH2hInfo(parentMatchId, targetOuRaw, targetAhRaw, ouCache, homeName, awayName, ouUnavailable)
            : null);
        const leftLast = extractLatestMatchSignal(leftRows, 'home', targetOuRaw, targetAhRaw);
        const rightLast = extractLatestMatchSignal(rightRows, 'away', targetOuRaw, targetAhRaw);

        const commonLeftRows = (Array.isArray(meta.commonLeftRows) && meta.commonLeftRows.length) ? meta.commonLeftRows : leftRows;
        const commonRightRows = (Array.isArray(meta.commonRightRows) && meta.commonRightRows.length) ? meta.commonRightRows : rightRows;

        const commonOu = findVisibleCommonRivalsOu(leftRows, rightRows, targetOuRaw);
        const commonAh = findVisibleCommonRivalsAh(commonLeftRows, commonRightRows, true, false);
        const ouRes = computeMatchOuVerdict(leftOu, rightOu, targetOuRaw, commonOu, {
            targetAhRaw,
            h2hInfo,
            leftRole: leftAh.todayRole,
            rightRole: rightAh.todayRole,
            leftLast,
            rightLast,
        });
        const ahRes = computeMatchAhVerdict(leftAh, rightAh, targetAhRaw, commonAh, {
            ...meta,
            homeName,
            awayName,
            parentMatchId,
            h2hInfo,
            leftLast,
            rightLast,
        });

        const activeLens = getMarketLens();

        // --- Tarjeta 1: Hándicap (AH) Calibrado por Categoría ---
        const ahHeaderTag = ahRes.targetDisp ? `AH ${ahRes.targetDisp}` : 'Propia línea';
        const ahCatBadge = ahRes.catKey ? ` · ${ahRes.catKey.replace('AH_', 'Cat. ')}` : '';
        const ahScoreNumStr = Number.isInteger(ahRes.score5) ? String(ahRes.score5) : ahRes.score5.toFixed(1);
        let ahHeroSub = 'Sin línea AH';
        if (ahRes.targetAhNum !== null) {
            const baseRoleTxt = Math.abs(ahRes.targetAhNum) < 0.01
                ? 'AH 0 (DNB)'
                : (ahRes.targetAhNum > 0 ? `Fav: ${homeShort}` : `Fav: ${awayShort}`);
            const estPart = ahRes.estWinPct ? ` · Est. ${ahRes.estWinPct}%` : '';
            const neutralPart = ahRes.isNeutralVenue ? ' · 🏟️ Neutra' : '';
            ahHeroSub = `${baseRoleTxt}${estPart}${neutralPart}`;
        } else if (commonAh.count > 0) {
            ahHeroSub = `Comunes: ${homeShort} ${commonAh.leftBetter}-${commonAh.rightBetter}`;
        }

        const triggeredRules = Array.isArray(ahRes.triggeredRules) ? ahRes.triggeredRules : [];
        const ahRulesStripHtml = triggeredRules.length ? `
            <div class="mkt-rules-strip" role="region" aria-label="Reglas históricas activadas">
                ${triggeredRules.map(rule => {
                    const isContra = rule.kind === 'CONTRA';
                    const kindCls = isContra ? 'is-contra-rule' : 'is-direct-rule';
                    const kindTag = isContra ? '⚡ ANTI-TRAMPA' : '🎯 PATRÓN DIRECTO';
                    const sideTeam = rule.side === 'HOME' ? homeShort : awayShort;
                    const sideCls = rule.side === 'HOME' ? 'is-side-home' : 'is-side-away';
                    const wrTxt = rule.wr ? `${Number(rule.wr).toFixed(1)}%` : '';
                    const nTxt = rule.n ? `N=${rule.n}` : '';
                    const testTxt = rule.test_wr ? ` · Test ${Number(rule.test_wr).toFixed(1)}%` : '';
                    const metaPill = [wrTxt, nTxt].filter(Boolean).join(' · ');
                    const fullTip = `${rule.title}: ${rule.desc || ''} (${wrTxt} acierto decidido en ${ahRes.catKey}, +${rule.lift_pp || 0}pp vs base, ${nTxt}${testTxt})`;
                    return `<div class="mkt-rule-chip ${kindCls} ${sideCls}" title="${escHtml(fullTip)}">
                        <span class="mkt-rule-badge">${kindTag}</span>
                        <span class="mkt-rule-title">${escHtml(rule.title)}</span>
                        <span class="mkt-rule-target">→ +${escHtml(sideTeam)}</span>
                        ${metaPill ? `<span class="mkt-rule-stat">${escHtml(metaPill)}</span>` : ''}
                    </div>`;
                }).join('')}
            </div>
        ` : '';

        const catBase = ahRes.catCfg?.baseline || {};
        const catSample = ahRes.catCfg?.sample_size || 0;
        const ahDrawerHtml = `
            <div class="mkt-detail-drawer" data-mkt-detail-panel="1" hidden>
                ${catSample > 0 ? `<div class="mkt-detail-item">
                    <span class="mkt-detail-k">Motor entrenado (${escHtml(ahRes.catCfg.label || ahRes.catKey)} · N=${catSample})</span>
                    <span class="mkt-detail-v">Base empírica: Local ${catBase.home_cover_wr ?? '-'}% · Vis ${catBase.away_cover_wr ?? '-'}%${catBase.push_pct ? ` · Nulo ${catBase.push_pct}%` : ''} | Pesos categoría: ${escHtml(ahRes.weightsSummary || '-')}</span>
                </div>` : ''}
                <div class="mkt-detail-item">
                    <span class="mkt-detail-k">AH habitual → Hoy y Simulación hoy</span>
                    <span class="mkt-detail-v">${escHtml(homeShort)}: ${escHtml(formatTeamExigLabel(leftAh.avgExig))} → ${escHtml(formatTeamExigLabel(leftAh.todayExig))} (Hoy ${leftAh.simTodayCover} cubre · ${leftAh.simTodayPush} nulo · ${leftAh.simTodayFail} falla) · ${escHtml(awayShort)}: ${escHtml(formatTeamExigLabel(rightAh.avgExig))} → ${escHtml(formatTeamExigLabel(rightAh.todayExig))} (Hoy ${rightAh.simTodayCover} cubre · ${rightAh.simTodayPush} nulo · ${rightAh.simTodayFail} falla)</span>
                </div>
                <div class="mkt-detail-item">
                    <span class="mkt-detail-k">Victorias reales, Rol Fav/No Fav y Goles</span>
                    <span class="mkt-detail-v">${escHtml(homeShort)} (V${leftAh.wins}-E${leftAh.draws}-D${leftAh.losses} · Fav ${leftAh.favCover}/${leftAh.favCount} · No Fav ${leftAh.dogCover}/${leftAh.dogCount} · GF ${fmtAvg(leftAh.avgGf)}/GC ${fmtAvg(leftAh.avgGa)}) | ${escHtml(awayShort)} (V${rightAh.wins}-E${rightAh.draws}-D${rightAh.losses} · Fav ${rightAh.favCover}/${rightAh.favCount} · No Fav ${rightAh.dogCover}/${rightAh.dogCount} · GF ${fmtAvg(rightAh.avgGf)}/GC ${fmtAvg(rightAh.avgGa)})</span>
                </div>
                <div class="mkt-detail-item">
                    <span class="mkt-detail-k">H2H y Rivales comunes (Jerarquía AH)</span>
                    <span class="mkt-detail-v">${h2hInfo ? `H2H ${escHtml(h2hInfo.label)} (${escHtml(h2hInfo.date || 's/f')}): ${escHtml(h2hInfo.ahMovClean || '-')} · ${escHtml(h2hInfo.score || '-')}` : 'Sin H2H'} | ${commonAh.count > 0 ? `${commonAh.count} comunes (ΔRango AH: ${fmtSigned(commonAh.exigGap)}g · ΔGoles: ${fmtSigned(commonAh.gdGap)}g · Loc ${commonAh.leftBetter}-${commonAh.equal}-${commonAh.rightBetter} Vis)` : 'Sin rivales comunes visibles'}</span>
                </div>
            </div>
        `;

        // --- Tarjeta 2: Goles (O/U) ---
        const ouHeaderTag = ouRes.targetDisplay ? `O/U ${ouRes.targetDisplay}` : `Ø ${fmtAvg(ouRes.combAvgOu)}`;
        const ouScoreNumStr = Number.isInteger(ouRes.score5) ? String(ouRes.score5) : ouRes.score5.toFixed(1);
        const ouHeroSub = `Over ${ouRes.overTotal} · Under ${ouRes.underTotal}${commonOu.count > 0 ? ` · ${commonOu.count} com.` : ''}`;

        const ouDrawerHtml = `
            <div class="mkt-detail-drawer" data-mkt-detail-panel="1" hidden>
                <div class="mkt-detail-item">
                    <span class="mkt-detail-k">Expectativa → Realidad</span>
                    <span class="mkt-detail-v">${escHtml(homeShort)}: ${fmtAvg(leftOu.avgScoredOu)}→${fmtAvg(leftOu.avgGoals)}g (${escHtml(fmtSigned(leftOu.expRealDiff))}) · ${escHtml(awayShort)}: ${fmtAvg(rightOu.avgScoredOu)}→${fmtAvg(rightOu.avgGoals)}g (${escHtml(fmtSigned(rightOu.expRealDiff))})</span>
                </div>
                <div class="mkt-detail-item">
                    <span class="mkt-detail-k">Propia línea y Similares</span>
                    <span class="mkt-detail-v">Propia línea: ${ouRes.ownOver} Over · ${ouRes.ownPush} nulo · ${ouRes.ownUnder} Under (${ouRes.ownOverPct ?? '-'}% Over) · Sim. ${ouRes.targetCluster ? escHtml(ouRes.targetCluster.rangeLabel) : ''}: Loc ${leftOu.sameOver}/${leftOu.sameCount} · Vis ${rightOu.sameOver}/${rightOu.sameCount}</span>
                </div>
                <div class="mkt-detail-item">
                    <span class="mkt-detail-k">H2H más reciente (O/U)</span>
                    <span class="mkt-detail-v">${h2hInfo ? `${escHtml(h2hInfo.label)} (${escHtml(h2hInfo.date || 's/f')}): O/U ${escHtml(h2hInfo.ouRaw || '?')} → Hoy ${escHtml(ouRes.targetDisplay || '?')} · ${escHtml(h2hInfo.score || '-')}` : 'Sin H2H disponible'}</span>
                </div>
                <div class="mkt-detail-item">
                    <span class="mkt-detail-k">Rivales comunes (O/U)</span>
                    <span class="mkt-detail-v">${commonOu.count > 0 && commonOu.totalScored > 0 ? `${commonOu.count} rivales · Ø Línea ${fmtAvg(commonOu.avgOu)} vs Ø ${fmtAvg(commonOu.avgGoals)}g · Over hoy ${commonOu.overToday}/${commonOu.totalScored}` : 'Sin rivales comunes en los partidos visibles'}</span>
                </div>
            </div>
        `;

        const isAnyLoading = leftOu.loadingCount > 0 || rightOu.loadingCount > 0 || Boolean(h2hInfo && h2hInfo.ouPending);
        const headerRefParts = [];
        if (ahRes.headerLabel) headerRefParts.push(ahRes.headerLabel);
        if (ouRes.targetDisplay) headerRefParts.push(`O/U ${ouRes.targetDisplay}`);

        const ahDotsHtml = renderDotsOnlyHtml(ahRes.score5, ahRes.verdict.cls, `Local ${ahRes.homeTotal}/5 · Visitante ${ahRes.awayTotal}/5`);
        const ouDotsHtml = renderDotsOnlyHtml(ouRes.score5, ouRes.verdict.cls, `Over ${ouRes.overTotal}/5 · Under ${ouRes.underTotal}/5`);
        const boardExpanded = isBoardExpanded();

        const ahMiniLabel = ahRes.targetDisp ? `AH ${ahRes.targetDisp}` : 'AH';
        const ouMiniLabel = ouRes.targetDisplay ? `O/U ${ouRes.targetDisplay}` : 'O/U';
        const hasContraRule = triggeredRules.some(r => r.kind === 'CONTRA');
        const miniRulesPillHtml = triggeredRules.length
            ? `<span class="mkt-mini-pill ${hasContraRule ? 'is-contra-mini' : 'is-direct-mini'}" title="${escHtml(triggeredRules.map(r => r.title).join(' | '))}">${hasContraRule ? '⚡' : '🎯'} ${triggeredRules.length} ${triggeredRules.length === 1 ? 'regla' : 'reglas'}</span>`
            : '';

        const includeCommonRivals = meta.includeCommonRivals !== false;
        const commonRivalsSectionHtml = includeCommonRivals
            ? renderCompactCommonRivalsSectionHtml(commonAh, homeName, awayName, targetOuRaw, {
                targetAhRaw,
                parentMatchId: meta.parentMatchId || '',
                isFichaCompleta: Boolean(meta.isFichaCompleta),
                isNeutralVenue: Boolean(meta.isNeutralVenue),
                initiallyOpen: Boolean(meta.initiallyOpen),
            })
            : '';

        return `
            <div class="mkt-exec-board${boardExpanded ? '' : ' is-collapsed'}">
                <div class="mkt-lens-bar">
                    <div class="mkt-lens-meta">
                        <span class="mkt-lens-title">Lectura rápida</span>
                        ${headerRefParts.length ? `<span class="mkt-lens-ref">${escHtml(headerRefParts.join(' · '))}</span>` : ''}
                        <div class="mkt-mini-summary-pills">
                            <span class="mkt-mini-pill ${escHtml(ahRes.verdict.cls)}" title="Puntuación Hándicap: ${ahScoreNumStr}/5 (Local ${ahRes.homeTotal} vs Vis ${ahRes.awayTotal})">⚖️ ${escHtml(ahMiniLabel)}: ${escHtml(ahRes.verdict.label)} (${escHtml(ahScoreNumStr)}/5)</span>
                            <span class="mkt-mini-pill ${escHtml(ouRes.verdict.cls)}" title="Puntuación Goles O/U: ${ouScoreNumStr}/5 (Over ${ouRes.overTotal} vs Under ${ouRes.underTotal})">⚽ ${escHtml(ouMiniLabel)}: ${escHtml(ouRes.verdict.label)} (${escHtml(ouScoreNumStr)}/5)</span>
                            ${miniRulesPillHtml}
                        </div>
                        ${isAnyLoading ? '<span class="mkt-sub-muted">hidratando O/U···</span>' : ''}
                    </div>
                    <div class="mkt-lens-right-tools">
                        ${renderLensSwitchHtml(activeLens)}
                        <button type="button" class="mkt-board-toggle-btn" data-mkt-board-toggle="1" aria-expanded="${boardExpanded ? 'true' : 'false'}" title="Expandir o minimizar los 5 pilares completos">${boardExpanded ? 'Minimizar ▴' : 'Expandir ▾'}</button>
                    </div>
                </div>
                <div class="mkt-exec-grid">
                    <article class="mkt-card mkt-card--ah ${ahRes.verdict.cls}">
                        <div class="mkt-sem-layout">
                            <div class="mkt-sem-hero ${ahRes.verdict.cls}">
                                <div class="mkt-sem-title">⚖️ Hándicap · ${escHtml(ahHeaderTag)}${escHtml(ahCatBadge)}</div>
                                <div class="mkt-sem-score-row">
                                    <div class="mkt-big-score ${escHtml(ahRes.verdict.cls)}">${escHtml(ahScoreNumStr)}<small>/5</small></div>
                                    <div class="mkt-sem-right-meta">
                                        ${ahDotsHtml}
                                        <span class="mkt-verdict-pill ${ahRes.verdict.cls}" title="Puntuación Hándicap calibrada: ${ahRes.score5}/5 (Local ${ahRes.homeTotal} vs Vis ${ahRes.awayTotal})">${escHtml(ahRes.verdict.label)}</span>
                                    </div>
                                </div>
                                <div class="mkt-sem-foot">
                                    <span class="mkt-sem-sub">${escHtml(ahHeroSub)}</span>
                                    <button type="button" class="mkt-detail-btn" data-mkt-detail-toggle="1" aria-expanded="false">Desglose ▾</button>
                                </div>
                            </div>
                            ${renderFiveChecksHtml(ahRes.checks)}
                        </div>
                        ${ahRulesStripHtml}
                        ${ahDrawerHtml}
                    </article>

                    <article class="mkt-card mkt-card--ou ${ouRes.verdict.cls}">
                        <div class="mkt-sem-layout">
                            <div class="mkt-sem-hero ${ouRes.verdict.cls}">
                                <div class="mkt-sem-title">⚽ Goles · ${escHtml(ouHeaderTag)}</div>
                                <div class="mkt-sem-score-row">
                                    <div class="mkt-big-score ${escHtml(ouRes.verdict.cls)}">${escHtml(ouScoreNumStr)}<small>/5</small></div>
                                    <div class="mkt-sem-right-meta">
                                        ${ouDotsHtml}
                                        <span class="mkt-verdict-pill ${ouRes.verdict.cls}" title="Puntuación Goles O/U: ${ouRes.score5}/5">${escHtml(ouRes.verdict.label)}</span>
                                    </div>
                                </div>
                                <div class="mkt-sem-foot">
                                    <span class="mkt-sem-sub">${escHtml(ouHeroSub)}</span>
                                    <button type="button" class="mkt-detail-btn" data-mkt-detail-toggle="1" aria-expanded="false">Desglose ▾</button>
                                </div>
                            </div>
                            ${renderFiveChecksHtml(ouRes.checks)}
                        </div>
                        ${ouDrawerHtml}
                    </article>
                </div>
            </div>
            ${commonRivalsSectionHtml}
        `;
    }

    function renderMatchOuVerdictBarHtml(leftRows, rightRows, targetOuRaw = '', meta = {}) {
        return renderMatchMarketBoardHtml(leftRows, rightRows, targetOuRaw, meta.targetAh || '', meta);
    }

    // ----------------------------------------------------------------------
    // Comparativa en Paralelo Unificada (Modal e Inline de Historial Rival)
    // ----------------------------------------------------------------------
    function renderParallelOuCompareBarHtml(leftRows, rightRows, targetOuRaw = '', meta = {}) {
        const leftName = meta.leftName || 'Equipo A';
        const rightName = meta.rightName || 'Equipo B';
        const leftShort = shortTeamName(leftName, 14);
        const rightShort = shortTeamName(rightName, 14);
        const subjectSide = meta.subjectSide === 'right' ? 'right' : 'left';
        const targetAhRaw = meta.targetAh || '';

        const leftOu = analyzeTeamOuRows(leftRows, targetOuRaw);
        const rightOu = analyzeTeamOuRows(rightRows, targetOuRaw);
        const leftAh = analyzeTeamAhRows(leftRows, targetAhRaw, 'home');
        const rightAh = analyzeTeamAhRows(rightRows, targetAhRaw, 'away');

        const hasOu = leftOu.totalScored > 0 || rightOu.totalScored > 0 || leftOu.ouKnownCount > 0 || rightOu.ouKnownCount > 0;
        const hasAh = leftAh.scoredCount > 0 || rightAh.scoredCount > 0 || leftAh.ahKnownCount > 0 || rightAh.ahKnownCount > 0;
        if (!hasOu && !hasAh) return '';

        const commonOu = findVisibleCommonRivalsOu(leftRows, rightRows, targetOuRaw);
        const commonAh = findVisibleCommonRivalsAh(leftRows, rightRows, true, false);
        const ouVerdict = computeMatchOuVerdict(leftOu, rightOu, targetOuRaw, commonOu, { targetAhRaw });
        const ahVerdict = computeMatchAhVerdict(leftAh, rightAh, targetAhRaw, commonAh, { homeName: leftName, awayName: rightName });

        const subjOu = subjectSide === 'right' ? rightOu : leftOu;
        const refOu = subjectSide === 'right' ? leftOu : rightOu;
        const subjAh = subjectSide === 'right' ? rightAh : leftAh;
        const refAh = subjectSide === 'right' ? leftAh : rightAh;
        const subjShort = subjectSide === 'right' ? rightShort : leftShort;

        const lAhPct = leftAh.ownDecided > 0 ? leftAh.ownDecidedPct : leftAh.ownCoverPct;
        const rAhPct = rightAh.ownDecided > 0 ? rightAh.ownDecidedPct : rightAh.ownCoverPct;
        let ahCovComp = '';
        if (subjAh.ownDecidedPct !== null && refAh.ownDecidedPct !== null) {
            const covGap = subjAh.ownDecidedPct - refAh.ownDecidedPct;
            if (covGap >= 10) ahCovComp = `<span class="is-pos">▲ ${escHtml(subjShort)} +${covGap}%</span>`;
            else if (covGap <= -10) ahCovComp = `<span class="is-neg">▼ ${escHtml(subjShort)} ${covGap}%</span>`;
            else ahCovComp = `● Parejo`;
        }

        let ahResComp = '';
        if (subjAh.avgResidual !== null && refAh.avgResidual !== null) {
            const rGap = Math.round((subjAh.avgResidual - refAh.avgResidual) * 100) / 100;
            if (rGap >= 0.25) ahResComp = `<span class="is-pos">▲ +${fmtAvg(rGap)}g</span>`;
            else if (rGap <= -0.25) ahResComp = `<span class="is-neg">▼ ${fmtSigned(rGap)}g</span>`;
        }

        let expComp = '';
        if (subjOu.expRealDiff !== null && refOu.expRealDiff !== null) {
            const gap = Math.round((subjOu.expRealDiff - refOu.expRealDiff) * 100) / 100;
            if (gap >= 0.25) expComp = `<span class="is-pos">▲ ${escHtml(subjShort)} +${fmtAvg(gap)}g</span>`;
            else if (gap <= -0.25) expComp = `<span class="is-neg">▼ ${escHtml(subjShort)} ${fmtSigned(gap)}g</span>`;
        }

        const simTitle = ouVerdict.targetCluster ? `Sim. ${ouVerdict.targetCluster.shortLabel}` : 'Propia línea';
        const lSimTxt = ouVerdict.targetCluster
            ? (leftOu.sameCount > 0 ? `${leftOu.sameOver}/${leftOu.sameCount} Over${leftOu.samePush ? ` (${leftOu.samePush} nulo)` : ''}` : `0/${leftOu.ouKnownCount}`)
            : `${leftOu.ownOver}/${leftOu.ouScoredCount} Over${leftOu.ownPush ? ` (${leftOu.ownPush} nulo)` : ''}`;
        const rSimTxt = ouVerdict.targetCluster
            ? (rightOu.sameCount > 0 ? `${rightOu.sameOver}/${rightOu.sameCount} Over${rightOu.samePush ? ` (${rightOu.samePush} nulo)` : ''}` : `0/${rightOu.ouKnownCount}`)
            : `${rightOu.ownOver}/${rightOu.ouScoredCount} Over${rightOu.ownPush ? ` (${rightOu.ownPush} nulo)` : ''}`;

        const activeLens = getMarketLens();

        return `
            <div class="mkt-parallel-board">
                <div class="mkt-lens-bar">
                    <div class="mkt-lens-meta">
                        <span class="mkt-lens-ref">${escHtml(leftShort)} vs ${escHtml(rightShort)}${ouVerdict.targetDisplay ? ` · O/U ${escHtml(ouVerdict.targetDisplay)}` : ''}</span>
                    </div>
                    ${renderLensSwitchHtml(activeLens)}
                </div>

                <div class="mkt-parallel-grid">
                    <section class="mkt-card mkt-card--ah mkt-cmp-section--ah ${ahVerdict.verdict.cls}">
                        <div class="mkt-card-head">
                            <div class="mkt-card-title-group">
                                <span class="mkt-card-title">⚖️ ${escHtml(ahVerdict.targetDisp ? `Hándicap ${ahVerdict.targetDisp}` : 'Hándicap')}</span>
                            </div>
                            <div class="mkt-card-head-right">
                                ${renderFiveDotsHtml(ahVerdict.score5, ahVerdict.verdict.cls)}
                                <span class="mkt-verdict-pill ${ahVerdict.verdict.cls}">${escHtml(ahVerdict.verdict.label)}</span>
                            </div>
                        </div>
                        <div class="mkt-cmp-lines">
                            <div><strong>Cubre AH:</strong> ${escHtml(leftShort)} ${leftAh.ownCover}/${leftAh.ahScoredCount}${leftAh.ownPush ? ` (${leftAh.ownPush} nulo)` : ''} (${lAhPct ?? '-'}%) · ${escHtml(rightShort)} ${rightAh.ownCover}/${rightAh.ahScoredCount}${rightAh.ownPush ? ` (${rightAh.ownPush} nulo)` : ''} (${rAhPct ?? '-'}%) ${ahCovComp}</div>
                            <div><strong>Margen:</strong> ${escHtml(leftShort)} ${escHtml(fmtSigned(leftAh.avgResidual))}g · ${escHtml(rightShort)} ${escHtml(fmtSigned(rightAh.avgResidual))}g ${ahResComp}${commonAh.count > 0 ? ` · <strong>Comunes (${commonAh.count}):</strong> ${commonAh.leftBetter}-${commonAh.equal}-${commonAh.rightBetter}` : ''}</div>
                        </div>
                    </section>

                    <section class="mkt-card mkt-card--ou mkt-cmp-section--ou ${ouVerdict.verdict.cls}">
                        <div class="mkt-card-head">
                            <div class="mkt-card-title-group">
                                <span class="mkt-card-title">⚽ ${escHtml(ouVerdict.targetDisplay ? `Goles O/U ${ouVerdict.targetDisplay}` : `Ø ${fmtAvg(ouVerdict.combAvgOu)}`)}</span>
                            </div>
                            <div class="mkt-card-head-right">
                                ${renderFiveDotsHtml(ouVerdict.score5, ouVerdict.verdict.cls)}
                                <span class="mkt-verdict-pill ${ouVerdict.verdict.cls}">${escHtml(ouVerdict.verdict.label)}</span>
                            </div>
                        </div>
                        <div class="mkt-cmp-lines">
                            <div><strong>Media Exp→Real:</strong> ${escHtml(leftShort)} ${fmtAvg(leftOu.avgScoredOu)}→${fmtAvg(leftOu.avgGoals)}g · ${escHtml(rightShort)} ${fmtAvg(rightOu.avgScoredOu)}→${fmtAvg(rightOu.avgGoals)}g ${expComp}</div>
                            <div><strong>${escHtml(simTitle)}:</strong> ${escHtml(leftShort)} ${escHtml(lSimTxt)} · ${escHtml(rightShort)} ${escHtml(rSimTxt)} ${ouVerdict.targetDisplay ? `· <strong>&gt;${escHtml(ouVerdict.targetDisplay)}:</strong> ${ouVerdict.totalOverToday}/${ouVerdict.totalScored} Over${ouVerdict.totalPushToday ? ` (${ouVerdict.totalPushToday} nulo)` : ''}` : ''}</div>
                        </div>
                    </section>
                </div>
            </div>
        `;
    }

    // ----------------------------------------------------------------------
    // Rivales Comunes (Celdas, Col3 y Cabecera simplificados sin saturación)
    // ----------------------------------------------------------------------
    function renderCommonRivalOuInner(ouVal, scoreVal, isLoading) {
        if (isLoading) {
            return `<span class="cr-ou-chip is-loading" title="Cargando línea O/U...">O/U ···</span>`;
        }
        const ouClean = pickValidOu(ouVal);
        if (!ouClean) {
            const g = parseGoalsTotal(scoreVal);
            return g !== null
                ? `<span class="cr-ou-chip" title="Sin línea O/U registrada · ${g} goles totales">${g}g</span>`
                : '';
        }
        const ev = evalOuOutcome(scoreVal, ouClean);
        let cls = 'is-push';
        let mark = '';
        let tip = `Línea O/U ${ouClean}`;
        if (ev.code === 'OVER') {
            cls = 'is-over';
            mark = ' ↑';
            tip = `Over ${ouClean} (${ev.totalGoals} goles)`;
        } else if (ev.code === 'UNDER') {
            cls = 'is-under';
            mark = ' ↓';
            tip = `Under ${ouClean} (${ev.totalGoals} goles)`;
        } else if (ev.code === 'PUSH') {
            cls = 'is-push';
            mark = ' =';
            tip = `Push ${ouClean} (${ev.totalGoals} goles)`;
        }
        return `<span class="cr-ou-chip ${cls}" title="${escHtml(tip)}">O/U ${escHtml(ouClean)}${mark}</span>`;
    }

    function renderCommonRivalOuChipHtml(ouVal, scoreVal, matchId, isLoading = false, ouLoaded = true) {
        const cleanMid = String(matchId || '').replace(/\D/g, '');
        const ouClean = pickValidOu(ouVal);
        const loadedAttr = (ouLoaded || ouClean || !cleanMid) ? '1' : '0';
        const inner = renderCommonRivalOuInner(ouClean, scoreVal, !ouLoaded && !ouClean && Boolean(cleanMid) ? true : isLoading);
        return `<span class="cr-ou-slot" data-ou-mid="${escHtml(cleanMid)}" data-ou-score="${escHtml(scoreVal || '')}" data-ou-val="${escHtml(ouClean)}" data-ou-loaded="${loadedAttr}">${inner}</span>`;
    }

    function renderCommonRivalCol3OuInner(subjOuRaw, subjScore, refOuRaw, refScore, subjName = 'Equipo', refName = 'Rival') {
        const subjClean = pickValidOu(subjOuRaw);
        const refClean = pickValidOu(refOuRaw);
        const subjEv = evalOuOutcome(subjScore, subjClean);
        const refEv = evalOuOutcome(refScore, refClean);

        let linePart = '';
        if (subjEv.ouNum !== null && refEv.ouNum !== null) {
            const delta = Math.round((subjEv.ouNum - refEv.ouNum) * 100) / 100;
            if (Math.abs(delta) < 0.01) {
                linePart = `<span class="cr-ou-text-line" title="${escHtml(subjName)} y ${escHtml(refName)} tuvieron la misma línea O/U (${subjClean})">= O/U ${escHtml(subjClean)}</span>`;
            } else if (Math.abs(delta) <= 0.26) {
                linePart = `<span class="cr-ou-text-line" title="Líneas O/U similares: ${escHtml(subjName)} (${subjClean}) vs ${escHtml(refName)} (${refClean})">≈ O/U ${escHtml(fmtSigned(delta))}</span>`;
            } else if (delta > 0) {
                linePart = `<span class="cr-ou-text-line is-up" title="${escHtml(subjName)} tuvo línea O/U más alta (${subjClean} vs ${refClean})">↑ lín. ${escHtml(fmtSigned(delta))}</span>`;
            } else {
                linePart = `<span class="cr-ou-text-line is-down" title="${escHtml(subjName)} tuvo línea O/U más baja (${subjClean} vs ${refClean})">↓ lín. ${escHtml(fmtSigned(delta))}</span>`;
            }
        } else if (subjClean || refClean) {
            linePart = `<span class="cr-ou-text-line">O/U ${escHtml(subjClean || '-')} vs ${escHtml(refClean || '-')}</span>`;
        }

        let perfPart = '';
        const codeRank = c => (c === 'OVER' ? 2 : (c === 'PUSH' ? 1 : (c === 'UNDER' ? 0 : null)));
        const sRank = codeRank(subjEv.code);
        const rRank = codeRank(refEv.code);
        const sG = subjEv.totalGoals;
        const rG = refEv.totalGoals;

        if (sRank !== null && rRank !== null) {
            if (sRank > rRank || (sRank === rRank && sG !== null && rG !== null && sG > rG)) {
                perfPart = `<span class="cr-ou-text-perf is-pos" title="${escHtml(subjName)} más Over (${sG}g vs ${subjClean}) que ${escHtml(refName)} (${rG}g vs ${refClean})">▲ +Over (${sG}g vs ${rG}g)</span>`;
            } else if (sRank < rRank || (sRank === rRank && sG !== null && rG !== null && sG < rG)) {
                perfPart = `<span class="cr-ou-text-perf is-neg" title="${escHtml(subjName)} más Under (${sG}g vs ${subjClean}) que ${escHtml(refName)} (${rG}g vs ${refClean})">▼ +Under (${sG}g vs ${rG}g)</span>`;
            } else {
                const tag = subjEv.code === 'OVER' ? 'Over' : (subjEv.code === 'UNDER' ? 'Under' : 'Push');
                perfPart = `<span class="cr-ou-text-perf" title="Mismo resultado O/U (${tag}) y ${sG} goles">● ${tag} (${sG}g)</span>`;
            }
        } else if (sG !== null && rG !== null) {
            if (sG > rG) {
                perfPart = `<span class="cr-ou-text-perf is-pos" title="${escHtml(subjName)} dejó más goles (${sG}g vs ${rG}g)">▲ +Goles (${sG}g vs ${rG}g)</span>`;
            } else if (sG < rG) {
                perfPart = `<span class="cr-ou-text-perf is-neg" title="${escHtml(subjName)} dejó menos goles (${sG}g vs ${rG}g)">▼ -Goles (${sG}g vs ${rG}g)</span>`;
            } else {
                perfPart = `<span class="cr-ou-text-perf" title="Mismos goles totales (${sG}g)">● ${sG}g vs ${rG}g</span>`;
            }
        }

        if (!linePart && !perfPart) {
            return `<span class="cr-ou-text-line">O/U s/d</span>`;
        }
        return [perfPart, linePart].filter(Boolean).join('<span class="mkt-dot">·</span>');
    }

    function renderCommonRivalCol3OuHtml(subjMatch, refMatch, subjName = 'Equipo', refName = 'Rival') {
        const sMid = String(subjMatch?.match_id || '').replace(/\D/g, '');
        const rMid = String(refMatch?.match_id || '').replace(/\D/g, '');
        const sScore = String(subjMatch?.score || '').trim();
        const rScore = String(refMatch?.score || '').trim();
        const sOu = pickValidOu(subjMatch?.ou, subjMatch?.ou_line, subjMatch?.ouLine, subjMatch?.goals_line, subjMatch?.over_under);
        const rOu = pickValidOu(refMatch?.ou, refMatch?.ou_line, refMatch?.ouLine, refMatch?.goals_line, refMatch?.over_under);
        const inner = renderCommonRivalCol3OuInner(sOu, sScore, rOu, rScore, subjName, refName);
        return `<div class="cr-ou-delta-row" data-cr-col3-ou-slot="1" data-subj-mid="${escHtml(sMid)}" data-subj-score="${escHtml(sScore)}" data-subj-ou="${escHtml(sOu)}" data-ref-mid="${escHtml(rMid)}" data-ref-score="${escHtml(rScore)}" data-ref-ou="${escHtml(rOu)}" data-subj-name="${escHtml(subjName)}" data-ref-name="${escHtml(refName)}">${inner}</div>`;
    }

    function renderCommonRivalsOuHeaderSummaryHtml(pairs, targetOuRaw = '', subjName = 'Equipo', refName = 'Rival') {
        const list = Array.isArray(pairs) ? pairs : [];
        if (!list.length) return '';

        const targetNum = parseOuNum(targetOuRaw);
        const targetDisp = pickValidOu(targetOuRaw) || (targetNum !== null ? fmtAvg(targetNum) : '');
        let totalScored = 0;
        let goalsSum = 0;
        let ouKnown = 0;
        let ouSum = 0;
        let ownOver = 0;
        let ownUnder = 0;
        let todayOver = 0;
        let todayUnder = 0;
        let moreOverCount = 0;
        let moreUnderCount = 0;

        list.forEach(pair => {
            const items = [pair.subj, pair.ref].filter(Boolean);
            items.forEach(it => {
                const ouNum = parseOuNum(it.ou);
                const g = parseGoalsTotal(it.score);
                if (ouNum !== null) {
                    ouKnown += 1;
                    ouSum += ouNum;
                }
                if (g === null) return;
                totalScored += 1;
                goalsSum += g;
                if (ouNum !== null) {
                    if (g > ouNum + 0.01) ownOver += 1;
                    else if (g < ouNum - 0.01) ownUnder += 1;
                }
                if (targetNum !== null) {
                    if (g > targetNum + 0.01) todayOver += 1;
                    else if (g < targetNum - 0.01) todayUnder += 1;
                }
            });

            if (pair.subj && pair.ref) {
                const sEv = evalOuOutcome(pair.subj.score, pair.subj.ou);
                const rEv = evalOuOutcome(pair.ref.score, pair.ref.ou);
                const rank = c => (c === 'OVER' ? 2 : (c === 'PUSH' ? 1 : (c === 'UNDER' ? 0 : null)));
                const sR = rank(sEv.code);
                const rR = rank(rEv.code);
                if (sR !== null && rR !== null) {
                    if (sR > rR || (sR === rR && sEv.totalGoals > rEv.totalGoals)) moreOverCount += 1;
                    else if (sR < rR || (sR === rR && sEv.totalGoals < rEv.totalGoals)) moreUnderCount += 1;
                } else if (sEv.totalGoals !== null && rEv.totalGoals !== null) {
                    if (sEv.totalGoals > rEv.totalGoals) moreOverCount += 1;
                    else if (sEv.totalGoals < rEv.totalGoals) moreUnderCount += 1;
                }
            }
        });

        if (!totalScored && !ouKnown) return '';
        const avgGoals = totalScored > 0 ? (goalsSum / totalScored) : null;
        const avgOu = ouKnown > 0 ? (ouSum / ouKnown) : null;

        const useOver = targetNum !== null ? todayOver : ownOver;
        const useDen = targetNum !== null ? totalScored : (ownOver + ownUnder);
        const pct = useDen > 0 ? Math.round((useOver / useDen) * 100) : null;

        let pillCls = 'is-ou-neutral';
        let claveTxt = 'O/U Neutro';
        if (pct !== null) {
            if (pct >= 62 && (avgOu === null || (avgGoals !== null && avgGoals >= avgOu))) {
                pillCls = 'is-ou-over';
                claveTxt = '+OVER';
            } else if (pct <= 38 && (avgOu === null || (avgGoals !== null && avgGoals <= avgOu))) {
                pillCls = 'is-ou-under';
                claveTxt = '+UNDER';
            }
        }

        const labelPrefix = targetDisp ? `>${targetDisp}` : 'O/U';
        const summaryTip = `${subjName} vs ${refName} ante rivales comunes · Ø Línea: ${fmtAvg(avgOu)} · Ø Goles: ${fmtAvg(avgGoals)} · ${subjName} más Over: ${moreOverCount} / más Under: ${moreUnderCount}`;

        return `<span class="cr-sum-pill ${pillCls}" title="${escHtml(summaryTip)}">⚽ ${escHtml(labelPrefix)} ${useOver}/${useDen || totalScored} · Ø ${fmtAvg(avgGoals)}g · ${escHtml(claveTxt)}</span>`;
    }

    function buildVsRivalOuBadgesHtml(actualItem, rivalItem, actualTeam = 'Actual', rivalTeam = 'Rival') {
        if (!actualItem || !rivalItem) return '';
        const badges = [];
        const aOu = parseOuNum(actualItem.ou);
        const rOu = parseOuNum(rivalItem.ou);
        const aG = parseGoalsTotal(actualItem.score);
        const rG = parseGoalsTotal(rivalItem.score);
        const aEv = evalOuOutcome(actualItem.score, actualItem.ou);
        const rEv = evalOuOutcome(rivalItem.score, rivalItem.ou);

        if (aOu !== null && rOu !== null) {
            const diff = Math.round((aOu - rOu) * 100) / 100;
            if (Math.abs(diff) < 0.01) {
                badges.push(`<span class="th-target-badge is-ou-same" title="Misma línea O/U (${actualItem.ou}) que ${escHtml(rivalTeam)}">= Mismo O/U</span>`);
            } else if (Math.abs(diff) <= 0.26) {
                badges.push(`<span class="th-target-badge is-ou-same" title="Líneas O/U similares: ${escHtml(actualTeam)} (${actualItem.ou}) vs ${escHtml(rivalTeam)} (${rivalItem.ou})">≈ O/U ${escHtml(fmtSigned(diff))}</span>`);
            } else if (diff > 0) {
                badges.push(`<span class="th-target-badge is-ou-up" title="${escHtml(actualTeam)} con línea O/U más alta (${actualItem.ou} vs ${rivalItem.ou})">↑ O/U ${escHtml(fmtSigned(diff))}</span>`);
            } else {
                badges.push(`<span class="th-target-badge is-ou-down" title="${escHtml(actualTeam)} con línea O/U más baja (${actualItem.ou} vs ${rivalItem.ou})">↓ O/U ${escHtml(fmtSigned(diff))}</span>`);
            }
        }

        const rank = c => (c === 'OVER' ? 2 : (c === 'PUSH' ? 1 : (c === 'UNDER' ? 0 : null)));
        const aR = rank(aEv.code);
        const rR = rank(rEv.code);
        if (aR !== null && rR !== null) {
            if (aR > rR || (aR === rR && aG !== null && rG !== null && aG > rG)) {
                badges.push(`<span class="th-target-badge is-ou-over" title="${escHtml(actualTeam)} (${aG}g vs ${actualItem.ou}) más Over que ${escHtml(rivalTeam)} (${rG}g vs ${rivalItem.ou})">▲ +Over vs rival</span>`);
            } else if (aR < rR || (aR === rR && aG !== null && rG !== null && aG < rG)) {
                badges.push(`<span class="th-target-badge is-ou-under" title="${escHtml(actualTeam)} (${aG}g vs ${actualItem.ou}) más Under que ${escHtml(rivalTeam)} (${rG}g vs ${rivalItem.ou})">▼ +Under vs rival</span>`);
            } else {
                badges.push(`<span class="th-target-badge is-eq" title="Mismo resultado O/U frente al rival (${aEv.code} · ${aG}g)">● Igual O/U</span>`);
            }
        } else if (aG !== null && rG !== null && (aOu !== null || rOu !== null)) {
            if (aG > rG) {
                badges.push(`<span class="th-target-badge is-ou-over" title="${escHtml(actualTeam)} (${aG}g) superó en goles a ${escHtml(rivalTeam)} (${rG}g)">▲ +Goles (${aG} vs ${rG})</span>`);
            } else if (aG < rG) {
                badges.push(`<span class="th-target-badge is-ou-under" title="${escHtml(actualTeam)} (${aG}g) por debajo en goles de ${escHtml(rivalTeam)} (${rG}g)">▼ -Goles (${aG} vs ${rG})</span>`);
            }
        }

        return badges.join('');
    }

    // ----------------------------------------------------------------------
    // Extracción y sincronización del DOM
    // ----------------------------------------------------------------------
    function parseDomMatchRow(tr, defaultRole, ouCache = {}, ouUnavailable = {}) {
        const ouCell = tr.querySelector('td.ctx-ou, td.th-col-ou');
        const ahCell = tr.querySelector('td.ctx-ah, td.th-col-ah');
        const statsBtn = tr.querySelector('.th-stats-btn, .pre-context-stats-btn');
        const col3Btn = tr.querySelector('.pre-context-col3-btn');
        const movBtn = tr.querySelector('.pre-context-mov-btn');

        const mid = String(
            (ouCell && ouCell.getAttribute('data-ou-mid'))
            || (statsBtn && statsBtn.getAttribute('data-match-id'))
            || ''
        ).replace(/\D/g, '');
        const cachedOu = mid && ouCache ? ouCache[mid] : '';
        const ouVal = pickValidOu(ouCell ? ouCell.getAttribute('data-ou-val') : '', cachedOu);
        const score = String(
            (ouCell && ouCell.getAttribute('data-ou-score'))
            || tr.querySelector('td.ctx-score, td.th-col-score')?.textContent
            || ''
        ).trim();
        const rival = String(
            tr.getAttribute('data-rival-name')
            || tr.querySelector('.pre-context-rival-name-link, .th-col-rival')?.textContent
            || ''
        ).trim();
        const date = String(
            tr.getAttribute('data-row-date')
            || tr.querySelector('td.ctx-date, td.th-col-date')?.getAttribute('title')
            || tr.querySelector('td.ctx-date span:last-child, td.th-col-date span:last-child')?.textContent
            || ''
        ).trim();
        const leagueId = String(
            tr.getAttribute('data-context-league')
            || tr.querySelector('td.ctx-league, td.th-col-league')?.textContent
            || ''
        ).trim();

        const ahVal = pickValidAh(
            tr.getAttribute('data-context-ah'),
            ahCell ? ahCell.getAttribute('data-raw-ah') : '',
            statsBtn ? statsBtn.getAttribute('data-ah') : '',
            statsBtn ? statsBtn.getAttribute('data-row-ah') : '',
            ahCell ? ahCell.textContent : ''
        );

        let teamIsHome;
        if (tr.hasAttribute('data-team-is-home')) {
            teamIsHome = tr.getAttribute('data-team-is-home') === '1';
        } else {
            const venueNode = tr.querySelector('td.ctx-date [title], td.th-col-date [title]');
            const venueTip = venueNode ? String(venueNode.getAttribute('title') || '') : '';
            if (/Casa|Local/i.test(venueTip)) teamIsHome = true;
            else if (/Fuera|Visitante/i.test(venueTip)) teamIsHome = false;
            else teamIsHome = defaultRole !== 'away';
        }

        const sc = parseScorePair(score);
        const gf = sc ? (teamIsHome ? sc.home : sc.away) : null;
        const ga = sc ? (teamIsHome ? sc.away : sc.home) : null;
        const wdl = sc ? (gf > ga ? 'W' : (gf < ga ? 'L' : 'D')) : null;

        const isLoading = Boolean(
            ouCell
            && ouCell.getAttribute('data-ou-loaded') === '0'
            && mid
            && !ouVal
            && !(ouUnavailable && ouUnavailable[mid])
        );
        const parentMatchId = String(
            (statsBtn && statsBtn.getAttribute('data-parent-match-id'))
            || (col3Btn && col3Btn.getAttribute('data-parent-match-id'))
            || ''
        ).replace(/\D/g, '');
        const rowHome = String(
            (statsBtn && statsBtn.getAttribute('data-row-home'))
            || (col3Btn && col3Btn.getAttribute('data-row-home'))
            || ''
        ).trim();
        const rowAway = String(
            (statsBtn && statsBtn.getAttribute('data-row-away'))
            || (col3Btn && col3Btn.getAttribute('data-row-away'))
            || ''
        ).trim();
        const rowHomeId = String((col3Btn && col3Btn.getAttribute('data-row-home-id')) || '').trim();
        const rowAwayId = String((col3Btn && col3Btn.getAttribute('data-row-away-id')) || '').trim();
        const rowHomeRed = String((statsBtn && statsBtn.getAttribute('data-row-home-red')) || '').trim();
        const rowAwayRed = String((statsBtn && statsBtn.getAttribute('data-row-away-red')) || '').trim();
        const rowRole = String((col3Btn && col3Btn.getAttribute('data-row-role')) || defaultRole || '').trim();
        const parentHome = String((col3Btn && col3Btn.getAttribute('data-parent-home')) || '').trim();
        const parentAway = String((col3Btn && col3Btn.getAttribute('data-parent-away')) || '').trim();
        const currentAh = String(
            (col3Btn && col3Btn.getAttribute('data-current-ah'))
            || (movBtn && movBtn.getAttribute('data-current-ah'))
            || ''
        ).trim();
        const rawDate = String((statsBtn && statsBtn.getAttribute('data-row-date')) || date || '').trim();

        return {
            score,
            ou: ouVal,
            rival,
            isLoading,
            ah: ahVal,
            teamIsHome,
            gf,
            ga,
            wdl,
            date,
            matchId: mid,
            leagueId,
            parentMatchId,
            rowHome,
            rowAway,
            rowHomeId,
            rowAwayId,
            rowHomeRed,
            rowAwayRed,
            rowRole,
            parentHome,
            parentAway,
            currentAh,
            rawDate,
        };
    }

    function extractVisibleRowsFromCard(cardEl, ouCache = {}, ouUnavailable = {}) {
        if (!cardEl) return [];
        const visibleRows = Array.from(cardEl.querySelectorAll('tr.pre-context-row'))
            .filter(tr => !tr.hidden && tr.style.display !== 'none');
        const defaultRole = cardEl.getAttribute('data-default-role') || 'home';
        return visibleRows.map(tr => parseDomMatchRow(tr, defaultRole, ouCache, ouUnavailable));
    }

    function applyDateGapCut(rows, maxGapDays = null) {
        const list = Array.isArray(rows) ? rows.slice() : [];
        if (list.length <= 1) return list;
        const limitDays = (Number.isFinite(maxGapDays) && maxGapDays > 0)
            ? maxGapDays
            : (Number(global.HISTORY_DATE_GAP_MAX_DAYS) || 45);
        const maxGapMs = limitDays * 86400000;
        const decorated = list.map((r, idx) => ({
            r,
            idx,
            ms: parseDateToMs(r?.rawDate || r?.date || ''),
        }));
        decorated.sort((a, b) => {
            if (a.ms !== null && b.ms !== null && a.ms !== b.ms) return b.ms - a.ms;
            if (a.ms !== null && b.ms === null) return -1;
            if (a.ms === null && b.ms !== null) return 1;
            return a.idx - b.idx;
        });
        let prevMs = null;
        const kept = [];
        for (let i = 0; i < decorated.length; i += 1) {
            const item = decorated[i];
            if (prevMs !== null && item.ms !== null && Math.abs(prevMs - item.ms) > maxGapMs) {
                break;
            }
            if (item.ms !== null) prevMs = item.ms;
            kept.push(item.r);
        }
        return kept;
    }

    function extractCommonPoolRowsFromCard(cardEl, ouCache = {}, ouUnavailable = {}) {
        if (!cardEl) return [];
        const defaultRole = cardEl.getAttribute('data-default-role') || 'home';
        const panel = cardEl.closest('.pre-context-panel');
        const leagueCb = panel ? panel.querySelector('.pre-filter-league, input[data-filter="same-league"]') : null;
        const onlyLeague = leagueCb ? Boolean(leagueCb.checked) : false;
        const noObsCb = panel ? panel.querySelector('.pre-filter-no-obsolete') : null;
        const hideObsolete = noObsCb ? Boolean(noObsCb.checked) : true;
        const showDateGap = cardEl.getAttribute('data-show-date-gap') === '1';

        const allRows = Array.from(cardEl.querySelectorAll('tr.pre-context-row'));
        const out = [];
        const seen = new Set();
        allRows.forEach(tr => {
            if (hideObsolete && tr.getAttribute('data-obsolete') === '1') return;
            if (onlyLeague && tr.getAttribute('data-same-league') === '0') return;
            const parsed = parseDomMatchRow(tr, defaultRole, ouCache, ouUnavailable);
            const rKey = normRivalKey(parsed.rival);
            if (!rKey || !parseScorePair(parsed.score)) return;
            const dedupKey = `${rKey}|${parsed.date}|${parsed.score}|${parsed.teamIsHome ? '1' : '0'}`;
            if (seen.has(dedupKey)) return;
            seen.add(dedupKey);
            out.push(parsed);
        });
        return showDateGap ? out : applyDateGapCut(out);
    }

    function collectMatching(scope, selector) {
        if (!scope || typeof scope.querySelectorAll !== 'function') return [];
        const list = Array.from(scope.querySelectorAll(selector));
        if (typeof scope.matches === 'function' && scope.matches(selector)) {
            list.unshift(scope);
        }
        return list;
    }

    function syncParentTargetOuOnPanels(scope, ouCache = {}) {
        const panels = collectMatching(scope, '.pre-context-panel[data-parent-match-id]');
        panels.forEach(panel => {
            const pMid = String(panel.getAttribute('data-parent-match-id') || '').replace(/\D/g, '');
            if (!pMid) return;
            const curOu = pickValidOu(panel.getAttribute('data-current-ou'));
            if (!curOu) {
                const resolved = pickValidOu(ouCache && ouCache[pMid]);
                if (resolved) {
                    panel.setAttribute('data-current-ou', resolved);
                    panel.querySelectorAll('.pre-context-moment:first-child [data-ou-summary-slot="1"], .pre-context-moment:first-child [data-ou-verdict-slot="1"]').forEach(el => {
                        if (!pickValidOu(el.getAttribute('data-target-ou'))) {
                            el.setAttribute('data-target-ou', resolved);
                        }
                    });
                }
            }
            const curAh = pickValidAh(panel.getAttribute('data-current-ah'));
            if (curAh) {
                panel.querySelectorAll('.pre-context-moment:first-child [data-ah-summary-slot="1"], .pre-context-moment:first-child [data-ou-verdict-slot="1"]').forEach(el => {
                    if (!pickValidAh(el.getAttribute('data-target-ah'))) {
                        el.setAttribute('data-target-ah', curAh);
                    }
                });
            }
        });

        collectMatching(scope, '[data-th-ou-compare-slot="1"][data-parent-match-id]').forEach(slot => {
            const pMid = String(slot.getAttribute('data-parent-match-id') || '').replace(/\D/g, '');
            if (!pMid) return;
            if (!pickValidOu(slot.getAttribute('data-target-ou'))) {
                const resolved = pickValidOu(ouCache && ouCache[pMid]);
                if (resolved) {
                    slot.setAttribute('data-target-ou', resolved);
                    const parentScope = slot.closest('.team-history-inline-body, #teamHistoryModalBody') || scope;
                    parentScope.querySelectorAll('.th-panel-card [data-ou-summary-slot="1"], [data-cr-ou-summary-slot="1"]').forEach(el => {
                        if (!pickValidOu(el.getAttribute('data-target-ou'))) {
                            el.setAttribute('data-target-ou', resolved);
                        }
                    });
                }
            }
        });
    }

    function refreshAllOuViewsInDom(rootEl = document, ouCache = {}, ouUnavailable = {}, opts = {}) {
        const scope = (rootEl && typeof rootEl.querySelectorAll === 'function') ? rootEl : document;
        syncParentTargetOuOnPanels(scope, ouCache);
        applyMarketLensToDom(getMarketLens());

        // 1A. Tiras limpias de Balance + Hándicap por equipo (.pre-context-team y .th-panel-card)
        collectMatching(scope, '[data-ah-summary-slot="1"]').forEach(slot => {
            const teamCard = slot.closest('.pre-context-team, .th-panel-card');
            if (!teamCard) return;
            const panel = slot.closest('.pre-context-panel');
            const momentEl = slot.closest('.pre-context-moment');
            const isFirstMoment = !momentEl || !momentEl.previousElementSibling || !momentEl.previousElementSibling.classList.contains('pre-context-moment');
            const targetAh = pickValidAh(
                slot.getAttribute('data-target-ah'),
                isFirstMoment && panel ? panel.getAttribute('data-current-ah') : ''
            );
            const sideRole = slot.getAttribute('data-side-role') || teamCard.getAttribute('data-default-role') || 'home';
            const rowsData = extractVisibleRowsFromCard(teamCard, ouCache, ouUnavailable);
            const html = buildTeamAhSummaryHtml(rowsData, targetAh, sideRole);
            if (!rowsData.length || !html) {
                slot.innerHTML = '';
                slot.style.display = 'none';
            } else {
                slot.innerHTML = html;
                slot.style.display = 'flex';
            }
        });

        // 1B. Tiras limpias de O/U por equipo (.pre-context-team y .th-panel-card)
        collectMatching(scope, '[data-ou-summary-slot="1"]').forEach(slot => {
            const teamCard = slot.closest('.pre-context-team, .th-panel-card');
            if (!teamCard) return;
            const panel = slot.closest('.pre-context-panel');
            const momentEl = slot.closest('.pre-context-moment');
            const isFirstMoment = !momentEl || !momentEl.previousElementSibling || !momentEl.previousElementSibling.classList.contains('pre-context-moment');
            const pMid = panel ? String(panel.getAttribute('data-parent-match-id') || '').replace(/\D/g, '') : '';
            const targetOu = pickValidOu(
                slot.getAttribute('data-target-ou'),
                isFirstMoment && panel ? panel.getAttribute('data-current-ou') : '',
                isFirstMoment && pMid ? ouCache?.[pMid] : ''
            );
            const rowsData = extractVisibleRowsFromCard(teamCard, ouCache, ouUnavailable);
            const parentLoading = !targetOu && Boolean(pMid) && !ouUnavailable?.[pMid] && Boolean(opts.inFlight && opts.inFlight.has(pMid));
            const html = buildTeamOuSummaryHtml(rowsData, targetOu, { parentLoading });
            if (!rowsData.length || !html) {
                slot.innerHTML = '';
                slot.style.display = 'none';
            } else {
                slot.innerHTML = html;
                slot.style.display = 'flex';
            }
        });

        // 2. Tablero ejecutivo 0-5 (Hándicap + Goles O/U) encima de cada momento
        collectMatching(scope, '[data-ou-verdict-slot="1"]').forEach(vSlot => {
            const momentEl = vSlot.closest('.pre-context-moment');
            if (!momentEl) return;
            const panel = vSlot.closest('.pre-context-panel');
            const pMid = panel ? String(panel.getAttribute('data-parent-match-id') || panel.getAttribute('data-match-id') || '').replace(/\D/g, '') : '';
            const isFirstMoment = !momentEl.previousElementSibling || !momentEl.previousElementSibling.classList.contains('pre-context-moment');
            const targetOu = pickValidOu(
                vSlot.getAttribute('data-target-ou'),
                isFirstMoment && panel ? panel.getAttribute('data-current-ou') : '',
                isFirstMoment && pMid ? ouCache?.[pMid] : ''
            );
            const targetAh = pickValidAh(
                vSlot.getAttribute('data-target-ah'),
                isFirstMoment && panel ? panel.getAttribute('data-current-ah') : ''
            );
            const teamCards = Array.from(momentEl.querySelectorAll('.pre-context-team'));
            let crSlot = momentEl.querySelector(':scope > [data-mkt-cr-bottom-slot="1"]');
            if (teamCards.length < 2) {
                vSlot.style.display = 'none';
                if (crSlot) {
                    crSlot.innerHTML = '';
                    crSlot.style.display = 'none';
                }
                return;
            }
            const leftRows = extractVisibleRowsFromCard(teamCards[0], ouCache, ouUnavailable);
            const rightRows = extractVisibleRowsFromCard(teamCards[1], ouCache, ouUnavailable);
            const commonLeftRows = extractCommonPoolRowsFromCard(teamCards[0], ouCache, ouUnavailable);
            const commonRightRows = extractCommonPoolRowsFromCard(teamCards[1], ouCache, ouUnavailable);
            const homeName = vSlot.getAttribute('data-home-name') || 'Local';
            const awayName = vSlot.getAttribute('data-away-name') || 'Visitante';
            const html = renderMatchMarketBoardHtml(leftRows, rightRows, targetOu, targetAh, {
                homeName,
                awayName,
                parentMatchId: isFirstMoment ? pMid : '',
                ouCache,
                ouUnavailable,
                commonLeftRows,
                commonRightRows,
                includeCommonRivals: false,
            });
            vSlot.innerHTML = html;
            vSlot.style.display = html ? 'block' : 'none';

            if (!crSlot) {
                crSlot = document.createElement('div');
                crSlot.className = 'mkt-cr-bottom-slot';
                crSlot.setAttribute('data-mkt-cr-bottom-slot', '1');
                const anchorAfter = momentEl.querySelector(':scope > .pre-context-content-grid, :scope > .pre-context-team-scroll');
                const compareBox = momentEl.querySelector(':scope > .pre-context-compare-combined-container');
                if (anchorAfter && anchorAfter.parentNode === momentEl) {
                    anchorAfter.insertAdjacentElement('afterend', crSlot);
                } else if (compareBox && compareBox.parentNode === momentEl) {
                    momentEl.insertBefore(crSlot, compareBox);
                } else {
                    momentEl.appendChild(crSlot);
                }
            }
            const wasCrOpen = Boolean(crSlot.querySelector('input[data-mkt-cr-toggle]')?.checked);
            const commonAhBottom = findVisibleCommonRivalsAh(commonLeftRows, commonRightRows, true, false);
            const crHtml = renderCompactCommonRivalsSectionHtml(commonAhBottom, homeName, awayName, targetOu, {
                targetAhRaw: targetAh,
                parentMatchId: isFirstMoment ? pMid : '',
                isFichaCompleta: false,
                initiallyOpen: wasCrOpen,
            });
            crSlot.innerHTML = crHtml;
            crSlot.style.display = crHtml ? 'block' : 'none';
        });

        // 3. Comparativa unificada en paralelo (Modal e Inline)
        collectMatching(scope, '[data-th-ou-compare-slot="1"]').forEach(pSlot => {
            const wrapper = pSlot.parentElement;
            if (!wrapper) return;
            const cols = Array.from(wrapper.querySelectorAll('.th-parallel-col .th-panel-card'));
            if (cols.length < 2) {
                pSlot.style.display = 'none';
                return;
            }
            const pMid = String(pSlot.getAttribute('data-parent-match-id') || '').replace(/\D/g, '');
            const targetOu = pickValidOu(pSlot.getAttribute('data-target-ou'), pMid ? ouCache?.[pMid] : '');
            const targetAh = pickValidAh(pSlot.getAttribute('data-target-ah'));
            const leftRows = extractVisibleRowsFromCard(cols[0], ouCache, ouUnavailable);
            const rightRows = extractVisibleRowsFromCard(cols[1], ouCache, ouUnavailable);
            const html = renderParallelOuCompareBarHtml(leftRows, rightRows, targetOu, {
                leftName: pSlot.getAttribute('data-left-name') || 'Equipo A',
                rightName: pSlot.getAttribute('data-right-name') || 'Equipo B',
                subjectSide: pSlot.getAttribute('data-subject-side') || 'left',
                targetAh,
            });
            pSlot.innerHTML = html;
            pSlot.style.display = html ? 'block' : 'none';
        });

        // 4. Chips O/U y veredicto Col3 en Rivales Comunes (actualización in-place)
        collectMatching(scope, '.cr-ou-slot[data-ou-loaded="0"][data-ou-mid]').forEach(el => {
            const mid = String(el.getAttribute('data-ou-mid') || '').replace(/\D/g, '');
            const scoreVal = el.getAttribute('data-ou-score') || '';
            if (!mid) {
                el.setAttribute('data-ou-loaded', '1');
                el.setAttribute('data-ou-val', '');
                el.innerHTML = renderCommonRivalOuInner('', scoreVal, false);
                return;
            }
            if (ouCache && ouCache[mid]) {
                const ouVal = pickValidOu(ouCache[mid]);
                el.setAttribute('data-ou-loaded', '1');
                el.setAttribute('data-ou-val', ouVal);
                el.innerHTML = renderCommonRivalOuInner(ouVal, scoreVal, false);
            } else if (ouUnavailable && ouUnavailable[mid]) {
                el.setAttribute('data-ou-loaded', '1');
                el.setAttribute('data-ou-val', '');
                el.innerHTML = renderCommonRivalOuInner('', scoreVal, false);
            }
        });

        collectMatching(scope, '.cr-panel').forEach(crPanel => {
            const pairs = [];
            crPanel.querySelectorAll('[data-cr-col3-ou-slot="1"]').forEach(cSlot => {
                const sMid = String(cSlot.getAttribute('data-subj-mid') || '').replace(/\D/g, '');
                const rMid = String(cSlot.getAttribute('data-ref-mid') || '').replace(/\D/g, '');
                const sOu = pickValidOu(cSlot.getAttribute('data-subj-ou'), sMid && ouCache ? ouCache[sMid] : '');
                const rOu = pickValidOu(cSlot.getAttribute('data-ref-ou'), rMid && ouCache ? ouCache[rMid] : '');
                if (sOu) cSlot.setAttribute('data-subj-ou', sOu);
                if (rOu) cSlot.setAttribute('data-ref-ou', rOu);
                const sScore = cSlot.getAttribute('data-subj-score') || '';
                const rScore = cSlot.getAttribute('data-ref-score') || '';
                const sName = cSlot.getAttribute('data-subj-name') || 'Equipo';
                const rName = cSlot.getAttribute('data-ref-name') || 'Rival';
                cSlot.innerHTML = renderCommonRivalCol3OuInner(sOu, sScore, rOu, rScore, sName, rName);
                pairs.push({
                    subj: { ou: sOu, score: sScore },
                    ref: { ou: rOu, score: rScore },
                });
            });
            const sumSlot = crPanel.querySelector('[data-cr-ou-summary-slot="1"]');
            if (sumSlot && pairs.length) {
                const targetOu = pickValidOu(sumSlot.getAttribute('data-target-ou'));
                const sName = sumSlot.getAttribute('data-subj-name') || 'Equipo';
                const rName = sumSlot.getAttribute('data-ref-name') || 'Rival';
                sumSlot.innerHTML = renderCommonRivalsOuHeaderSummaryHtml(pairs, targetOu, sName, rName);
            }
        });
    }

    initMarketInteractions();

    global.OuContextAnalyzer = {
        escHtml,
        parseOuNum,
        pickValidOu,
        parseAhNum,
        pickValidAh,
        getOuCluster,
        getAhCluster,
        parseGoalsTotal,
        evalOuOutcome,
        evalAhOutcome,
        fmtAvg,
        fmtSigned,
        normRivalKey,
        getMarketLens,
        setMarketLens,
        isBoardExpanded,
        setBoardExpanded,
        analyzeTeamOuRows,
        analyzeTeamAhRows,
        buildTeamAhSummaryHtml,
        buildTeamOuSummaryHtml,
        findVisibleCommonRivalsOu,
        findVisibleCommonRivalsAh,
        computeMatchOuVerdict,
        computeMatchAhVerdict,
        renderMatchMarketBoardHtml,
        renderCompactCommonRivalsSectionHtml,
        renderMatchOuVerdictBarHtml,
        renderParallelOuCompareBarHtml,
        renderCommonRivalOuChipHtml,
        renderCommonRivalCol3OuHtml,
        renderCommonRivalsOuHeaderSummaryHtml,
        buildVsRivalOuBadgesHtml,
        extractVisibleRowsFromCard,
        extractCommonPoolRowsFromCard,
        applyDateGapCut,
        extractLatestMatchSignal,
        extractRecentH2hInfo,
        getMissingH2hOuMatchIds,
        refreshAllOuViewsInDom,
    };
})(window);
