(function () {
    'use strict';

    const state = {
        id: '',
        data: null,
        error: '',
        busy: false,
        scope: 'venue',
        lens: 'causal',
        alDia: true,
        sameLeague: true,
        window6m: true,
        homeAnchor: '',
        awayAnchor: '',
        seq: 0,
        open: new Set(),
        openTriang: new Set(),
        stats: new Map(),
        matchStats: new Map(),
        pending: new Set(),
        targets: {},
    };

    let root = null;
    let fetchStats = null;

    const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({
        '&': '&amp;',
        '<': '&lt;',
        '>': '&gt;',
        '"': '&quot;',
        "'": '&#39;',
    }[c]));

    const number = (v, signed = false) => {
        if (v == null || v === '' || !Number.isFinite(Number(v))) return '—';
        const n = Number(v);
        return `${signed && n > 0 ? '+' : ''}${n.toFixed(2).replace(/\.00$/, '')}`;
    };

    const active = yes => (yes ? ' is-active' : '');
    const sideName = side => (side === 'home' ? 'Local' : 'Visitante');

    function translator(t) {
        const ah = t?.ah_num;
        const ou = t?.ou_num;
        let line = 'AH sin cuota';
        if (ah != null && Math.abs(ah) < 1e-6) {
            line = 'AH 0: Gana para cobrar · Empate nulo';
        } else if (ah != null) {
            const n = Math.abs(ah);
            const floor = Math.floor(n + 1e-6);
            const fraction = Math.round((n - floor) * 100);
            const fav = ah > 0 ? (t.home || 'Local') : (t.away || 'Visitante');
            let detail;
            if (fraction === 25) {
                detail = floor === 0 ? 'Empate = ½✗, 1g+ = ✓' : `${floor}g = ½✗, ${floor + 1}g+ = ✓`;
            } else if (fraction === 50) {
                detail = `${floor + 1}g+ = ✓`;
            } else if (fraction === 75) {
                detail = `${floor + 1}g = ½✓, ${floor + 2}g+ = ✓`;
            } else if (fraction === 0) {
                detail = `${floor}g = nulo, ${floor + 1}g+ = ✓`;
            } else {
                detail = `${floor + 1}g+ = ✓`;
            }
            line = `Win ${fav} (${detail})`;
        }

        if (ou != null) {
            const n = Math.floor(ou + 1e-6);
            const fraction = Math.round((ou - n) * 100);
            let ouDetail = '';
            if (fraction === 75) ouDetail = ` (${n + 1}g = ½✓, ${n + 2}g+ = ✓)`;
            else if (fraction === 25) ouDetail = ` (${n}g = ½✗, ${n + 1}g+ = ✓)`;
            else if (fraction === 0) ouDetail = ` (${n}g = nulo, ${n + 1}g+ = ✓)`;
            line += ` · Over pide ${n + 1}+ goles${ouDetail}`;
        }
        return line;
    }

    function controls() {
        const t = state.data?.target || {};
        return `<div class="ta-control-head">
            <div class="ta-head-info">
                <b class="ta-eyebrow"><i class="fa-solid fa-brain"></i> TRIANGULACIÓN CAUSAL AL DÍA · 4 PILARES (50/50)</b>
                <h2>${esc(t.home || 'Local')} <span>vs</span> ${esc(t.away || 'Visitante')}</h2>
                <p>${esc(t.league_name || 'Liga')} · ${esc(t.date || '—')} · <b>AH Hoy ${esc(t.ah ?? '—')} · O/U Hoy ${esc(t.ou ?? '—')}</b></p>
                <small class="ta-pide-hoy">Pide hoy: ${esc(translator(t))}</small>
            </div>
            <div class="ta-controls">
                <div class="ta-switch" role="group" aria-label="Ámbito de estudio">
                    <button type="button" data-ta-scope="venue" class="${active(state.scope === 'venue')}">Condición Real (Casa/Fuera)</button>
                    <button type="button" data-ta-scope="total" class="${active(state.scope === 'total')}">Últimos 10 Totales</button>
                </div>
                <div class="ta-toggles">
                    <button type="button" data-ta-toggle="alDia" class="${active(state.alDia)}">${state.alDia ? 'Al día: ACTIVO' : 'Foto histórica'}</button>
                    <button type="button" data-ta-toggle="sameLeague" class="${active(state.sameLeague)}">Liga actual ${state.sameLeague ? '✓' : '×'}</button>
                    <button type="button" data-ta-toggle="window6m" class="${active(state.window6m)}">Ventana ${state.window6m ? '≤ 6m' : '> 6m'}</button>
                    <button type="button" data-ta-refresh ${state.busy ? 'disabled' : ''}><i class="fa-solid fa-rotate ${state.busy ? 'fa-spin' : ''}"></i> Actualizar</button>
                </div>
            </div>
        </div>`;
    }

    function badgeToneClass(tone) {
        if (tone === 'fav' || tone === 'local' || tone === 'over') return 'is-up';
        if (tone === 'dog' || tone === 'away' || tone === 'under') return 'is-amber';
        return 'is-neutral';
    }

    function pillarChipsHtml(pillars) {
        if (!pillars) return '';
        const chips = [];
        if (pillars.fav_virgin) chips.push('<span class="ta-pchip is-warn">⚠️ Favorito Virgen (0 fav)</span>');
        (pillars.dog_profile?.badges || []).forEach(b => {
            const cls = b.includes('COLADERO') ? 'is-up' : (b.includes('SEQUÍA') ? 'is-info' : 'is-warn');
            chips.push(`<span class="ta-pchip ${cls}">${esc(b)}</span>`);
        });
        (pillars.standings_context?.badges || []).forEach(b => {
            const cls = b.includes('TRAMPA') ? 'is-red' : 'is-info';
            chips.push(`<span class="ta-pchip ${cls}">${esc(b)}</span>`);
        });
        return chips.length ? `<div class="ta-pillar-chips">${chips.join('')}</div>` : '';
    }

    function quick() {
        const p = state.data;
        const t = p.target;
        const m = p.metrics;
        const pillars = p.pillars || {};
        const sp = p.structured_prediction || {};
        const ouReal = p.ou_real || p.verdict_ou || {};
        const stats = ouReal.venue || {};
        const activeLens = state.lens === 'causal' ? null : p.lenses[state.lens];
        const synth = activeLens?.synthesis || null;

        let ahLabel = sp.handicap?.label || 'LÍNEA AJUSTADA · NO BET';
        let ahTone = sp.handicap?.tone || 'neutral';
        let ahBullets = '';

        if (state.lens === 'causal') {
            const c = pillars.causal_counts || {};
            const dp = pillars.dog_profile || {};
            ahBullets = `<li>${c.PRUEBA_DE_FUERZA || 0} prueba fuerza · ${c.TROPIEZO_JUSTIFICADO || 0} trop. justif. · ${c.ALARMA_REAL || 0} alarma(s) · Score ${number(pillars.net_causal_score, true)}</li>
                <li>${esc(pillars.right_name || 'Rival')}: ${esc(dp.ved_str || '—')} · GF/GC ${number(dp.gf_avg)}/${number(dp.ga_avg)} · Conf. ${esc(sp.handicap?.confidence || 'BAJA')}</li>`;
        } else if (state.lens === 'direct') {
            ahLabel = synth?.ah_label || ahLabel;
            ahTone = synth?.signal_tone || ahTone;
            const c = synth?.counts || { MEJORA: 0, IGUALA: 0, EMPEORA: 0 };
            ahBullets = `<li>${synth?.consensus_agree ? 'Ambas anclas coinciden en dirección' : 'Consenso entre Lente 1 y Lente 2'}</li>
                <li>Comunes directos: +${esc(t.home)} ${c.MEJORA} · = ${c.IGUALA} · +${esc(t.away)} ${c.EMPEORA}${synth?.excluded ? ` · ${synth.excluded} sin AH excl.` : ''}</li>`;
        } else {
            ahLabel = synth?.ah_label || ahLabel;
            ahTone = synth?.signal_tone || ahTone;
            const todaySideExig = state.lens === 'home' ? t.home_target_ah : t.away_target_ah;
            ahBullets = `<li>AH Teórico ${number(synth?.ah_teorico)} vs Hoy ${number(todaySideExig)} · Edge ${number(synth?.edge, true)}${synth?.anchor_venue_adjusted ? ' (ancla aj. localía)' : ''}</li>
                <li>▲ ${synth?.counts?.MEJORA || 0} mejora · ● ${synth?.counts?.IGUALA || 0} iguala · ▼ ${synth?.counts?.EMPEORA || 0} empeora${synth?.excluded ? ` · ${synth.excluded} sin AH excl.` : ''}</li>`;
        }

        const line = (side, s) => {
            const st = pillars.standings_context?.[side] || {};
            const rank = st.pos || t[side + '_rank'];
            const ppgTxt = st.ppg != null ? ` · ${number(st.ppg)} PPG` : '';
            return `<div class="ta-photo-team">
                <b>${esc(t[side])} ${rank ? `<small>#${esc(rank)}${ppgTxt}</small>` : ''}</b>
                <span>${esc(s.ved_str)} · GF/GC ${number(s.gf_avg)}/${number(s.ga_avg)}</span>
                <span>AH ${s.ah_cover}/${s.ah_decided} · O/U >${esc(t.ou ?? '—')}: ${s.ou_over_today}/${s.ou_decided_today} · ${s.n} PJ${s.low_sample ? ' · Muestra baja' : ''}</span>
            </div>`;
        };

        const anchor = activeLens?.anchor;
        const anchorRefText = anchor
            ? `Ancla: ${anchor.rival || '—'} (${anchor.score || '—'} · O/U ${anchor.ou || '—'} ${anchor.ou_res || 's/d'})`
            : (ouReal.drought_note || ouReal.totals_note || 'Frecuencia exclusiva en Condición Real');

        return `<div class="ta-quick-grid">
            <article>
                <small>RADIOGRAFÍA · ${state.scope === 'venue' ? 'CONDICIÓN REAL' : 'ÚLTIMOS 10 TOTALES'}</small>
                ${line('home', m.home)}
                ${line('away', m.away)}
            </article>
            <article class="ta-ah-card">
                <small>VEREDICTO HÁNDICAP · AH ${esc(t.ah ?? '—')}</small>
                <strong class="ta-verdict-badge ${badgeToneClass(ahTone)}">${esc(ahLabel)}</strong>
                ${pillarChipsHtml(pillars)}
                <ul>${ahBullets}</ul>
            </article>
            <article class="ta-ou-card">
                <small>GOLES EN CONDICIÓN REAL · O/U ${esc(t.ou ?? '—')}</small>
                <strong class="ta-verdict-badge ${badgeToneClass(ouReal.tone)}">${esc(ouReal.verdict_label || 'O/U NEUTRO')}</strong>
                <span>Cond. Real &gt;${esc(t.ou ?? '—')}: ${stats.over || 0}/${stats.decided || 0} · Media comb. ${number(ouReal.combined_mean)} (gap ${number(ouReal.goal_gap, true)})</span>
                <span>${esc(anchorRefText)}</span>
                ${ouReal.veto_under ? '<b class="ta-warn">Under bloqueado por Exp→Real y goles encajados</b>' : ''}
            </article>
        </div>`;
    }

    function switcher() {
        const l = state.data.lenses;
        const ca = state.data.causal_audit || {};
        const tabs = [
            ['causal', 'Auditoría 4 Pilares (FAV vs DOG)', `${ca.left_name || 'Local'} vs ${ca.right_name || 'Visitante'} · Causal Al Día`],
            ['home', 'Lente 1 · Ancla Local', `${l.home.left_name || 'Sin ancla'} vs ${l.home.right_name} · ${l.home.pairs.length} com.`],
            ['away', 'Lente 2 · Ancla Visitante', `${l.away.left_name || 'Sin ancla'} vs ${l.away.right_name} · ${l.away.pairs.length} com.`],
            ['direct', 'Lente 3 · Cara a Cara Directo', `${l.direct.left_name} vs ${l.direct.right_name} · ${l.direct.pairs.length} com.`],
        ];
        return `<div class="ta-lenses ta-lenses-4" role="tablist" aria-label="Lentes de triangulación">
            ${tabs.map(([key, title, sub]) => `<button type="button" role="tab" aria-selected="${state.lens === key}" data-ta-lens="${key}" class="${active(state.lens === key)}">
                <span>${esc(title)}</span>
                <small>${esc(sub)}</small>
            </button>`).join('')}
        </div>`;
    }

    function statsButton(key, matches, title = 'Stats') {
        state.targets[key] = matches.filter(Boolean);
        const isOpen = state.open.has(key);
        return `<button type="button" class="ta-stats-btn ${isOpen ? 'is-open' : ''}" data-ta-stats="${esc(key)}" aria-expanded="${isOpen}" title="Desplegar tarjetas verticales de estadísticas bajo demanda">
            <i class="fa-solid fa-chart-simple"></i> ${esc(title)}
        </button>`;
    }

    function anchorStatsKey(lensKey, anchor) {
        return `anchor-${lensKey}-${anchor?.match_id || anchor?.date || 'none'}`;
    }

    function anchorBar(lens) {
        if (!lens.anchor || !lens.options?.length) return '';
        const a = lens.anchor;
        const s = lens.synthesis;
        const statsKey = anchorStatsKey(state.lens, a);
        const ahCode = a.ah_eval?.collapsed || 'SIN_DATO';
        const ahPillCls = ahCode === 'COVER' ? 'is-cover' : (ahCode === 'NO_COVER' ? 'is-nocover' : 'is-push');
        const ouCls = a.ou_res === 'OVER' ? 'is-over' : (a.ou_res === 'UNDER' ? 'is-under' : 'is-push');
        const ouArrow = a.ou_res === 'OVER' ? '↑' : (a.ou_res === 'UNDER' ? '↓' : '=');

        return `<div class="ta-anchor is-${state.lens}">
            <div class="ta-anchor-select">
                <label for="ta-anchor-selector">ANCLA ${sideName(state.lens).toUpperCase()}</label>
                <select id="ta-anchor-selector" data-ta-anchor="${state.lens}">
                    ${lens.options.map((r, i) => `<option value="${esc(r.match_id)}" ${String(r.match_id) === String(a.match_id) ? 'selected' : ''}>#${i + 1} · ${esc(r.short_date || r.date)} · ${esc(r.rival)} (${esc(r.score)} · AH ${esc(r.ah)} ${esc(r.ah_eval?.short || '—')}) · [${r.common_count} com.]</option>`).join('')}
                </select>
                <span>${esc(state.scope === 'venue' ? lens.condition : 'Últimos 10 Totales')} · ${lens.options.length} rivales disponibles</span>
            </div>
            <div class="ta-anchor-pills">
                <b class="ta-anchor-score">${esc(a.score || '—')}</b>
                <span class="ta-pill ${ahPillCls}">AH ${esc(a.ah)} ${esc(a.ah_eval?.short || '')}</span>
                <span class="ta-pill ${ouCls}">O/U ${esc(a.ou)} ${ouArrow}</span>
                <span class="ta-pill ta-synth-pill">▲ ${s.counts.MEJORA} · ● ${s.counts.IGUALA} · ▼ ${s.counts.EMPEORA} · Teór ${number(s.ah_teorico)} vs Hoy ${number(s.today_exig)}</span>
                ${statsButton(statsKey, [a], 'Stats Ancla')}
            </div>
            ${s.excluded ? `<p class="ta-excluded">${s.excluded} fila(s) sin cuota AH excluidas del cálculo</p>` : ''}
        </div>${statsPanel(statsKey)}`;
    }

    function matchCell(row) {
        if (!row) return '<div class="ta-match is-empty">Sin partido adicional</div>';
        const home = row.venue === 'home';
        const wdlCls = row.wdl === 'W' ? 'is-w' : (row.wdl === 'L' ? 'is-l' : 'is-d');
        const covCol = row.ah_eval?.collapsed || 'SIN_DATO';
        const covCls = covCol === 'COVER' ? 'is-cover' : (covCol === 'NO_COVER' ? 'is-nocover' : (covCol === 'PUSH' ? 'is-push' : 'is-empty'));
        const ah = row.ah_num == null ? '—' : `${row.ah} ${row.ah_eval?.short || ''}`;
        const ouCls = row.ou_res === 'OVER' ? 'is-over' : (row.ou_res === 'UNDER' ? 'is-under' : 'is-push');
        const ouArrow = row.ou_res === 'OVER' ? '↑' : (row.ou_res === 'UNDER' ? '↓' : '=');

        return `<div class="ta-match ${wdlCls}">
            <span class="ta-date">
                <b class="${home ? 'is-home' : 'is-away'}">${home ? 'H' : 'V'}</b>
                <span>${esc(row.short_date || row.date)}</span>
                <small>L.${esc(row.league_id || '—')}</small>
            </span>
            <strong title="${esc(row.home_team)} vs ${esc(row.away_team)}">${esc(row.rival || '')}</strong>
            <span class="ta-ou ${ouCls}">${esc(row.ou || '—')} ${ouArrow}</span>
            <b class="ta-score ${wdlCls}">${esc(row.score || '—')}</b>
            <span class="ta-ah ${covCls}">${esc(ah)}</span>
        </div>`;
    }

    function statsPanel(key) {
        if (!state.open.has(key)) return '';
        return `<div class="ta-stats-pair" data-ta-panel="${esc(key)}">${state.pending.has(key) ? '<p class="ta-stats-loading"><i class="fa-solid fa-spinner fa-spin me-1"></i>Cargando estadísticas…</p>' : (state.stats.get(key) || '<p>Sin estadísticas disponibles.</p>')}</div>`;
    }

    function causalInlineDetail(row, leftSide, dogName) {
        const key = `tri-${row.match_id || row.audit?.order_num}`;
        if (!state.openTriang.has(key)) return '';
        const au = row.audit || {};
        const td = au.triangulation_detail || {};
        const deltaTxt = td.delta_nivel != null ? `ΔNivel ${number(td.delta_nivel, true)}` : 'Sin referencia directa/común';

        let bodyHtml = '';
        if (td.source === 'DIRECT' && td.direct_match) {
            const dm = td.direct_match;
            bodyHtml = `<div class="ta-tri-inline-direct">
                <span>Cruce directo reciente (${esc(dm.short_date || dm.date)}): <b>${esc(dm.home_team)} ${esc(dm.score)} ${esc(dm.away_team)}</b> (AH ${esc(dm.ah)} · ${esc(td.venue_rel)})</span>
            </div>`;
        } else if (td.common_pairs?.length) {
            bodyHtml = `<div class="ta-tri-inline-table">
                ${td.common_pairs.slice(0, 6).map(cp => `<div class="ta-tri-inline-row ${cp.has_valid_ah ? '' : 'is-no-ah'}">
                    <b>${esc(cp.rival)}</b>
                    <span>${esc(row.rival)}: ${esc(cp.ref_match.score)} (AH ${esc(cp.ref_match.ah)})</span>
                    <span>${esc(dogName)}: ${esc(cp.eval_match.score)} (AH ${esc(cp.eval_match.ah)})</span>
                    <span class="ta-venue-rel ${String(cp.venue_rel).includes('≠') ? 'is-diff' : ''}">${esc(cp.venue_rel)}</span>
                    <span>${cp.has_valid_ah ? `Δ ${number(cp.diff, true)}` : 'Sin cuota AH'}</span>
                </div>`).join('')}
            </div>`;
        } else {
            bodyHtml = `<p class="ta-tri-inline-empty">${esc(td.source_label || 'Sin rivales comunes')} · ${esc(au.rival_label || '')}</p>`;
        }

        return `<div class="ta-tri-inline" data-ta-tri-panel="${esc(key)}">
            <div class="ta-tri-inline-head">
                <span><b>${esc(row.rival)}</b> vs ${esc(dogName)} · ${esc(td.source_label || '')} · <b>${esc(deltaTxt)}</b> (${esc(au.rival_label || 'Sin referencia')})</span>
                ${row.match_id ? `<button type="button" class="ta-use-anchor-btn" data-ta-use-anchor="${esc(leftSide)}" data-ta-match="${esc(row.match_id)}">⚓ Abrir en Lente Ancla</button>` : ''}
            </div>
            ${bodyHtml}
        </div>`;
    }

    function causalLensView() {
        const ca = state.data.causal_audit || {};
        const pillars = state.data.pillars || {};
        const sc = pillars.standings_context || {};
        const dp = pillars.dog_profile || {};
        const leftSide = ca.left_side || 'home';
        const rightSide = ca.right_side || 'away';
        const leftSt = sc[leftSide] || {};
        const rightSt = sc[rightSide] || {};
        const leftRows = ca.left_rows || [];
        const rightRows = ca.right_rows || [];
        const cc = ca.causal_counts || {};

        const leftCards = leftRows.length ? leftRows.map((r, i) => {
            const au = r.audit || {};
            const sKey = `causal-L-${r.match_id || i}`;
            const tKey = `tri-${r.match_id || au.order_num}`;
            const tOpen = state.openTriang.has(tKey);
            const causalCls = `is-${au.causal_tone || 'neutral'}`;
            const tags = [
                `<span class="ta-tag is-num">#${au.order_num || (i + 1)}</span>`,
                au.same_ah_tag ? '<span class="ta-tag is-same-ah">Mismo AH</span>' : '',
                au.is_common_with_dog ? '<span class="ta-tag is-common">★ Común</span>' : '',
                au.role_change ? '<span class="ta-tag is-role">⚠️ Cambio rol</span>' : '',
            ].filter(Boolean).join('');

            return `<div class="ta-causal-row" data-ta-rival-norm="${esc(r.rival_norm || '')}">
                <div class="ta-causal-top">
                    <div class="ta-causal-tags">${tags}</div>
                    <div class="ta-causal-badges">
                        <span class="ta-causal-badge ${causalCls}">${esc(au.causal_label || 'Sin cuota AH')}</span>
                        ${au.delta_nivel != null ? `<span class="ta-tier-chip" title="${esc(au.source_label || '')}">${esc(au.rival_label)} (${number(au.delta_nivel, true)})</span>` : `<span class="ta-tier-chip">${esc(au.rival_label || 'Sin ref.')}</span>`}
                    </div>
                </div>
                ${matchCell(r)}
                <div class="ta-causal-actions">
                    <button type="button" class="ta-tri-btn ${tOpen ? 'is-open' : ''}" data-ta-triang="${esc(tKey)}" aria-expanded="${tOpen}">🔍 Triang. Al Día</button>
                    ${statsButton(sKey, [r], 'Stats')}
                </div>
                ${causalInlineDetail(r, leftSide, ca.right_name || 'Rival')}
                ${statsPanel(sKey)}
            </div>`;
        }).join('') : '<p class="ta-empty">Sin partidos en el ámbito seleccionado.</p>';

        const rightCards = rightRows.length ? rightRows.map((r, i) => {
            const sKey = `causal-R-${r.match_id || i}`;
            const ahRec = r.team_exig != null ? -Number(r.team_exig) : null;
            const highAhTag = ahRec != null && ahRec >= 1.0 ? '<span class="ta-tag is-high-ah">AH ≥ +1</span>' : '';
            const commonTag = r.is_common_with_fav ? '<span class="ta-tag is-common">★ Común</span>' : '';
            return `<div class="ta-causal-row" data-ta-rival-norm="${esc(r.rival_norm || '')}">
                <div class="ta-causal-top">
                    <div class="ta-causal-tags"><span class="ta-tag is-num">#${i + 1}</span>${commonTag}${highAhTag}</div>
                    <span class="ta-tier-chip">Recibido: ${ahRec != null ? number(ahRec, true) : '—'}</span>
                </div>
                ${matchCell(r)}
                <div class="ta-causal-actions">
                    ${statsButton(sKey, [r], 'Stats')}
                    ${r.match_id ? `<button type="button" class="ta-use-anchor-btn" data-ta-use-anchor="${esc(rightSide)}" data-ta-match="${esc(r.match_id)}">⚓ Ancla</button>` : ''}
                </div>
                ${statsPanel(sKey)}
            </div>`;
        }).join('') : '<p class="ta-empty">Sin partidos en el ámbito seleccionado.</p>';

        return `<section class="ta-lens" aria-label="Auditoría 4 Pilares">
            <div class="ta-dual-heading">
                <div class="is-mirror">
                    <b>${esc(ca.left_name || 'Local')} ${leftSt.pos ? `(#${leftSt.pos} · PPG ${number(leftSt.ppg)})` : ''} · ${ca.mode === 'PICKEM' ? 'LOCAL EN CASA' : 'FAVORITO HOY'}</b>
                    <small>${cc.PRUEBA_DE_FUERZA || 0} prueba fuerza · ${cc.TROPIEZO_JUSTIFICADO || 0} trop. justif. · ${cc.ALARMA_REAL || 0} alarma(s)${ca.fav_virgin ? ' · ⚠️ FAVORITO VIRGEN' : ''}</small>
                </div>
                <div class="is-current">
                    <b>${esc(ca.right_name || 'Visitante')} ${rightSt.pos ? `(#${rightSt.pos} · PPG ${number(rightSt.ppg)})` : ''} · ${ca.mode === 'PICKEM' ? 'VISITANTE FUERA' : 'NO FAVORITO'}</b>
                    <small>${esc(dp.ved_str || '—')} · GF/GC ${number(dp.gf_avg)}/${number(dp.ga_avg)} · AH med. rec. ${number(dp.avg_ah_received, true)}${dp.badges?.length ? ` · ${dp.badges.join(' · ')}` : ''}</small>
                </div>
            </div>
            <div class="ta-causal-grid">
                <div class="ta-causal-col">${leftCards}</div>
                <div class="ta-causal-col">${rightCards}</div>
            </div>
        </section>`;
    }

    function pairBlock(pair, i) {
        const key = `${state.scope}-${state.lens}-common-${pair.ref_match.match_id || i}-${pair.eval_match.match_id || i}`;
        const isOpposite = String(pair.venue_rel || '').includes('≠');
        const semCls = String(pair.perf || 'sin_ah').toLowerCase();
        return `<div class="ta-pair">
            <div class="ta-pair-reading">
                <b>#${i + 1} · ${esc(pair.rival)}</b>
                <span class="ta-sem ${esc(semCls)}">${esc(pair.label)}</span>
                <span class="ta-venue-rel ${isOpposite ? 'is-diff' : ''}">${esc(pair.venue_rel)}</span>
                <span class="ta-delta-pill">ΔAH aj. ${number(pair.delta_ah_adj, true)}</span>
                ${statsButton(key, [pair.ref_match, pair.eval_match], 'Stats')}
            </div>
            <div class="ta-pair-matches">
                ${matchCell(pair.ref_match)}
                ${matchCell(pair.eval_match)}
            </div>
            ${statsPanel(key)}
        </div>`;
    }

    function restAnchorSide(column) {
        if (state.lens === 'direct') return column;
        if (state.lens === 'home' && column === 'away') return 'away';
        if (state.lens === 'away' && column === 'home') return 'home';
        return '';
    }

    function lensView() {
        if (state.lens === 'causal') return causalLensView();
        const lens = state.data.lenses[state.lens];
        const pairs = lens.pairs || [];
        const max = Math.max(lens.left_rest.length, lens.right_rest.length);

        const rest = Array.from({ length: max }, (_, i) => {
            const a = lens.left_rest[i];
            const b = lens.right_rest[i];
            const cell = (r, column) => {
                if (!r) return `<div class="ta-rest-cell">${matchCell(null)}</div>`;
                const key = `rest-${state.lens}-${column}-${r.match_id || i}`;
                const anchorSide = restAnchorSide(column);
                return `<div class="ta-rest-cell">
                    ${matchCell(r)}
                    <div class="ta-rest-actions">
                        ${statsButton(key, [r], 'Stats')}
                        ${anchorSide && r.match_id ? `<button type="button" class="ta-use-anchor-btn" data-ta-use-anchor="${anchorSide}" data-ta-match="${esc(r.match_id)}" title="Fijar este partido como Rival Ancla">⚓ Usar como Ancla</button>` : ''}
                    </div>
                    ${statsPanel(key)}
                </div>`;
            };
            return `<div class="ta-rest-pair">${cell(a, 'home')}${cell(b, 'away')}</div>`;
        }).join('');

        const headers = `<div class="ta-dual-heading">
            <div class="is-mirror">
                <b>${esc(lens.left_name || 'Espejo')}</b>
                <small>Fecha · H/V · Liga · Rival · O/U · Res · AH</small>
            </div>
            <div class="is-current">
                <b>${esc(lens.right_name)}</b>
                <small>Fecha · H/V · Liga · Rival · O/U · Res · AH</small>
            </div>
        </div>`;

        return `<section class="ta-lens" aria-label="${esc(state.lens)}">
            ${anchorBar(lens)}
            ${headers}
            <h4 class="ta-section-label">Rivales comunes alineados · ${pairs.length}</h4>
            ${pairs.length ? pairs.map(pairBlock).join('') : '<p class="ta-empty">Sin rivales comunes guardados en este ámbito. Cambia el Rival Ancla o desactiva filtros.</p>'}
            <h4 class="ta-section-label">Otros partidos recientes (sin rival común)</h4>
            ${rest || '<p class="ta-empty">No hay otros partidos en el ámbito activo.</p>'}
        </section>`;
    }

    function structuredPredictionBlock() {
        const sp = state.data?.structured_prediction;
        if (!sp) return '';
        const h = sp.handicap || {};
        const g = sp.goals || {};
        return `<section class="ta-structured-pred" aria-label="Predicción Estructurada">
            <div class="ta-sp-head">
                <b><i class="fa-solid fa-bullseye me-1"></i>PREDICCIÓN ESTRUCTURADA (4 PILARES CAUSALES)</b>
                <span>Confianza Hándicap: <b>${esc(h.confidence || 'BAJA')}</b> · Confianza O/U: <b>${esc(g.confidence || 'BAJA')}</b></span>
            </div>
            <div class="ta-sp-grid">
                <article class="ta-sp-card">
                    <small>1. VEREDICTO HÁNDICAP</small>
                    <strong class="ta-verdict-badge ${badgeToneClass(h.tone)}">${esc(h.label || 'LÍNEA AJUSTADA · NO BET')}</strong>
                    <ul class="ta-sp-factors">
                        ${(h.factors || []).map(f => `<li><b>${esc(f.pillar)}:</b> ${esc(f.text)}</li>`).join('')}
                    </ul>
                </article>
                <article class="ta-sp-card">
                    <small>2. VEREDICTO GOLES (O/U EN CONDICIÓN REAL)</small>
                    <strong class="ta-verdict-badge ${badgeToneClass(g.tone)}">${esc(g.label || 'O/U NEUTRO')}</strong>
                    <ul class="ta-sp-factors">
                        <li><b>Frecuencia Real:</b> Over ${esc(g.real_freq_str || '0/0')} · Under ${esc(g.real_under_str || '0/0')}</li>
                        <li><b>Media combinada:</b> ${number(g.combined_mean)} goles (gap ${number(g.goal_gap, true)} vs O/U Hoy)</li>
                        ${g.drought_note ? `<li><b>Sequía ofensiva:</b> ${esc(g.drought_note)}</li>` : ''}
                        <li class="ta-sp-note">${esc(g.totals_note || '')}</li>
                    </ul>
                </article>
                <article class="ta-sp-card is-risk">
                    <small>3. RIESGO / ESCENARIO A EVITAR</small>
                    <p>${esc(sp.risk || 'Sin alertas mayores detectadas.')}</p>
                </article>
            </div>
        </section>`;
    }

    function render(partial = false) {
        if (!root?.isConnected) return;
        if (!state.data) {
            root.innerHTML = state.error
                ? `<p class="ta-error">${esc(state.error)} <button type="button" data-ta-retry>Reintentar</button></p>`
                : '<p class="ta-empty"><i class="fa-solid fa-spinner fa-spin me-2"></i>Preparando auditoría causal guardada…</p>';
            return;
        }
        state.targets = {};
        if (partial && !state.error && root.querySelector('#ta-active-lens')) {
            const quickEl = root.querySelector('#ta-quick');
            const lensesEl = root.querySelector('#ta-lenses-wrap');
            const activeEl = root.querySelector('#ta-active-lens');
            const predEl = root.querySelector('#ta-pred-wrap');
            if (quickEl) quickEl.innerHTML = quick();
            if (lensesEl) lensesEl.innerHTML = switcher();
            if (activeEl) activeEl.innerHTML = lensView();
            if (predEl) predEl.innerHTML = structuredPredictionBlock();
            return;
        }
        const sourceText = state.data.refresh_requested
            ? (Object.values(state.data.lenses).some(l => l.live_updated)
                ? 'Consulta en vivo completada'
                : 'Sin cambios remotos; se muestran datos guardados')
            : `Datos guardados · Corte ${state.data.filters.cutoff_date} · Stats bajo demanda (0 scrapes al abrir)`;

        root.innerHTML = `<div class="ta-view">
            ${controls()}
            ${state.error ? `<p class="ta-error" role="alert">${esc(state.error)}</p>` : ''}
            <p class="ta-source">${esc(sourceText)}</p>
            <div id="ta-quick">${quick()}</div>
            <div id="ta-lenses-wrap">${switcher()}</div>
            <div id="ta-active-lens">${lensView()}</div>
            <div id="ta-pred-wrap">${structuredPredictionBlock()}</div>
            ${state.busy ? '<div class="ta-updating" role="status">Recalculando…</div>' : ''}
        </div>`;
    }

    async function load(refresh = false, partial = false) {
        const seq = ++state.seq;
        state.busy = true;
        state.error = '';
        render(partial);
        const q = new URLSearchParams({
            view: 'analyst',
            al_dia: state.alDia ? '1' : '0',
            scope: state.scope,
            same_league: state.sameLeague ? '1' : '0',
            window_6m: state.window6m ? '1' : '0',
            refresh: refresh ? '1' : '0',
            anchor_home_match_id: state.homeAnchor,
            anchor_away_match_id: state.awayAnchor,
        });
        try {
            const response = await fetch(`/api/triangulacion/${encodeURIComponent(state.id)}?${q}`, { cache: 'no-store' });
            const data = await response.json();
            if (!response.ok || data.status !== 'ok') {
                throw new Error(data.error || `HTTP ${response.status}`);
            }
            if (seq !== state.seq) return;
            state.data = data;
            state.homeAnchor = data.lenses?.home?.anchor?.match_id || '';
            state.awayAnchor = data.lenses?.away?.anchor?.match_id || '';
        } catch (e) {
            if (seq === state.seq) state.error = e.message;
        } finally {
            if (seq === state.seq) {
                state.busy = false;
                render(partial);
            }
        }
    }

    function parseStatNum(val) {
        if (val == null) return NaN;
        const m = String(val).match(/-?\d+(?:\.\d+)?/);
        return m ? Number(m[0]) : NaN;
    }

    function findStatRow(rows, kind) {
        const norm = s => String(s?.label || s?.name || s?.stat_name || '').toLowerCase().trim();
        if (kind === 'shots_target') {
            return rows.find(r => {
                const n = norm(r);
                return n.includes('puerta') || n.includes('target') || n.includes('shots on goal');
            });
        }
        if (kind === 'shots_total') {
            return rows.find(r => {
                const n = norm(r);
                return (n.includes('tiro') || n.includes('shot')) && !n.includes('puerta') && !n.includes('target') && !n.includes('on goal');
            });
        }
        if (kind === 'dangerous') {
            return rows.find(r => {
                const n = norm(r);
                return n.includes('peligros') || n.includes('dangerous');
            });
        }
        if (kind === 'attacks') {
            return rows.find(r => {
                const n = norm(r);
                return (n.includes('ataque') || n.includes('attack')) && !n.includes('peligros') && !n.includes('dangerous');
            });
        }
        if (kind === 'red') {
            return rows.find(r => {
                const n = norm(r);
                return r?.is_red_card || n.includes('roja') || n.includes('red card') || n === 'rcard';
            });
        }
        return null;
    }

    const statDefs = [
        ['Tiros totales', '⚽', 'shots_total'],
        ['Tiros a puerta', '🎯', 'shots_target'],
        ['Ataques', '📊', 'attacks'],
        ['Ataques peligrosos', '⚡', 'dangerous'],
        ['Tarjetas rojas', '🟥', 'red'],
    ];

    function verticalStats(data, match) {
        const rows = Array.isArray(data?.stats) ? data.stats : [];
        const hasRedFallback = data?.home_red != null || data?.away_red != null;
        if (!rows.length && !hasRedFallback) {
            return `<article class="ta-vertical-stats">
                <header>STATS <span>GOLES ${esc(match.ou || '—')}</span></header>
                <div class="ta-stats-teams"><b>${esc(match.home_team)}</b><strong>${esc(match.score)}</strong><b>${esc(match.away_team)}</b></div>
                <p>La fuente no tiene estadísticas disponibles para este partido.</p>
            </article>`;
        }

        const values = statDefs.map(([label, icon, kind]) => {
            const row = findStatRow(rows, kind);
            const h = row?.home ?? (kind === 'red' ? (data?.home_red ?? 0) : null);
            const a = row?.away ?? (kind === 'red' ? (data?.away_red ?? 0) : null);
            const hn = parseStatNum(h);
            const an = parseStatNum(a);

            let hCls = 'is-neutral';
            let aCls = 'is-neutral';
            if (kind === 'red') {
                hCls = Number.isFinite(hn) && hn > 0 ? 'is-red-on' : 'is-neutral';
                aCls = Number.isFinite(an) && an > 0 ? 'is-red-on' : 'is-neutral';
            } else if (Number.isFinite(hn) && Number.isFinite(an) && hn !== an) {
                hCls = hn > an ? 'is-better' : 'is-worse';
                aCls = an > hn ? 'is-better' : 'is-worse';
            }

            return `<div class="ta-stat-line ${kind === 'shots_target' ? 'is-targets' : ''}">
                <span class="${hCls}">${esc(h ?? '—')}</span>
                <div><b>${icon}</b><small>${label}</small></div>
                <span class="${aCls}">${esc(a ?? '—')}</span>
            </div>`;
        }).join('');

        return `<article class="ta-vertical-stats">
            <header>STATS <span>GOLES ${esc(data?.ou_line || match.ou || '—')}</span></header>
            <div class="ta-stats-teams"><b>${esc(match.home_team)}</b><strong>${esc(match.score)}</strong><b>${esc(match.away_team)}</b></div>
            ${values}
        </article>`;
    }

    async function fetchSingleMatchStats(match) {
        const cacheKey = match.match_id ? `id:${match.match_id}` : `meta:${match.home_team}|${match.away_team}|${match.date}|${match.score}`;
        if (state.matchStats.has(cacheKey)) return state.matchStats.get(cacheKey);
        const data = await fetchStats({
            matchId: match.match_id,
            homeTeam: match.home_team,
            awayTeam: match.away_team,
            date: match.date,
            score: match.score,
            ah: match.ah,
            ou: match.ou,
        });
        state.matchStats.set(cacheKey, data);
        return data;
    }

    async function toggleStats(key) {
        if (state.open.has(key)) {
            state.open.delete(key);
            render(true);
            return;
        }
        state.open.add(key);
        if (state.pending.has(key) || state.stats.has(key)) {
            render(true);
            return;
        }
        const matches = state.targets[key] || [];
        state.pending.add(key);
        render(true);
        const cards = await Promise.all(matches.map(async match => {
            try {
                const data = await fetchSingleMatchStats(match);
                return verticalStats(data, match);
            } catch (e) {
                return `<p class="ta-error">${esc(e.message)}</p>`;
            }
        }));
        state.stats.set(key, cards.join(''));
        state.pending.delete(key);
        render(true);
    }

    function highlightCommonRival(norm, on) {
        if (!norm || !root) return;
        root.querySelectorAll('.ta-causal-row[data-ta-rival-norm]').forEach(el => {
            if (el.dataset.taRivalNorm === norm) {
                el.classList.toggle('is-common-hover', on);
            }
        });
    }

    function bind() {
        root.addEventListener('click', e => {
            const lens = e.target.closest('[data-ta-lens]');
            if (lens) {
                state.lens = lens.dataset.taLens;
                render();
                return;
            }
            const scope = e.target.closest('[data-ta-scope]');
            if (scope) {
                state.scope = scope.dataset.taScope;
                state.homeAnchor = '';
                state.awayAnchor = '';
                state.open.clear();
                load();
                return;
            }
            const toggle = e.target.closest('[data-ta-toggle]');
            if (toggle) {
                state[toggle.dataset.taToggle] = !state[toggle.dataset.taToggle];
                state.homeAnchor = '';
                state.awayAnchor = '';
                state.open.clear();
                load();
                return;
            }
            if (e.target.closest('[data-ta-refresh]')) {
                load(true);
                return;
            }
            if (e.target.closest('[data-ta-retry]')) {
                load();
                return;
            }
            const triBtn = e.target.closest('[data-ta-triang]');
            if (triBtn) {
                const k = triBtn.dataset.taTriang;
                if (state.openTriang.has(k)) state.openTriang.delete(k);
                else state.openTriang.add(k);
                render(true);
                return;
            }
            const stats = e.target.closest('[data-ta-stats]');
            if (stats) {
                toggleStats(stats.dataset.taStats);
                return;
            }
            const use = e.target.closest('[data-ta-use-anchor]');
            if (use) {
                const side = use.dataset.taUseAnchor;
                state[side + 'Anchor'] = use.dataset.taMatch || '';
                state.lens = side;
                load(false, true);
            }
        });

        root.addEventListener('change', e => {
            if (e.target.matches('[data-ta-anchor]')) {
                const side = e.target.dataset.taAnchor;
                state[side + 'Anchor'] = e.target.value;
                load(false, true);
            }
        });

        root.addEventListener('mouseover', e => {
            const row = e.target.closest('.ta-causal-row[data-ta-rival-norm]');
            if (row && row.dataset.taRivalNorm) {
                highlightCommonRival(row.dataset.taRivalNorm, true);
            }
        });

        root.addEventListener('mouseout', e => {
            const row = e.target.closest('.ta-causal-row[data-ta-rival-norm]');
            if (row && row.dataset.taRivalNorm) {
                highlightCommonRival(row.dataset.taRivalNorm, false);
            }
        });
    }

    function selectAnchor(side, matchId, scope) {
        if (!side || !matchId) return;
        if (scope === 'venue' || scope === 'total') {
            state.scope = scope;
        }
        state[side + 'Anchor'] = String(matchId);
        state.lens = side;
        state.open.clear();
        if (root?.isConnected) {
            load(false, Boolean(state.data));
        }
    }

    window.FichaTriangulation = {
        mount(host, options) {
            if (state.id !== options.matchId) {
                state.id = options.matchId;
                state.data = null;
                state.lens = 'causal';
                state.homeAnchor = '';
                state.awayAnchor = '';
                state.open.clear();
                state.openTriang.clear();
                state.stats.clear();
                state.matchStats.clear();
                state.pending.clear();
            }
            root = host;
            fetchStats = options.fetchStats;
            if (!host.dataset.taBound) {
                host.dataset.taBound = '1';
                bind();
            }
            render();
            if (!state.data && !state.busy) load();
        },
        selectAnchor,
        state,
        translator,
        verticalStats,
        anchorStatsKey,
        renderCausalForTest(data) {
            state.data = data;
            state.lens = 'causal';
            return `${quick()}${causalLensView()}${structuredPredictionBlock()}`;
        },
    };
})();
