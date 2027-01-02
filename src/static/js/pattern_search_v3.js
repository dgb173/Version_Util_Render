/**
 * BÚSQUEDA PATRÓN 3.0 v5 (.pv3-*)
 * Motor ultra-rápido enfocado 100% al FAVORITO:
 * - AH Exacto (±0.25 / Espejo Rol opcional) + Previa del Favorito (AH, ✓/✕, Res)
 * - Tasa de Victorias del Favorito (Temporada + Sede)
 * - No Favorito Últ. 5 en Sede (Res + AH)
 * - Favorito Últ. 5 en Sede (Res ordenado + capa opcional AH)
 * Multi-filtro combinable instantáneo en cliente (< 1 ms) + ampliación a toda la BD (~10 ms).
 */
(function () {
    'use strict';

    const State = {
        active: false,
        bridge: null,
        sourceMatchId: null,
        payload: null,
        visibleCards: [],
        activeFilters: new Set(),
        serverFiltersApplied: [],
        favV5Wins: null,
        dogV5Wins: null,
        serverFavV5Wins: null,
        serverDogV5Wins: null,
        exactAhOnly: true,
        mirrorRole: false,
        includeFavAh: false,
        strictMode: false,
        refreshingIndex: false,
        queryingDb: false,
    };

    function esc(value) {
        return String(value == null ? '' : value)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function fmtAh(val) {
        if (val === null || val === undefined || val === '') return '-';
        const n = Number(val);
        if (!Number.isFinite(n)) return String(val);
        if (Math.abs(n) < 0.01) return '0';
        return String(Number(n.toFixed(2)));
    }

    function fmtSigned(val, suffix = '') {
        if (val === null || val === undefined || Number.isNaN(Number(val))) return '-';
        const n = Number(val);
        const sign = n > 0 ? '+' : '';
        return `${sign}${Number(n.toFixed(2))}${suffix}`;
    }

    function covMark(cov) {
        if (cov === 1 || cov === 'COVER' || cov === true) return '✓';
        if (cov === -1 || cov === 'NO_COVER' || cov === false) return '✕';
        if (cov === 0 || cov === 'PUSH') return '=';
        return '?';
    }

    function wdlEs(w) {
        if (w === 'W') return 'V';
        if (w === 'D') return 'E';
        if (w === 'L') return 'D';
        return '-';
    }

    function isExplorerV3Active() {
        return Boolean(State.active);
    }

    function deactivateExplorerV3() {
        State.active = false;
        State.payload = null;
        State.visibleCards = [];
        State.activeFilters = new Set();
        State.serverFiltersApplied = [];
        State.favV5Wins = null;
        State.dogV5Wins = null;
        State.serverFavV5Wins = null;
        State.serverDogV5Wins = null;
        if (typeof document !== 'undefined' && document.body && document.body.classList) {
            document.body.classList.remove('pv3-explorer-active');
        }
        const ws = document.getElementById('pv3-explorer-workspace');
        if (ws) {
            ws.classList.add('d-none');
            ws.innerHTML = '';
        }
    }

    function getTargetExplorerCard() {
        return State.payload?.target_explorer_card || null;
    }

    function openInNewTab(matchId, btn) {
        const mid = String(matchId || '').trim();
        if (!mid) return;
        const url = `/explorador?patron_v3=1&source_match_id=${encodeURIComponent(mid)}`;
        window.open(url, '_blank');
        if (btn && btn.blur) btn.blur();
    }

    function _itemMatchesFilterSet(item, filterSet) {
        if (!item) return false;
        if (item._isTargetRef) return true;
        const p = item._pv3;
        const sig = p?.sig;
        if (State.favV5Wins !== null) {
            if (!sig || (sig.fn || 0) < 3 || Number(sig.fw5) !== State.favV5Wins) return false;
        }
        if (State.dogV5Wins !== null) {
            if (!sig || (sig.dn || 0) < 3 || Number(sig.dw5) !== State.dogV5Wins) return false;
        }
        if (!filterSet || filterSet.size === 0) return true;
        const flags = p?.flags;
        if (!flags) return false;
        for (const fk of filterSet) {
            if (!flags[fk]) return false;
        }
        return true;
    }

    function matchesActiveExplorerFilter(item) {
        return _itemMatchesFilterSet(item, State.activeFilters);
    }

    function computeVisibleKpis(cards) {
        const list = (Array.isArray(cards) ? cards : []).filter(c => c && !c._isTargetRef && c._pv3);
        const n = list.length;
        if (!n) {
            return {
                n: 0, hw: 0, dr: 0, aw: 0,
                fw: 0, fd: 0, fl: 0,
                fc: 0, dc: 0, fcCnt: 0, dcCnt: 0, fcN: 0,
                ov: 0, un: 0, ovCnt: 0, ouN: 0, avgG: 0,
            };
        }
        let hw = 0, dr = 0, aw = 0;
        let fw = 0, fd = 0, fl = 0;
        let fc = 0, dc = 0, fcN = 0;
        let ov = 0, un = 0, ouN = 0, gSum = 0;
        for (let i = 0; i < n; i++) {
            const p = list[i]._pv3;
            if (p.wdl === '1') hw += 1;
            else if (p.wdl === 'X') dr += 1;
            else if (p.wdl === '2') aw += 1;

            if (p.fw_res === 'W') fw += 1;
            else if (p.fw_res === 'D') fd += 1;
            else if (p.fw_res === 'L') fl += 1;

            if (p.fav_cover === 'COVER' || p.fav_cover === 'HALF_WIN') { fc += 1; fcN += 1; }
            else if (p.fav_cover === 'NO_COVER' || p.fav_cover === 'HALF_LOSS') { dc += 1; fcN += 1; }

            if (p.ou_res === 'OVER') { ov += 1; ouN += 1; }
            else if (p.ou_res === 'UNDER') { un += 1; ouN += 1; }

            gSum += Number((p.hg || 0) + (p.ag || 0));
        }
        const pct = (a, b) => (b ? Number(((a / b) * 100).toFixed(1)) : 0);
        return {
            n,
            hw: pct(hw, n), dr: pct(dr, n), aw: pct(aw, n),
            fw: pct(fw, n), fd: pct(fd, n), fl: pct(fl, n),
            fc: pct(fc, fcN), dc: pct(dc, fcN), fcCnt: fc, dcCnt: dc, fcN,
            ov: pct(ov, ouN), un: pct(un, ouN), ovCnt: ov, ouN,
            avgG: Number((gSum / n).toFixed(2)),
        };
    }

    function _renderStripChips(strip, { showAh = true } = {}) {
        if (!Array.isArray(strip) || !strip.length) {
            return '<span class="pv3-pill">Sin últimos 5 en sede</span>';
        }
        return strip.map((row, idx) => {
            const [score, ahVal, covInt, wdl] = row;
            const wdlCls = wdl === 'W' ? 'is-win' : (wdl === 'L' ? 'is-loss' : 'is-draw');
            const covCls = covInt === 1 ? 'is-cov' : (covInt === -1 ? 'is-fail' : 'is-push');
            const ahPart = showAh
                ? `<span class="pv3-s5-ah ${covCls}">${esc(fmtAh(ahVal))} ${covMark(covInt)}</span>`
                : '';
            return `<span class="pv3-s5-chip ${showAh ? covCls : wdlCls}" title="Partido #${idx + 1} más reciente (${wdlEs(wdl)})">
                <span class="pv3-s5-sc ${wdlCls}">${esc(score)}</span>${ahPart}
            </span>`;
        }).join('');
    }

    function _renderCardAhPrev(sig) {
        const home = sig?.hm || 'Local';
        const away = sig?.aw || 'Visitante';
        const favSide = sig?.fs || 'EVEN';
        const favTeam = favSide === 'AWAY' ? `${away} (Vis)` : (favSide === 'HOME' ? `${home} (Loc)` : `${home} (Ref 0)`);

        const pills = [
            `<span class="pv3-pill pv3-pill--teal">AH ${esc(fmtAh(sig?.ah))} · Fav: ${esc(favTeam)}</span>`,
        ];

        if (sig?.pf_sc || sig?.pf_ah != null) {
            const cls = sig.pf_cv === 1 ? 'pv3-pill--good' : (sig.pf_cv === -1 ? 'pv3-pill--danger' : 'pv3-pill--info');
            const mvTxt = sig.pf_mv != null ? ` · Δ${fmtSigned(sig.pf_mv)}` : '';
            pills.push(`<span class="pv3-pill ${cls}">Prev Fav: ${esc(fmtAh(sig.pf_ah))} AH ${covMark(sig.pf_cv)} · ${esc(sig.pf_sc || '?')} (${wdlEs(sig.pf_w)})${esc(mvTxt)}</span>`);
        } else {
            pills.push('<span class="pv3-pill">Prev Fav: sin dato</span>');
        }

        if (sig?.pd_sc || sig?.pd_ex != null) {
            const dCls = sig.pd_cv === 1 ? 'pv3-pill--good' : (sig.pd_cv === -1 ? 'pv3-pill--danger' : 'pv3-pill--info');
            pills.push(`<span class="pv3-pill ${dCls}">Prev NoFav: ${esc(sig.pd_sc || '?')} (${wdlEs(sig.pd_w)}) AH ${covMark(sig.pd_cv)}</span>`);
        }
        return `<div class="pv3-pill-row">${pills.join('')}</div>`;
    }

    function _renderCardWinRate(sig) {
        const pills = [];
        if (sig?.fw != null) {
            const isTop3 = sig.frk != null && sig.frk <= 3;
            const cls = isTop3 ? 'pv3-pill--gold' : (sig.fw >= 60 ? 'pv3-pill--good' : (sig.fw <= 38 ? 'pv3-pill--danger' : 'pv3-pill--info'));
            const rkTxt = sig.frk != null ? ` · ${sig.frk}º` : '';
            const recTxt = sig.frec ? ` · ${sig.frec}` : '';
            pills.push(`<span class="pv3-pill ${cls}">Fav ${sig.fw}% V${esc(rkTxt)}${esc(recTxt)}</span>`);
        } else {
            pills.push('<span class="pv3-pill">Fav %V: sin dato</span>');
        }

        if (sig?.fvw != null) {
            const vRec = sig.fvrec ? ` · ${sig.fvrec}` : '';
            pills.push(`<span class="pv3-pill pv3-pill--teal">En sede: ${sig.fvw}% V${esc(vRec)}</span>`);
        }
        if (sig?.funb != null) {
            pills.push(`<span class="pv3-pill">Invicto: ${sig.funb}%</span>`);
        }
        if (sig?.dw != null) {
            const dRk = sig.drk != null ? ` (${sig.drk}º)` : '';
            pills.push(`<span class="pv3-pill pv3-pill--warn">NoFav ${sig.dw}% V${esc(dRk)}</span>`);
        }
        if (sig?.wgap != null) {
            const gCls = sig.wgap >= 25 ? 'pv3-pill--good' : (sig.wgap <= 5 ? 'pv3-pill--danger' : 'pv3-pill--info');
            pills.push(`<span class="pv3-pill ${gCls}">Brecha: ${esc(fmtSigned(sig.wgap, '% V'))}</span>`);
        }
        return `<div class="pv3-pill-row">${pills.join('')}</div>`;
    }

    function _renderCardDog5(sig) {
        const venueLbl = sig?.fs === 'AWAY' ? 'Casa' : 'Fuera';
        const stripHtml = `<div class="pv3-s5-strip">${_renderStripChips(sig?.dst, { showAh: true })}</div>`;
        const meta = [];
        if (sig?.dn > 0) {
            meta.push(`<span class="pv3-pill">${venueLbl}: V${sig.dw5}-E${sig.dd5}-D${sig.dl5}</span>`);
            if (sig.dvfn > 0) {
                const vfCls = (sig.dvfcp != null && sig.dvfcp <= 25) ? 'pv3-pill--danger' : (sig.dvfcp >= 65 ? 'pv3-pill--good' : 'pv3-pill--warn');
                const l2Txt = sig.dvfl2 > 0 ? ` · ${sig.dvfl2} derr.≥2g` : '';
                meta.push(`<span class="pv3-pill ${vfCls}">Ante Favs: ${sig.dvfc}/${sig.dvfn} AH${esc(l2Txt)}</span>`);
            }
            if (sig.dcn > 0) {
                meta.push(`<span class="pv3-pill">Cubre ${sig.dcov}/${sig.dcn} (${Math.round(sig.dcp || 0)}%)</span>`);
            }
            if (sig.dtn > 0) {
                meta.push(`<span class="pv3-pill">Hoy ${sig.dtod}/${sig.dtn}</span>`);
            }
            if (sig.dsmn > 0) {
                meta.push(`<span class="pv3-pill pv3-pill--info">Mismo AH: ${sig.dsmc}/${sig.dsmn}</span>`);
            }
            if (sig.dgf != null && sig.dga != null) {
                meta.push(`<span class="pv3-pill">GF ${sig.dgf} · GC ${sig.dga}</span>`);
            }
        }
        return `${stripHtml}<div class="pv3-pill-row mt-1">${meta.join('')}</div>`;
    }

    function _renderCardFav5(sig) {
        const venueLbl = sig?.fs === 'AWAY' ? 'Fuera' : 'Casa';
        const stripHtml = `<div class="pv3-s5-strip">${_renderStripChips(sig?.fst, { showAh: State.includeFavAh })}</div>`;
        const meta = [];
        if (sig?.fn > 0) {
            meta.push(`<span class="pv3-pill">${venueLbl}: V${sig.fw5}-E${sig.fd5}-D${sig.fl5}</span>`);
            const l3Cls = sig.fl3w === 0 ? 'pv3-pill--danger' : (sig.fl3w >= 2 ? 'pv3-pill--good' : 'pv3-pill--warn');
            const slTxt = sig.fl3s >= 2 ? ` · ${sig.fl3s} sin marcar` : ` · ${sig.fl3g} GF`;
            meta.push(`<span class="pv3-pill ${l3Cls}">Últ.3: ${sig.fl3w}V${esc(slTxt)}</span>`);
            if (sig.fnws >= 2) {
                meta.push(`<span class="pv3-pill pv3-pill--danger">${sig.fnws} sin ganar</span>`);
            } else if (sig.fws >= 2) {
                meta.push(`<span class="pv3-pill pv3-pill--good">${sig.fws}V seguidas</span>`);
            }
            if (sig.ftn > 0) {
                const hCls = (sig.ftp != null && sig.ftp >= 60) ? 'pv3-pill--good' : (sig.ftp <= 25 ? 'pv3-pill--danger' : 'pv3-pill--info');
                meta.push(`<span class="pv3-pill ${hCls}">Hoy ${sig.ftod}/${sig.ftn} (${Math.round(sig.ftp || 0)}%)</span>`);
            }
            meta.push(`<span class="pv3-pill">Gana ≥2g: ${sig.fw2}/${sig.fn}</span>`);
            if (State.includeFavAh && sig.fcn5 > 0) {
                meta.push(`<span class="pv3-pill pv3-pill--teal">AH5: ${sig.fcov5}/${sig.fcn5} (${Math.round(sig.fcp5 || 0)}%)</span>`);
            }
            if (State.includeFavAh && sig.fsmn > 0) {
                meta.push(`<span class="pv3-pill pv3-pill--info">Mismo AH: ${sig.fsmc}/${sig.fsmn}</span>`);
            }
        }
        return `${stripHtml}<div class="pv3-pill-row mt-1">${meta.join('')}</div>`;
    }

    function _renderCardCruces(sig) {
        const pills = [];
        if ((sig?.r3_n || 0) >= 1) {
            const edgeLbl = sig.r3_edge === 'FAV' ? 'Fav mejor' : (sig.r3_edge === 'DOG' ? 'NoFav mejor' : 'Parejo');
            const edgeCls = sig.r3_edge === 'FAV' ? 'pv3-pill--good' : (sig.r3_edge === 'DOG' ? 'pv3-pill--danger' : 'pv3-pill--info');
            const fcpTxt = sig.r3_fcp != null ? ` · Fav AH ${Math.round(sig.r3_fcp)}%` : '';
            const exgTxt = sig.r3_exg != null ? ` · Δ${fmtSigned(sig.r3_exg)}` : '';
            pills.push(`<span class="pv3-pill ${edgeCls}">R3 (${sig.r3_n} com.): ${edgeLbl} (${sig.r3_fb}-${sig.r3_eq}-${sig.r3_db})${esc(fcpTxt)}${esc(exgTxt)}</span>`);
        } else {
            pills.push('<span class="pv3-pill">R3: sin rivales comunes recientes</span>');
        }

        if (sig?.c3_st) {
            const c3Cls = sig.c3_st === 'MEJORA' ? 'pv3-pill--good' : (sig.c3_st === 'EMPEORA' ? 'pv3-pill--danger' : 'pv3-pill--warn');
            const tpTxt = sig.c3_tp ? ` ${sig.c3_tp}` : '';
            const ahTxt = sig.c3_ah != null ? ` · ${fmtAh(sig.c3_ah)}${sig.c3_cov != null ? covMark(sig.c3_cov) : ''}` : '';
            const scTxt = sig.c3_sc ? ` (${sig.c3_sc})` : '';
            pills.push(`<span class="pv3-pill ${c3Cls}">Col3: ${esc(sig.c3_st)}${esc(tpTxt)}${esc(ahTxt)}${esc(scTxt)}</span>`);
        } else {
            pills.push('<span class="pv3-pill">Col3: sin dato</span>');
        }

        if (sig?.if_cv != null) {
            const ifCls = sig.if_cv === 1 ? 'pv3-pill--good' : (sig.if_cv === -1 ? 'pv3-pill--danger' : 'pv3-pill--info');
            pills.push(`<span class="pv3-pill ${ifCls}">Ind Fav: ${esc(fmtAh(sig.if_ex))} ${covMark(sig.if_cv)} (${esc(sig.if_sc || '?')})</span>`);
        }
        if (sig?.id_cv != null) {
            const idCls = sig.id_cv === 1 ? 'pv3-pill--warn' : (sig.id_cv === -1 ? 'pv3-pill--good' : 'pv3-pill--info');
            pills.push(`<span class="pv3-pill ${idCls}">Ind NoFav: ${esc(fmtAh(sig.id_ex))} ${covMark(sig.id_cv)} (${esc(sig.id_sc || '?')})</span>`);
        }

        if ((sig?.fs_cn || 0) >= 1) {
            const fSimCls = sig.fs_cp >= 60 ? 'pv3-pill--good' : (sig.fs_cp <= 35 ? 'pv3-pill--danger' : 'pv3-pill--teal');
            pills.push(`<span class="pv3-pill ${fSimCls}">Fav AH Sim (±0.25): ${sig.fs_cov}/${sig.fs_cn} ✓ (${Math.round(sig.fs_cp || 0)}% · ${sig.fs_w}V)</span>`);
        }
        if ((sig?.ds_cn || 0) >= 1) {
            const dSimCls = sig.ds_cp <= 35 ? 'pv3-pill--good' : (sig.ds_cp >= 60 ? 'pv3-pill--danger' : 'pv3-pill--warn');
            pills.push(`<span class="pv3-pill ${dSimCls}">NoFav AH Sim: ${sig.ds_cov}/${sig.ds_cn} ✓ (${Math.round(sig.ds_cp || 0)}% · ${sig.ds_l}D)</span>`);
        }
        if (sig?.sim_gap != null) {
            pills.push(`<span class="pv3-pill pv3-pill--info">Brecha Sim: ${esc(fmtSigned(sig.sim_gap, '%'))}</span>`);
        }

        let topHtml = '';
        if (Array.isArray(sig?.r3_top) && sig.r3_top.length) {
            const items = sig.r3_top.map(([riv, fa, fc, da, dc, w]) => {
                const sym = w === 'F' ? '▲' : (w === 'D' ? '▼' : '•');
                return `${esc(riv)}: ${esc(fmtAh(fa))}${covMark(fc)}|${esc(fmtAh(da))}${covMark(dc)} ${sym}`;
            });
            topHtml = `<div class="pv3-r3-samples">${items.join(' &nbsp;·&nbsp; ')}</div>`;
        }

        return `<div class="pv3-pill-row">${pills.join('')}</div>${topHtml}`;
    }

    function _buildFilterDefs(allCards, sig, poolFilterCounts) {
        const list = (Array.isArray(allCards) ? allCards : []).filter(c => c && !c._isTargetRef && c._pv3);
        const defs = [
            { key: 'ULTRA_CLON', label: '🎯 Ultra-Clon' },
        ];

        if ((sig?.r3_n || 0) >= 1 && sig?.r3_edge && sig.r3_edge !== 'NONE') {
            const edgeTxt = sig.r3_edge === 'FAV' ? 'Fav' : (sig.r3_edge === 'DOG' ? 'NoFav' : 'Par');
            defs.push({ key: 'R3_EDGE', label: `Riv. Comunes = (${edgeTxt})` });
        }
        if (sig?.c3_st) {
            defs.push({ key: 'COL3_MATCH', label: `Col3 = (${sig.c3_st})` });
        }
        if (sig?.if_cv != null) {
            defs.push({ key: 'IND_FAV', label: `Ind. Fav ${covMark(sig.if_cv)} =` });
        }
        if ((sig?.fs_cn || 0) >= 1 && sig?.fs_cp != null) {
            defs.push({ key: 'SIM_AH_FAV', label: `Fav AH Sim. ~${Math.round(sig.fs_cp)}%` });
        }
        if ((sig?.ds_cn || 0) >= 1 && sig?.ds_cp != null) {
            defs.push({ key: 'SIM_AH_DOG', label: `NoFav AH Sim. ~${Math.round(sig.ds_cp)}%` });
        }

        if ((sig?.fn || 0) >= 3) {
            defs.push(
                { key: 'FAV_V5_WINS', label: `Fav 5p: ${sig.fw5}V =` },
                { key: 'FAV_V5_WINS_NEAR', label: `Fav 5p: ${sig.fw5}±1V` }
            );
        }
        if ((sig?.dn || 0) >= 3) {
            defs.push({ key: 'DOG_V5_WINS', label: `NoFav 5p: ${sig.dw5}V =` });
        }
        if ((sig?.fsmn || 0) >= 1 || (sig?.fs_smn || 0) >= 1) {
            const useV = (sig?.fsmn || 0) >= 1;
            const c = useV ? sig.fsmc : sig.fs_smc;
            const n = useV ? sig.fsmn : sig.fs_smn;
            defs.push({ key: 'SAME_AH_FAV', label: `Fav Mismo AH (${c}/${n}) =` });
        }
        if ((sig?.dsmn || 0) >= 1 || (sig?.ds_smn || 0) >= 1) {
            const useV = (sig?.dsmn || 0) >= 1;
            const c = useV ? sig.dsmc : sig.ds_smc;
            const n = useV ? sig.dsmn : sig.ds_smn;
            defs.push({ key: 'SAME_AH_DOG', label: `NoFav Mismo AH (${c}/${n}) =` });
        }
        if (sig?.pf_mv != null) {
            const jLbl = sig.pf_mv >= 0.25 ? 'Salto AH ↑' : (sig.pf_mv <= -0.25 ? 'Salto AH ↓' : 'Salto AH =');
            defs.push({ key: 'AH_JUMP_DIR', label: jLbl });
        }
        if (sig?.ou != null) {
            defs.push({ key: 'OU_SAME', label: `Mismo O/U (${fmtAh(sig.ou)})` });
        }
        if ((sig?.fn || 0) >= 3) {
            defs.push({ key: 'FAV_WIN2_5', label: sig.fw2 >= 2 ? 'Fav Gana ≥2g (≥2/5)' : 'Fav Pocas Goleadas (≤1/5)' });
        }
        if ((sig?.dn || 0) >= 3) {
            defs.push({ key: 'DOG_LOSS2_5', label: sig.dl2 >= 2 ? 'NoFav Cae ≥2g (≥2/5)' : `NoFav Cae ≥2g (${sig.dl2}/5)` });
        }
        if (sig?.fw != null) {
            defs.push(
                { key: 'FAV_WIN_10', label: `Fav %V ±10% (${Math.round(sig.fw)}%)` },
                { key: 'FAV_WIN_15', label: 'Fav %V ±15%' }
            );
        }
        if (sig?.pf_cv != null) {
            defs.push({ key: 'PREV_FAV_COV', label: `Prev Fav AH ${covMark(sig.pf_cv)} =` });
        }
        if (sig?.pf_ex != null) {
            defs.push(
                { key: 'PREV_FAV_STEP25', label: 'Prev Fav AH ≤ ±0.25' },
                { key: 'PREV_FAV_STEP50', label: 'Prev Fav AH ≤ ±0.50' }
            );
        }
        if (sig?.pf_w) {
            defs.push({ key: 'PREV_FAV_WDL', label: `Prev Fav ${wdlEs(sig.pf_w)} =` });
        }
        if ((sig?.dvfn || 0) >= 1 && sig?.dvfcp != null) {
            const lbl = sig.dvfcp <= 25 ? 'NoFav falla ante Favs =' : (sig.dvfcp >= 65 ? 'NoFav resiste ante Favs =' : 'NoFav ante Favs =');
            defs.push({ key: 'DOG_VS_FAV', label: lbl });
        }
        if (sig?.dlast) {
            defs.push({ key: 'DOG_LAST_MATCH', label: `NoFav Últ. ${wdlEs(sig.dlast)}${covMark(sig.dlcv)} =` });
        }
        if (sig?.dcp != null) {
            defs.push({ key: 'DOG_COV_BAND', label: `NoFav AH5 ~${Math.round(sig.dcp)}%` });
        }
        if ((sig?.fn || 0) >= 3 && sig?.fl3p != null) {
            const lbl = sig.fl3p <= 34 ? 'Fav Últ.3 Frío =' : (sig.fl3p >= 66 ? 'Fav Últ.3 Racha =' : 'Fav Últ.3 =');
            defs.push({ key: 'FAV_L3_FORM', label: lbl });
        }
        if (sig?.ftp != null) {
            defs.push({ key: 'FAV_TODAY_BAND', label: `Fav Hoy ${sig.ftod}/${sig.ftn} =` });
        }
        if ((sig?.fn || 0) >= 3) {
            const lbl = sig.fl3s >= 2 ? 'Fav Sequía Gol =' : (sig.fl3s === 0 ? 'Fav Marca Siempre =' : 'Fav Gol/Sequía =');
            defs.push({ key: 'FAV_SCORELESS', label: lbl });
        }
        if (sig?.fcp5 != null) {
            defs.push({ key: 'FAV_AH5_BAND', label: `Fav AH5 ~${Math.round(sig.fcp5)}%` });
        }
        defs.push({ key: 'SIM75', label: 'Sim ≥ 75%' });

        return defs.map(d => {
            let count = 0;
            for (let i = 0; i < list.length; i++) {
                if (list[i]._pv3?.flags?.[d.key]) count += 1;
            }
            const poolCnt = poolFilterCounts && typeof poolFilterCounts[d.key] === 'number'
                ? poolFilterCounts[d.key]
                : null;
            return { ...d, count, poolCnt };
        });
    }

    function renderExplorerWorkspace() {
        const ws = document.getElementById('pv3-explorer-workspace');
        if (!ws || !State.active || !State.payload) return;

        const data = State.payload;
        const sig = data.target_signature || {};
        const allCards = Array.isArray(data.explorer_results) ? data.explorer_results : [];
        const visible = Array.isArray(State.visibleCards) ? State.visibleCards : allCards;
        const kpis = computeVisibleKpis(visible);
        const filters = _buildFilterDefs(allCards, sig, data.pool_filter_counts);
        const activeCount = State.activeFilters.size;
        const hasManualWins = State.favV5Wins !== null || State.dogV5Wins !== null;
        const totalManualActive = activeCount + (State.favV5Wins !== null ? 1 : 0) + (State.dogV5Wins !== null ? 1 : 0);
        const activeList = Array.from(State.activeFilters).sort();
        const serverList = Array.isArray(State.serverFiltersApplied) ? [...State.serverFiltersApplied].sort() : [];
        const serverMatchesActive = (
            activeList.length === serverList.length
            && activeList.every((k, i) => k === serverList[i])
            && State.favV5Wins === State.serverFavV5Wins
            && State.dogV5Wins === State.serverDogV5Wins
        );
        const hasServerApplied = serverList.length > 0 || State.serverFavV5Wins !== null || State.serverDogV5Wins !== null;
        const favSideTxt = sig.fs === 'AWAY' ? 'Vis' : (sig.fs === 'HOME' ? 'Loc' : 'Ref');
        const favTeamName = sig.fs === 'AWAY' ? (sig.aw || 'Visitante') : (sig.hm || 'Local');

        ws.classList.remove('d-none');
        ws.innerHTML = `
            <div class="pv3-ws">
                <div class="pv3-ws-head">
                    <div>
                        <div class="pv3-ws-title">
                            <i class="fa-solid fa-bolt text-warning"></i>
                            <span>Patrón 3.0 · Favorito 5x5</span>
                            <span class="badge bg-warning text-dark">AH ${esc(fmtAh(sig.ah))} · Fav ${esc(favTeamName)} (${favSideTxt})</span>
                            ${sig.fw != null ? `<span class="badge bg-light text-dark">${sig.fw}% V</span>` : ''}
                        </div>
                        <div class="pv3-ws-sub">
                            <strong>${esc(sig.hm || 'Local')}</strong> vs <strong>${esc(sig.aw || 'Visitante')}</strong>
                            · ${esc(sig.lg || '')}
                            · Índice ${Number(data.index_count || 0).toLocaleString('es-ES')}
                            · Pool AH: <strong>${Number(data.matched_pool_size ?? data.pool_size ?? 0).toLocaleString('es-ES')}</strong>
                            · Respuesta: <strong>${esc(data.elapsed_ms)} ms</strong>
                        </div>
                    </div>
                    <div class="pv3-ws-actions">
                        <button type="button" class="btn btn-sm ${State.strictMode ? 'btn-danger text-white' : 'btn-outline-light'} fw-bold" id="pv3-ws-strict-toggle" title="Acotar al máximo: exige coincidencia simultánea en %V, escalón previo, rivales comunes y AH similares ganados">
                            ${State.strictMode ? '🎯 Acotado MAX ON' : '🎯 Acotar MAX'}
                        </button>
                        <button type="button" class="btn btn-sm ${State.exactAhOnly ? 'btn-warning text-dark' : 'btn-outline-light'} fw-bold" id="pv3-ws-exact-toggle" title="Solo AH exacto o ampliar a ±0.25 del mismo bando favorito">
                            ${State.exactAhOnly ? '✓ AH Exacto' : 'AH ±0.25'}
                        </button>
                        <button type="button" class="btn btn-sm ${State.mirrorRole ? 'btn-warning text-dark' : 'btn-outline-light'} fw-bold" id="pv3-ws-mirror-toggle" title="Incluir también el signo contrario del mismo hándicap normalizado al Favorito">
                            ${State.mirrorRole ? '⇄ Espejo Rol ON' : 'Misma Sede'}
                        </button>
                        <button type="button" class="btn btn-sm ${State.includeFavAh ? 'btn-warning text-dark' : 'btn-outline-light'} fw-bold" id="pv3-ws-favah-toggle" title="Sumar también la columna AH de los 5 del Favorito al scoring">
                            ${State.includeFavAh ? '✓ Fav: Res + AH' : 'Fav: Solo Res'}
                        </button>
                        <button type="button" class="btn btn-sm btn-outline-light fw-bold" id="pv3-ws-refresh-idx" ${State.refreshingIndex ? 'disabled' : ''} title="Actualizar índice v6 con los últimos partidos terminados">
                            <i class="fa-solid fa-rotate${State.refreshingIndex ? ' fa-spin' : ''} me-1"></i>Índice
                        </button>
                        <button type="button" class="btn btn-sm btn-light fw-bold text-dark" id="pv3-ws-exit">
                            <i class="fa-solid fa-compass me-1"></i>Normal
                        </button>
                    </div>
                </div>
                <div class="pv3-ws-body">
                    <div class="pv3-target-grid">
                        <div class="pv3-target-card">
                            <div class="pv3-target-card-title">
                                <i class="fa-solid fa-bullseye"></i>
                                <span>1. Hándicap + Previa Favorito (20%)</span>
                            </div>
                            ${_renderCardAhPrev(sig)}
                        </div>
                        <div class="pv3-target-card">
                            <div class="pv3-target-card-title">
                                <i class="fa-solid fa-trophy"></i>
                                <span>2. Tasa de Victorias Favorito (20%)</span>
                            </div>
                            ${_renderCardWinRate(sig)}
                        </div>
                        <div class="pv3-target-card">
                            <div class="pv3-target-card-title">
                                <i class="fa-solid fa-shield-halved"></i>
                                <span>3. No Favorito · Últ. 5 Sede · Res + AH (18%)</span>
                            </div>
                            ${_renderCardDog5(sig)}
                        </div>
                        <div class="pv3-target-card">
                            <div class="pv3-target-card-title">
                                <i class="fa-solid fa-fire"></i>
                                <span>4. Favorito · Últ. 5 Sede · ${State.includeFavAh ? 'Res + AH' : 'Res'} (18%)</span>
                            </div>
                            ${_renderCardFav5(sig)}
                        </div>
                        <div class="pv3-target-card">
                            <div class="pv3-target-card-title">
                                <i class="fa-solid fa-diagram-project"></i>
                                <span>5. Rivales Comunes + Col3 + AH Sim. Ganados (24%)</span>
                            </div>
                            ${_renderCardCruces(sig)}
                        </div>
                    </div>

                    <div class="pv3-kpi-strip">
                        <div class="pv3-kpi-box">
                            <div class="pv3-kpi-label">Muestra Visible</div>
                            <div class="pv3-kpi-val">${kpis.n}</div>
                            <div class="pv3-kpi-sub">de ${allCards.length} top · pool ${Number(data.matched_pool_size ?? data.pool_size ?? 0)}</div>
                        </div>
                        <div class="pv3-kpi-box">
                            <div class="pv3-kpi-label">Cubre Favorito (AH)</div>
                            <div class="pv3-kpi-val ${kpis.fc >= 60 ? 'text-success' : (kpis.dc >= 60 ? 'text-danger' : '')}">${kpis.fc}% (${kpis.fcCnt}/${kpis.fcN})</div>
                            <div class="pv3-kpi-sub">No Fav: ${kpis.dc}% (${kpis.dcCnt}/${kpis.fcN})</div>
                        </div>
                        <div class="pv3-kpi-box">
                            <div class="pv3-kpi-label">Gana Fav / Emp / NoFav</div>
                            <div class="pv3-kpi-val ${kpis.fw >= 65 ? 'text-success' : ''}">${kpis.fw}% · ${kpis.fd}% · ${kpis.fl}%</div>
                            <div class="pv3-kpi-sub">1:${kpis.hw}% · X:${kpis.dr}% · 2:${kpis.aw}%</div>
                        </div>
                        <div class="pv3-kpi-box">
                            <div class="pv3-kpi-label">Over / Under</div>
                            <div class="pv3-kpi-val ${kpis.ov >= 60 ? 'text-success' : (kpis.un >= 60 ? 'text-primary' : '')}">${kpis.ov}% Over</div>
                            <div class="pv3-kpi-sub">${kpis.un}% Under (${kpis.ovCnt}/${kpis.ouN})</div>
                        </div>
                        <div class="pv3-kpi-box">
                            <div class="pv3-kpi-label">Promedio Goles</div>
                            <div class="pv3-kpi-val">${kpis.avgG}</div>
                            <div class="pv3-kpi-sub">goles / partido</div>
                        </div>
                    </div>

                    <div class="pv3-filter-bar">
                        <span class="small fw-bold text-muted me-1"><i class="fa-solid fa-filter me-1"></i>Multi-filtro instantáneo:</span>
                        <button type="button" class="pv3-filter-btn ${totalManualActive === 0 && !hasServerApplied ? 'is-active' : ''}" id="pv3-filter-clear">
                            Todos (${allCards.length})
                        </button>
                        <select id="pv3-sel-fav-v5" class="pv3-mini-select ${State.favV5Wins !== null ? 'is-active' : ''}" title="Filtrar por victorias exactas del Favorito en sus últimos 5 en sede">
                            <option value="">Fav 5p V: Todas</option>
                            ${[0, 1, 2, 3, 4, 5].map(v => `<option value="${v}" ${State.favV5Wins === v ? 'selected' : ''}>Fav 5p: ${v}V</option>`).join('')}
                        </select>
                        <select id="pv3-sel-dog-v5" class="pv3-mini-select ${State.dogV5Wins !== null ? 'is-active' : ''}" title="Filtrar por victorias exactas del No Favorito en sus últimos 5 en sede">
                            <option value="">NoFav 5p V: Todas</option>
                            ${[0, 1, 2, 3, 4, 5].map(v => `<option value="${v}" ${State.dogV5Wins === v ? 'selected' : ''}>NoFav 5p: ${v}V</option>`).join('')}
                        </select>
                        ${filters.map(f => {
                            const isOn = State.activeFilters.has(f.key);
                            const titleTxt = f.poolCnt != null ? `${f.count} en top cargado · ${f.poolCnt} en todo el pool AH de la BD` : '';
                            return `<button type="button" class="pv3-filter-btn ${isOn ? 'is-active' : ''}" data-pv3-filter="${esc(f.key)}" title="${esc(titleTxt)}">
                                ${esc(f.label)} <span class="opacity-75">(${f.count})</span>
                            </button>`;
                        }).join('')}
                        ${(totalManualActive > 0) ? (serverMatchesActive
                            ? `<span class="pv3-pill pv3-pill--teal"><i class="fa-solid fa-check me-1"></i>Aplicado en toda la BD (${Number(data.matched_pool_size ?? allCards.length)})</span>`
                            : `<button type="button" class="pv3-filter-btn pv3-filter-btn--db" id="pv3-filter-apply-db" ${State.queryingDb ? 'disabled' : ''} title="Escanea todo el índice SQLite en RAM (~10 ms) para traer hasta 120 clones que cumplan exactamente estos ${totalManualActive} filtros">
                                <i class="fa-solid fa-database me-1"></i>${State.queryingDb ? 'Buscando...' : `Buscar estos ${totalManualActive} en toda la BD`}
                            </button>`
                        ) : ''}
                    </div>
                </div>
            </div>
        `;

        ws.querySelector('#pv3-filter-clear')?.addEventListener('click', () => {
            State.activeFilters.clear();
            State.favV5Wins = null;
            State.dogV5Wins = null;
            if (hasServerApplied) {
                State.serverFiltersApplied = [];
                State.serverFavV5Wins = null;
                State.serverDogV5Wins = null;
                initExplorerPatternV3Page(State.sourceMatchId, State.bridge, _currentOpts([], true, null, null));
            } else if (State.bridge && typeof State.bridge.applyFilters === 'function') {
                State.bridge.applyFilters();
            } else {
                renderExplorerWorkspace();
            }
        });

        const handleWinsSelect = (which, rawVal) => {
            const parsed = rawVal === '' ? null : Number(rawVal);
            const nextVal = (parsed !== null && Number.isInteger(parsed) && parsed >= 0 && parsed <= 5) ? parsed : null;
            if (which === 'fav') State.favV5Wins = nextVal;
            else State.dogV5Wins = nextVal;

            const prevSrv = which === 'fav' ? State.serverFavV5Wins : State.serverDogV5Wins;
            if (prevSrv !== null && nextVal !== prevSrv) {
                if (which === 'fav') State.serverFavV5Wins = nextVal;
                else State.serverDogV5Wins = nextVal;
                initExplorerPatternV3Page(
                    State.sourceMatchId,
                    State.bridge,
                    _currentOpts(State.serverFiltersApplied, true, State.favV5Wins, State.dogV5Wins)
                );
                return;
            }
            if (State.bridge && typeof State.bridge.applyFilters === 'function') {
                State.bridge.applyFilters();
            } else {
                renderExplorerWorkspace();
            }
        };
        ws.querySelector('#pv3-sel-fav-v5')?.addEventListener('change', (e) => handleWinsSelect('fav', e.target.value));
        ws.querySelector('#pv3-sel-dog-v5')?.addEventListener('change', (e) => handleWinsSelect('dog', e.target.value));

        ws.querySelectorAll('[data-pv3-filter]').forEach(btn => {
            btn.addEventListener('click', () => {
                const key = btn.getAttribute('data-pv3-filter');
                if (!key) return;
                const wasOn = State.activeFilters.has(key);
                if (wasOn) {
                    State.activeFilters.delete(key);
                } else {
                    State.activeFilters.add(key);
                }
                // Si desmarcamos un filtro que venía aplicado desde servidor, recargamos en ~10 ms sin ese filtro
                if (wasOn && Array.isArray(State.serverFiltersApplied) && State.serverFiltersApplied.includes(key)) {
                    const nextServer = Array.from(State.activeFilters);
                    State.serverFiltersApplied = nextServer;
                    initExplorerPatternV3Page(State.sourceMatchId, State.bridge, _currentOpts(nextServer));
                    return;
                }
                if (State.bridge && typeof State.bridge.applyFilters === 'function') {
                    State.bridge.applyFilters();
                } else {
                    renderExplorerWorkspace();
                }
            });
        });

        ws.querySelector('#pv3-filter-apply-db')?.addEventListener('click', () => {
            if (State.queryingDb) return;
            const list = Array.from(State.activeFilters);
            State.serverFiltersApplied = list;
            State.serverFavV5Wins = State.favV5Wins;
            State.serverDogV5Wins = State.dogV5Wins;
            initExplorerPatternV3Page(
                State.sourceMatchId,
                State.bridge,
                _currentOpts(list, true, State.favV5Wins, State.dogV5Wins)
            );
        });

        ws.querySelector('#pv3-ws-exit')?.addEventListener('click', () => {
            if (State.bridge && typeof State.bridge.clearToNormalSearch === 'function') {
                State.bridge.clearToNormalSearch();
            } else {
                deactivateExplorerV3();
            }
        });

        ws.querySelector('#pv3-ws-strict-toggle')?.addEventListener('click', () => {
            State.strictMode = !State.strictMode;
            initExplorerPatternV3Page(State.sourceMatchId, State.bridge, _currentOpts(State.serverFiltersApplied));
        });

        ws.querySelector('#pv3-ws-exact-toggle')?.addEventListener('click', () => {
            State.exactAhOnly = !State.exactAhOnly;
            initExplorerPatternV3Page(State.sourceMatchId, State.bridge, _currentOpts(State.serverFiltersApplied));
        });

        ws.querySelector('#pv3-ws-mirror-toggle')?.addEventListener('click', () => {
            State.mirrorRole = !State.mirrorRole;
            initExplorerPatternV3Page(State.sourceMatchId, State.bridge, _currentOpts(State.serverFiltersApplied));
        });

        ws.querySelector('#pv3-ws-favah-toggle')?.addEventListener('click', () => {
            State.includeFavAh = !State.includeFavAh;
            initExplorerPatternV3Page(State.sourceMatchId, State.bridge, _currentOpts(State.serverFiltersApplied));
        });

        ws.querySelector('#pv3-ws-refresh-idx')?.addEventListener('click', async () => {
            if (State.refreshingIndex) return;
            State.refreshingIndex = true;
            renderExplorerWorkspace();
            try {
                await fetch('/api/pattern_search_v3/refresh_index', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ full: false }),
                });
            } finally {
                State.refreshingIndex = false;
                initExplorerPatternV3Page(State.sourceMatchId, State.bridge, _currentOpts(State.serverFiltersApplied));
            }
        });
    }

    function _currentOpts(
        serverFilters = [],
        preserveClient = true,
        favWins = State.serverFavV5Wins,
        dogWins = State.serverDogV5Wins
    ) {
        return {
            exactAhOnly: State.exactAhOnly,
            mirrorRole: State.mirrorRole,
            includeFavAh: State.includeFavAh,
            strictMode: State.strictMode,
            activeFilters: Array.isArray(serverFilters) ? serverFilters : [],
            favV5Wins: favWins,
            dogV5Wins: dogWins,
            preserveClientFilters: Boolean(preserveClient),
        };
    }

    function syncExplorerV3Stats(visibleCards) {
        if (!isExplorerV3Active()) return;
        State.visibleCards = Array.isArray(visibleCards) ? visibleCards : [];
        renderExplorerWorkspace();
    }

    async function initExplorerPatternV3Page(sourceMatchId, bridge, options = {}) {
        const mid = String(sourceMatchId || '').trim();
        if (!mid || !bridge) return;

        const preserveFilters = Boolean(options.preserveClientFilters);
        const serverFilters = Array.isArray(options.activeFilters) ? options.activeFilters : [];
        const srvFavWins = options.favV5Wins !== undefined ? options.favV5Wins : State.serverFavV5Wins;
        const srvDogWins = options.dogV5Wins !== undefined ? options.dogV5Wins : State.serverDogV5Wins;

        State.active = true;
        State.bridge = bridge;
        State.sourceMatchId = mid;
        State.exactAhOnly = Boolean(options.exactAhOnly ?? State.exactAhOnly);
        State.mirrorRole = Boolean(options.mirrorRole ?? State.mirrorRole);
        State.includeFavAh = Boolean(options.includeFavAh ?? State.includeFavAh);
        State.strictMode = Boolean(options.strictMode ?? State.strictMode);
        State.serverFiltersApplied = serverFilters;
        State.serverFavV5Wins = srvFavWins ?? null;
        State.serverDogV5Wins = srvDogWins ?? null;
        if (!preserveFilters) {
            State.activeFilters = new Set(serverFilters);
            State.favV5Wins = State.serverFavV5Wins;
            State.dogV5Wins = State.serverDogV5Wins;
        }
        State.queryingDb = true;

        if (typeof document !== 'undefined' && document.body && document.body.classList) {
            document.body.classList.remove('pv2-explorer-active');
            document.body.classList.add('pv3-explorer-active');
        }

        const ws = document.getElementById('pv3-explorer-workspace');
        if (ws && !State.payload) {
            ws.classList.remove('d-none');
            ws.innerHTML = `
                <div class="pv3-ws">
                    <div class="pv3-ws-body text-center py-4">
                        <div class="spinner-border text-success" role="status"></div>
                        <div class="fw-bold mt-2">Cargando Patrón 3.0 · Favorito 5x5 (AH + Previa + %V + Últ. 5 Sede)...</div>
                    </div>
                </div>
            `;
        } else if (ws) {
            renderExplorerWorkspace();
        }
        if (typeof bridge.showLoading === 'function') bridge.showLoading(true);

        try {
            const resp = await fetch('/api/pattern_search_v3', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    match_id: mid,
                    top_n: 120,
                    exact_ah_only: State.exactAhOnly,
                    mirror_role: State.mirrorRole,
                    include_fav_ah: State.includeFavAh,
                    strict_mode: State.strictMode,
                    active_filters: serverFilters,
                    fav_v5_wins: State.serverFavV5Wins,
                    dog_v5_wins: State.serverDogV5Wins,
                }),
            });
            const data = await resp.json();
            if (!resp.ok || data.status !== 'success') {
                throw new Error(data.error || `Error HTTP ${resp.status}`);
            }

            State.payload = data;
            const cards = Array.isArray(data.explorer_results) ? data.explorer_results : [];
            State.visibleCards = cards;

            if (data.target_pre_match_context && window.clientContextCache instanceof Map) {
                window.clientContextCache.set(String(mid), data.target_pre_match_context);
            }
            const sig = data.target_signature || {};
            if (sig.hm && sig.aw) {
                document.title = `Patrón 3.0 · ${sig.hm} vs ${sig.aw}`;
            }

            State.queryingDb = false;
            renderExplorerWorkspace();
            if (typeof bridge.setResults === 'function') {
                bridge.setResults(cards);
            }
        } catch (err) {
            State.queryingDb = false;
            if (ws) {
                ws.innerHTML = `
                    <div class="alert alert-danger d-flex justify-content-between align-items-center mb-0">
                        <span>No se pudo cargar Patrón 3.0: ${esc(err.message)}</span>
                        <button type="button" class="btn btn-sm btn-outline-danger fw-bold" id="pv3-ws-err-exit">Ir al Explorador Normal</button>
                    </div>
                `;
                ws.querySelector('#pv3-ws-err-exit')?.addEventListener('click', () => {
                    if (typeof bridge.clearToNormalSearch === 'function') bridge.clearToNormalSearch();
                    else deactivateExplorerV3();
                });
            }
        } finally {
            State.queryingDb = false;
            if (typeof bridge.showLoading === 'function') bridge.showLoading(false);
        }
    }

    function _chipHtml(label, val) {
        if (val === null || val === undefined || Number.isNaN(Number(val))) {
            return `<span class="pv3-chip pv3-chip--low">${esc(label)}:-</span>`;
        }
        const n = Math.round(Number(val));
        const cls = n >= 72 ? 'pv3-chip--good' : (n >= 52 ? 'pv3-chip--mid' : 'pv3-chip--low');
        return `<span class="pv3-chip ${cls}">${esc(label)}:${n}</span>`;
    }

    function _stepBadgeCls(band) {
        if (band === 'EXACTO') return 'pv3-step-badge--exact';
        if (band === '±0.25') return 'pv3-step-badge--near';
        if (band === '±0.50') return 'pv3-step-badge--mid';
        return 'pv3-step-badge--far';
    }

    function _miniStripText(strip, showAh) {
        if (!Array.isArray(strip) || !strip.length) return '-';
        return strip.slice(0, 5).map(([sc, ah, cov, wdl]) => {
            const cls = wdl === 'W' ? 'pv3-ms-w' : (wdl === 'L' ? 'pv3-ms-l' : 'pv3-ms-d');
            const ahPart = showAh ? `${fmtAh(ah)}${covMark(cov)}` : '';
            return `<span class="${cls}">${esc(sc)}${ahPart ? `<sub>${esc(ahPart)}</sub>` : ''}</span>`;
        }).join(' ');
    }

    function renderExplorerRowSimHtml(item) {
        if (item && item._isTargetRef) {
            return '<div class="mt-1"><span class="badge bg-success">PARTIDO ACTUAL</span></div>';
        }
        const p = item && item._pv3;
        if (!p) return '';
        const s = p.sig || {};
        const pl = p.pillars || {};
        const sim = Number(p.similarity_pct || 0);
        const pillCls = sim >= 75 ? 'pv3-sim-pill--high' : (sim >= 60 ? 'pv3-sim-pill--mid' : 'pv3-sim-pill--low');

        const pfCov = s.pf_cv;
        const favBadgeCls = p.flags?.PREV_FAV_COV
            ? 'pv3-fav-badge--match'
            : (pfCov === 1 ? 'pv3-fav-badge--cov' : 'pv3-fav-badge--fail');
        const favBadgeTxt = `Prev ${covMark(pfCov)}`;

        const band = p.ah_step_band || 'LEJANO';
        const stepCls = _stepBadgeCls(band);
        const mirrorTag = p.same_side === false ? '<span class="pv3-mirror-badge" title="Clon por Espejo de Rol">⇄</span>' : '';
        const ultraTag = p.flags?.ULTRA_CLON ? '<span class="pv3-ultra-badge" title="Ultra-Clon en todos los pilares">🎯</span>' : '';

        const wrTxt = s.fw != null
            ? `Fav ${Math.round(s.fw)}%V${s.frk ? ` (${s.frk}º)` : ''}`
            : 'Fav %V S/D';
        const prevTxt = s.pf_sc
            ? `Prev ${fmtAh(s.pf_ah)}${covMark(s.pf_cv)} (${s.pf_sc})`
            : 'Prev S/D';
        const nfInfo = s.dvfn > 0
            ? `NF Favs:${s.dvfc}/${s.dvfn} · AH:${s.dcov}/${s.dcn}`
            : `NF AH:${s.dcov}/${s.dcn} · Hoy:${s.dtod}/${s.dtn}`;
        const fvInfo = `FV U3:${s.fl3w}V/${s.fl3g}g · Hoy:${s.ftod}/${s.ftn}`;
        const cruParts = [];
        if ((s.r3_n || 0) > 0) cruParts.push(`R3:${s.r3_fb}-${s.r3_eq}-${s.r3_db}`);
        if (s.c3_st) cruParts.push(`C3:${s.c3_st.slice(0, 3)}`);
        if ((s.fs_cn || 0) > 0) cruParts.push(`Sim:${s.fs_cov}/${s.fs_cn}`);
        const cruLine = cruParts.length ? `<div class="pv3-cruces-line">${esc(cruParts.join(' · '))}</div>` : '';

        return `
            <div class="pv3-row-box">
                <div class="pv3-sim-line">
                    <span class="pv3-sim-pill ${pillCls}">${sim.toFixed(1)}%</span>
                    ${ultraTag}
                    ${mirrorTag}
                    <span class="pv3-step-badge ${stepCls}" title="Escalón de AH previo del favorito">${esc(band)}</span>
                    <span class="pv3-fav-badge ${favBadgeCls}" title="Cobertura AH previa del favorito">${esc(favBadgeTxt)}</span>
                </div>
                <div class="pv3-chips-row">
                    ${_chipHtml('AH', pl.ah_prev_pct)}
                    ${_chipHtml('%V', pl.win_pct)}
                    ${_chipHtml('NF5', pl.dog5_pct)}
                    ${_chipHtml('FV5', pl.fav5_pct)}
                    ${_chipHtml('CRU', pl.cruces_pct)}
                </div>
                <div class="pv3-clone-meta">
                    <div class="pv3-level-line">${esc(wrTxt)} · ${esc(prevTxt)}</div>
                    <div class="pv3-ou-line">${esc(nfInfo)} | ${esc(fvInfo)}</div>
                    ${cruLine}
                    <div class="pv3-mini-strip"><b>NF:</b> ${_miniStripText(s.dst, true)}</div>
                    <div class="pv3-mini-strip"><b>FV:</b> ${_miniStripText(s.fst, State.includeFavAh)}</div>
                </div>
            </div>
        `;
    }

    window.PatternSearchV3 = {
        openInNewTab,
        initExplorerPatternV3Page,
        isExplorerV3Active,
        deactivateExplorerV3,
        getTargetExplorerCard,
        matchesActiveExplorerFilter,
        syncExplorerV3Stats,
        renderExplorerRowSimHtml,
    };
})();
