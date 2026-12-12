/* Explicit live refresh; a saved fallback is never presented as a successful refresh. */
(function () {
    'use strict';
    async function refresh(parentId, inline) {
        const team = window._currentTeamHistoryTeamName;
        if (!team) return;
        const parent = String(parentId || window._currentTeamHistoryParentMatchId || '');
        const findButton = () => inline
            ? document.getElementById('team-history-inline-' + parent)?.querySelector('.team-history-inline-live-btn')
            : document.getElementById('teamHistoryLiveBtn');
        const original = findButton();
        if (original?.disabled) return;
        if (original) { original.disabled = true; original.textContent = 'Actualizando…'; }
        const opponent = window._currentTeamHistoryOpponentName || '';
        const targets = [{name:team,teamId:window._currentTeamHistoryTeamId || '',matchId:window._currentTeamHistoryMatchId || '',opponent,side:'main'}];
        if (window._teamHistoryComparisonMode && opponent) targets.push({name:opponent,
            teamId:window._currentOpponentHistoryData?.team_id || '',matchId:'',opponent:team,side:'opponent'});
        const warnings = [], updated = [];
        await Promise.all(targets.map(async target => {
            try {
                const controller = new AbortController();
                const timer = setTimeout(() => controller.abort(), 60000);
                let data;
                try {
                    const response = await fetch('/api/team_recent_history', {method:'POST',headers:{'Content-Type':'application/json'},
                        signal:controller.signal,body:JSON.stringify({team_name:target.name,team_id:target.teamId,match_id:target.matchId,
                            parent_match_id:parent,league_id:window._currentTeamHistoryLeagueId || '',opponent_name:target.opponent,
                            force_live:true,force_refresh:true})});
                    data = await response.json();
                    if (!response.ok || data.status !== 'success') throw new Error(data.error || 'No se pudo consultar la fuente');
                } finally { clearTimeout(timer); }
                if (data.is_live !== true) throw new Error('la fuente no confirmó datos nuevos; se conserva el historial guardado');
                // Do not write a late response into a different match opened during the request.
                if (String(window._currentTeamHistoryParentMatchId || '') !== parent) return;
                if (target.side === 'main') {
                    window._currentTeamHistoryData = data;
                    if (data.team_id) window._currentTeamHistoryTeamId = String(data.team_id);
                } else window._currentOpponentHistoryData = data;
                const key = `${target.name.toLowerCase()}:${target.matchId}:${parent}:${target.opponent.toLowerCase()}`;
                window._teamHistoryCache = window._teamHistoryCache || {};
                window._teamHistoryCache[key] = data;
                updated.push(target.name);
            } catch (error) {
                warnings.push(`${target.name}: ${error.name === 'AbortError' ? 'la consulta agotó el tiempo de espera' : error.message}`);
            }
        }));
        if (String(window._currentTeamHistoryParentMatchId || '') !== parent) return;
        if (typeof renderTeamHistoryInlineContent === 'function') renderTeamHistoryInlineContent(parent);
        if (typeof renderTeamHistoryModalContent === 'function') renderTeamHistoryModalContent();
        const button = findButton();
        if (button) {
            button.disabled = false;
            button.textContent = warnings.length ? (updated.length ? 'Actualización parcial' : 'Datos guardados') : `Al día (${updated.length} ${updated.length === 1 ? 'equipo' : 'equipos'})`;
            button.title = warnings.length ? warnings.join('\n') : 'Historial consultado en vivo para ambos lados';
            button.classList.remove('btn-success','text-white');
            button.classList.toggle('btn-outline-warning', warnings.length > 0);
            button.classList.toggle('btn-outline-success', warnings.length === 0);
        }
        const message = warnings.length ? warnings.join(' · ') : `Actualizado en vivo: ${updated.join(' y ')}`;
        const host = inline ? document.getElementById('team-history-inline-' + parent) : document.getElementById('teamHistoryModal');
        let status = host?.querySelector('[data-history-live-status]');
        if (host && !status) {
            status = document.createElement('div'); status.dataset.historyLiveStatus='1'; status.setAttribute('role','status');
            host.appendChild(status);
        }
        if (status) { status.textContent=message; status.className=`small p-2 ${warnings.length ? 'text-warning-emphasis bg-warning-subtle' : 'text-success bg-success-subtle'}`; }
    }
    window.refreshInlineTeamHistoryLive = parent => refresh(parent,true);
    window.refreshTeamHistoryLive = () => refresh(window._currentTeamHistoryParentMatchId,false);
})();
