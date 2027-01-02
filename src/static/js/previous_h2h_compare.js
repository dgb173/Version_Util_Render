(function (global) {
    'use strict';

    const STYLE_ID = 'prev-h2h-compare-styles';

    function esc(value) {
        return String(value ?? '')
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function asRows(value) {
        return Array.isArray(value) ? value : [];
    }

    function normTeamKey(name) {
        return String(name ?? '')
            .normalize('NFD')
            .replace(/[\u0300-\u036f]/g, '')
            .replace(/<[^>]+>/g, ' ')
            .replace(/\(N\)/gi, ' ')
            .toLowerCase()
            .replace(/[^a-z0-9]+/g, ' ')
            .trim();
    }

    function sameTeam(a, b, fallbackFn) {
        if (typeof fallbackFn === 'function') {
            try {
                return !!fallbackFn(a, b);
            } catch (_) {
                // fallback below
            }
        }
        const ka = normTeamKey(a);
        const kb = normTeamKey(b);
        return !!ka && !!kb && ka === kb;
    }

    function pad2(n) {
        return String(n).padStart(2, '0');
    }

    function normDateIso(raw) {
        const text = String(raw ?? '').trim();
        if (!text || text === 'N/A' || text === '-') return '';

        const iso = text.match(/^(\d{4})[-/](\d{1,2})[-/](\d{1,2})/);
        if (iso) {
            const y = Number(iso[1]);
            const m = Number(iso[2]);
            const d = Number(iso[3]);
            if (y >= 1990 && m >= 1 && m <= 12 && d >= 1 && d <= 31) {
                return `${y}-${pad2(m)}-${pad2(d)}`;
            }
        }

        const dmyDash = text.match(/^(\d{1,2})-(\d{1,2})-(\d{4})/);
        if (dmyDash) {
            const p1 = Number(dmyDash[1]);
            const p2 = Number(dmyDash[2]);
            const y = Number(dmyDash[3]);
            let d = p1;
            let m = p2;
            if (p2 > 12 && p1 <= 12) {
                m = p1;
                d = p2;
            }
            if (y >= 1990 && m >= 1 && m <= 12 && d >= 1 && d <= 31) {
                return `${y}-${pad2(m)}-${pad2(d)}`;
            }
        }

        const slash = text.match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})/);
        if (slash) {
            const p1 = Number(slash[1]);
            const p2 = Number(slash[2]);
            const y = Number(slash[3]);
            // NowGoal usa M/D/YYYY en match_date salvo cuando p1 > 12 (entonces D/M/YYYY)
            let m = p1;
            let d = p2;
            if (p1 > 12 && p2 <= 12) {
                d = p1;
                m = p2;
            }
            if (y >= 1990 && m >= 1 && m <= 12 && d >= 1 && d <= 31) {
                return `${y}-${pad2(m)}-${pad2(d)}`;
            }
        }

        return '';
    }

    function parseAh(raw) {
        if (raw === null || raw === undefined || typeof raw === 'boolean') return null;
        const s = String(raw).trim().replace(/−/g, '-').replace(/,/g, '.').replace(/\+/g, '');
        if (!s || ['-', 'N/A', 'N/D', 'NULL', 'NONE', '?', '--', 'UNDEFINED'].includes(s.toUpperCase())) {
            return null;
        }
        if (s.includes('/')) {
            const parts = s.split('/').map(p => Number.parseFloat(p.trim())).filter(Number.isFinite);
            if (parts.length === 2) return (parts[0] + parts[1]) / 2;
        }
        const n = Number.parseFloat(s);
        return Number.isFinite(n) ? n : null;
    }

    function formatAh(val) {
        const n = typeof val === 'number' ? val : parseAh(val);
        if (n === null || !Number.isFinite(n)) return 'N/D';
        if (Math.abs(n) < 0.005) return '0';
        const rounded = Math.round(n * 100) / 100;
        return `${rounded > 0 ? '+' : ''}${rounded}`;
    }

    function parseScore(raw) {
        const m = String(raw ?? '').match(/(\d{1,2})\s*[:-]\s*(\d{1,2})/);
        if (!m) return null;
        return { home: Number(m[1]), away: Number(m[2]) };
    }

    function cleanId(val) {
        return String(val ?? '').replace(/\D/g, '');
    }

    function isValidLineToken(val) {
        if (val === null || val === undefined || typeof val === 'boolean') return false;
        const s = String(val).trim();
        return !!s && !['-', 'N/A', 'N/D', 'NULL', 'NONE', '?', '--', 'UNDEFINED'].includes(s.toUpperCase());
    }

    function rowCompletenessScore(item) {
        if (!item || typeof item !== 'object') return 0;
        let score = 0;
        if (cleanId(item.match_id ?? item.matchIndex ?? item.id)) score += 4;
        if (isValidLineToken(item.ahLine ?? item.ahLine_raw ?? item.ah_line ?? item.ah)) score += 3;
        if (isValidLineToken(item.ouLine ?? item.ou_line ?? item.ou)) score += 2;
        if (isValidLineToken(item.league_id_hist ?? item.league_id)) score += 1;
        return score;
    }

    function dedupeAndFilterBefore(lists, cutoffIso, teamName, venueRole, excludeMatchId, sameTeamFn) {
        const byKey = new Map();
        const exclMid = cleanId(excludeMatchId);

        for (const list of lists) {
            for (const item of asRows(list)) {
                if (!item || typeof item !== 'object') continue;
                const rowIso = normDateIso(item.date || item.match_date || item.date_txt || item.date_str);
                if (!rowIso) continue;
                if (cutoffIso && rowIso >= cutoffIso) continue;

                const rowMid = cleanId(item.match_id ?? item.matchIndex ?? item.id);
                if (exclMid && rowMid && rowMid === exclMid) continue;

                const hName = item.home ?? item.home_team ?? '';
                const aName = item.away ?? item.away_team ?? '';
                const isH = sameTeam(hName, teamName, sameTeamFn);
                const isA = sameTeam(aName, teamName, sameTeamFn);
                if (!isH && !isA) continue;
                if (venueRole === 'home' && !isH) continue;
                if (venueRole === 'away' && !isA) continue;

                const key = rowMid
                    ? `id:${rowMid}`
                    : `d:${rowIso}|${normTeamKey(hName)}|${normTeamKey(aName)}`;
                const prev = byKey.get(key);
                if (!prev || rowCompletenessScore(item) > rowCompletenessScore(prev.item)) {
                    byKey.set(key, { rowIso, item });
                }
            }
        }

        return Array.from(byKey.values())
            .sort((a, b) => b.rowIso.localeCompare(a.rowIso))
            .map(entry => entry.item);
    }

    function resolveLatestPreviousH2h(pc, current, existingPrevious, currentHome, currentAway, opts) {
        const options = opts || {};
        const sameTeamFn = options.sameTeamName;
        const cleanNameFn = typeof options.cleanTeamDisplayName === 'function'
            ? options.cleanTeamDisplayName
            : (s => String(s ?? '').trim());

        const currentDateIso = normDateIso(
            pc?.date || pc?.start_time || pc?.start_time_utc || current?.date || pc?.match_date || ''
        );

        const candidates = [];
        const addCandidate = (cand) => {
            if (!cand) return;
            const dateIso = normDateIso(cand.date);
            const mid = cleanId(cand.match_id);
            if (!dateIso && !mid) return;
            if (currentDateIso && dateIso && dateIso >= currentDateIso) return;
            candidates.push({
                match_id: mid,
                date: cand.date || dateIso || '',
                dateIso: dateIso || '',
                home_name: cleanNameFn(cand.home_name || ''),
                away_name: cleanNameFn(cand.away_name || ''),
                score: cand.score || '',
                ah_line: isValidLineToken(cand.ah_line) ? String(cand.ah_line).trim() : '',
                ou_line: isValidLineToken(cand.ou_line) ? String(cand.ou_line).trim() : '',
                league_id: cand.league_id ? String(cand.league_id).trim() : '',
                league_name: cand.league_name ? String(cand.league_name).trim() : '',
                is_neutral_venue: cand.is_neutral_venue,
                fromExisting: !!cand.fromExisting,
            });
        };

        if (existingPrevious && typeof existingPrevious === 'object') {
            addCandidate({
                match_id: existingPrevious.match_id,
                date: existingPrevious.date,
                home_name: existingPrevious.home_name,
                away_name: existingPrevious.away_name,
                score: existingPrevious.score,
                ah_line: existingPrevious.ah_line,
                ou_line: existingPrevious.ou_line,
                league_id: existingPrevious.league_id,
                league_name: existingPrevious.league_name,
                is_neutral_venue: existingPrevious.is_neutral_venue,
                fromExisting: true,
            });
        }

        const h2hSources = [
            pc?.h2h_general,
            pc?.h2h_stadium,
            pc?.pre_match_context?.h2h_data,
        ];
        for (const h of h2hSources) {
            if (!h || typeof h !== 'object') continue;
            if (h.match6_id || h.date6) {
                addCandidate({
                    match_id: h.match6_id,
                    date: h.date6,
                    home_name: h.h2h_gen_home || currentHome,
                    away_name: h.h2h_gen_away || currentAway,
                    score: h.res6,
                    ah_line: h.ah6,
                    ou_line: h.ou6,
                });
            }
            if (h.match1_id || h.date1) {
                addCandidate({
                    match_id: h.match1_id,
                    date: h.date1,
                    home_name: currentHome,
                    away_name: currentAway,
                    score: h.res1,
                    ah_line: h.ah1,
                    ou_line: h.ou1,
                });
            }
            for (const item of asRows(h.all_matches)) {
                if (!item || typeof item !== 'object') continue;
                addCandidate({
                    match_id: item.matchIndex ?? item.match_id ?? item.id,
                    date: item.date || item.match_date,
                    home_name: item.home ?? item.home_team,
                    away_name: item.away ?? item.away_team,
                    score: item.score ?? item.score_raw,
                    ah_line: item.ahLine ?? item.ahLine_raw ?? item.ah_line,
                    ou_line: item.ouLine ?? item.ou_line,
                    league_id: item.league_id_hist ?? item.league_id,
                });
            }
        }

        if (!candidates.length) {
            return existingPrevious || null;
        }

        candidates.sort((a, b) => {
            if (a.dateIso !== b.dateIso) {
                if (!a.dateIso) return 1;
                if (!b.dateIso) return -1;
                return b.dateIso.localeCompare(a.dateIso);
            }
            if (a.fromExisting !== b.fromExisting) return a.fromExisting ? -1 : 1;
            const aId = a.match_id ? 1 : 0;
            const bId = b.match_id ? 1 : 0;
            if (aId !== bId) return bId - aId;
            const aLines = (a.ah_line ? 1 : 0) + (a.ou_line ? 1 : 0);
            const bLines = (b.ah_line ? 1 : 0) + (b.ou_line ? 1 : 0);
            return bLines - aLines;
        });

        const best = { ...candidates[0] };
        for (const cand of candidates) {
            const sameMatch = (best.match_id && cand.match_id && best.match_id === cand.match_id)
                || (best.dateIso && cand.dateIso && best.dateIso === cand.dateIso);
            if (!sameMatch) continue;
            if (!best.match_id && cand.match_id) best.match_id = cand.match_id;
            if (!best.date && cand.date) best.date = cand.date;
            if (!best.home_name && cand.home_name) best.home_name = cand.home_name;
            if (!best.away_name && cand.away_name) best.away_name = cand.away_name;
            if (!best.score && cand.score) best.score = cand.score;
            if (!best.ah_line && cand.ah_line) best.ah_line = cand.ah_line;
            if (!best.ou_line && cand.ou_line) best.ou_line = cand.ou_line;
            if (!best.league_id && cand.league_id) best.league_id = cand.league_id;
            if (!best.league_name && cand.league_name) best.league_name = cand.league_name;
        }

        const bestHome = cleanNameFn(best.home_name || currentHome) || cleanNameFn(currentHome);
        const bestAway = cleanNameFn(best.away_name || currentAway) || cleanNameFn(currentAway);

        const existingMid = cleanId(existingPrevious?.match_id);
        const existingIso = normDateIso(existingPrevious?.date);
        const matchesExisting = !!(existingPrevious && (
            (best.match_id && existingMid && best.match_id === existingMid)
            || (best.dateIso && existingIso && best.dateIso === existingIso)
        ));

        const poolForTeam = (teamName) => {
            if (sameTeam(teamName, currentHome, sameTeamFn)) {
                return [
                    current?.home_matches_all,
                    pc?.recent_home_matches_all,
                    pc?.recent_home_matches_same_league_general,
                    current?.home_matches,
                ];
            }
            if (sameTeam(teamName, currentAway, sameTeamFn)) {
                return [
                    current?.away_matches_all,
                    pc?.recent_away_matches_all,
                    pc?.recent_away_matches_same_league_general,
                    current?.away_matches,
                ];
            }
            return [];
        };

        const neutralPrev = Boolean(best.is_neutral_venue ?? current?.is_neutral_venue);
        const cutoffIso = best.dateIso;

        const homePoolLists = matchesExisting
            ? [existingPrevious.home_matches_all, existingPrevious.home_matches, ...poolForTeam(bestHome)]
            : poolForTeam(bestHome);
        const awayPoolLists = matchesExisting
            ? [existingPrevious.away_matches_all, existingPrevious.away_matches, ...poolForTeam(bestAway)]
            : poolForTeam(bestAway);

        const prevHomeAll = dedupeAndFilterBefore(homePoolLists, cutoffIso, bestHome, 'all', best.match_id, sameTeamFn);
        const prevAwayAll = dedupeAndFilterBefore(awayPoolLists, cutoffIso, bestAway, 'all', best.match_id, sameTeamFn);

        const prevHomeSpecificLists = matchesExisting
            ? [existingPrevious.home_matches, prevHomeAll]
            : [prevHomeAll];
        const prevAwaySpecificLists = matchesExisting
            ? [existingPrevious.away_matches, prevAwayAll]
            : [prevAwayAll];

        let prevHomeSpecific = dedupeAndFilterBefore(
            prevHomeSpecificLists, cutoffIso, bestHome, neutralPrev ? 'all' : 'home', best.match_id, sameTeamFn
        );
        let prevAwaySpecific = dedupeAndFilterBefore(
            prevAwaySpecificLists, cutoffIso, bestAway, neutralPrev ? 'all' : 'away', best.match_id, sameTeamFn
        );

        let homeAllFallback = !!(matchesExisting && existingPrevious?.home_all_venues_fallback);
        let awayAllFallback = !!(matchesExisting && existingPrevious?.away_all_venues_fallback);
        if (!prevHomeSpecific.length && prevHomeAll.length) {
            prevHomeSpecific = prevHomeAll.slice();
            homeAllFallback = true;
        }
        if (!prevAwaySpecific.length && prevAwayAll.length) {
            prevAwaySpecific = prevAwayAll.slice();
            awayAllFallback = true;
        }

        return {
            ...(matchesExisting ? existingPrevious : {}),
            match_id: best.match_id || '',
            date: best.date || best.dateIso || '',
            home_name: bestHome,
            away_name: bestAway,
            score: best.score || '',
            ah_line: best.ah_line || '',
            ou_line: best.ou_line || '',
            league_id: best.league_id || current?.league_id || pc?.league_id || '',
            league_name: best.league_name || current?.league_name || pc?.league_name || '',
            is_neutral_venue: neutralPrev,
            home_all_venues_fallback: homeAllFallback,
            away_all_venues_fallback: awayAllFallback,
            home_matches: prevHomeSpecific,
            away_matches: prevAwaySpecific,
            home_matches_all: prevHomeAll,
            away_matches_all: prevAwayAll,
        };
    }

    function ensureStyles() {
        if (typeof document === 'undefined' || !document.head) return;
        if (document.getElementById(STYLE_ID)) return;
        const style = document.createElement('style');
        style.id = STYLE_ID;
        style.textContent = `
.prev-h2h-comparison-slot { margin: 8px 10px 10px; }
.prev-h2h-cmp-box {
    background: linear-gradient(180deg, #f8fafc 0%, #ffffff 100%);
    border: 1px solid #cbd5e1;
    border-left: 4px solid #2563eb;
    border-radius: 8px;
    padding: 9px 11px;
    box-shadow: 0 2px 6px rgba(15, 23, 42, 0.05);
}
.prev-h2h-cmp-header {
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 6px;
    padding-bottom: 7px;
    margin-bottom: 8px;
    border-bottom: 1px solid #e2e8f0;
}
.prev-h2h-cmp-title {
    font-size: .74rem;
    font-weight: 900;
    color: #0f172a;
    display: flex;
    align-items: center;
    gap: 6px;
}
.prev-h2h-cmp-scope {
    font-size: .62rem;
    font-weight: 700;
    color: #475569;
    background: #f1f5f9;
    border: 1px solid #cbd5e1;
    border-radius: 999px;
    padding: 2px 8px;
}
.prev-h2h-cmp-market {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    margin-bottom: 8px;
}
.prev-h2h-market-pill {
    font-size: .64rem;
    font-weight: 700;
    padding: 3px 8px;
    border-radius: 6px;
    background: #f8fafc;
    border: 1px solid #e2e8f0;
    color: #1e293b;
}
.prev-h2h-market-pill.is-ah { background: #eff6ff; border-color: #bfdbfe; color: #1e3a8a; }
.prev-h2h-market-pill.is-ou { background: #f0fdf4; border-color: #bbf7d0; color: #14532d; }
.prev-h2h-mov-banner {
    background: linear-gradient(90deg, #eff6ff 0%, #f8fafc 100%);
    border: 1px solid #93c5fd;
    border-radius: 7px;
    padding: 7px 10px;
    margin-bottom: 8px;
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 6px;
}
.prev-h2h-mov-main {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px;
}
.prev-h2h-mov-label {
    font-size: .62rem;
    font-weight: 800;
    text-transform: uppercase;
    color: #1e3a8a;
    letter-spacing: .03em;
}
.prev-h2h-mov-line {
    font-size: .78rem;
    font-weight: 900;
    color: #0f172a;
    background: #ffffff;
    border: 1px solid #bfdbfe;
    border-radius: 5px;
    padding: 2px 7px;
}
.prev-h2h-mov-badges {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 5px;
}
.prev-h2h-mov-badge {
    font-size: .62rem;
    font-weight: 800;
    padding: 2px 7px;
    border-radius: 999px;
    border: 1px solid transparent;
}
.prev-h2h-mov-badge.is-up { background: #dcfce7; color: #15803d; border-color: #86efac; }
.prev-h2h-mov-badge.is-down { background: #fee2e2; color: #b91c1c; border-color: #fca5a5; }
.prev-h2h-mov-badge.is-flat { background: #f1f5f9; color: #475569; border-color: #cbd5e1; }
.prev-h2h-mov-badge.is-flip { background: #fef3c7; color: #92400e; border-color: #fcd34d; }
.prev-h2h-mov-badge.is-rev { background: #e0e7ff; color: #3730a3; border-color: #a5b4fc; }
.prev-h2h-mov-badge.is-cover-ok { background: #ecfdf5; color: #047857; border-color: #6ee7b7; }
.prev-h2h-mov-badge.is-cover-ko { background: #fff1f2; color: #be123c; border-color: #fda4af; }
.prev-h2h-venue-strip {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 7px;
    margin-bottom: 8px;
}
@media (max-width: 768px) {
    .prev-h2h-venue-strip { grid-template-columns: 1fr; }
}
.prev-h2h-venue-box {
    background: #ffffff;
    border: 1px solid #cbd5e1;
    border-left: 4px solid #0284c7;
    border-radius: 6px;
    padding: 6px 8px;
}
.prev-h2h-venue-box.is-away-focus {
    background: linear-gradient(180deg, #faf5ff 0%, #ffffff 100%);
    border-color: #d8b4fe;
    border-left: 4px solid #7c3aed;
}
.prev-h2h-venue-top {
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 4px;
    margin-bottom: 3px;
}
.prev-h2h-venue-name {
    font-size: .68rem;
    font-weight: 900;
    color: #0f172a;
}
.prev-h2h-venue-metrics {
    font-size: .62rem;
    color: #334155;
    font-weight: 600;
}
.prev-h2h-venue-note {
    font-size: .58rem;
    font-weight: 700;
    color: #6d28d9;
    margin-top: 2px;
}
.prev-h2h-cmp-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 8px;
}
@media (max-width: 768px) {
    .prev-h2h-cmp-grid { grid-template-columns: 1fr; }
}
.prev-h2h-cmp-card {
    background: #ffffff;
    border: 1px solid #e2e8f0;
    border-radius: 7px;
    padding: 7px 9px;
}
.prev-h2h-cmp-card-head {
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 4px;
    margin-bottom: 5px;
}
.prev-h2h-cmp-team {
    font-size: .71rem;
    font-weight: 900;
    color: #0f172a;
}
.prev-h2h-cmp-role {
    font-size: .59rem;
    font-weight: 700;
    color: #64748b;
}
.prev-h2h-delta {
    font-size: .61rem;
    font-weight: 800;
    padding: 1px 6px;
    border-radius: 999px;
    border: 1px solid transparent;
}
.prev-h2h-delta.is-up { background: #dcfce7; color: #15803d; border-color: #86efac; }
.prev-h2h-delta.is-down { background: #fee2e2; color: #b91c1c; border-color: #fca5a5; }
.prev-h2h-delta.is-flat { background: #f1f5f9; color: #475569; border-color: #cbd5e1; }
.prev-h2h-cmp-table {
    width: 100%;
    border-collapse: collapse;
    font-size: .63rem;
}
.prev-h2h-cmp-table th,
.prev-h2h-cmp-table td {
    padding: 2px 4px;
    border-bottom: 1px solid #f1f5f9;
    text-align: left;
    vertical-align: middle;
}
.prev-h2h-cmp-table th {
    color: #64748b;
    font-weight: 700;
    font-size: .59rem;
    text-transform: uppercase;
}
.prev-h2h-cmp-table td.is-metric {
    font-weight: 700;
    color: #334155;
    width: 34%;
}
.prev-h2h-cmp-table td.is-val {
    font-weight: 700;
    color: #0f172a;
    width: 33%;
}
.prev-h2h-streak-dot {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 14px;
    height: 14px;
    border-radius: 3px;
    font-size: .55rem;
    font-weight: 900;
    margin-right: 2px;
    color: #fff;
}
.prev-h2h-streak-dot.is-W { background: #16a34a; }
.prev-h2h-streak-dot.is-D { background: #64748b; }
.prev-h2h-streak-dot.is-L { background: #dc2626; }
.prev-h2h-cmp-takeaway {
    margin-top: 7px;
    padding: 5px 8px;
    border-radius: 6px;
    background: #f8fafc;
    border: 1px dashed #cbd5e1;
    font-size: .63rem;
    font-weight: 700;
    color: #334155;
}
        `;
        document.head.appendChild(style);
    }

    function extractStatsFromRows(rows) {
        const empty = {
            n: 0, w: 0, d: 0, l: 0,
            pts: 0, ppg: null, winPct: null,
            gf: 0, ga: 0, gfAvg: null, gaAvg: null,
            ahValid: 0, ahCover: 0, ahCoverPct: null,
            ouValid: 0, ouOver: 0, ouOverPct: null,
            streak: [],
        };
        const out = { ...empty, streak: [] };
        for (const row of asRows(rows)) {
            out.n += 1;
            const res = String(row.dataset.contextResult || '').toUpperCase();
            if (res === 'W') { out.w += 1; out.pts += 3; }
            else if (res === 'D') { out.d += 1; out.pts += 1; }
            else if (res === 'L') { out.l += 1; }
            if (out.streak.length < 5 && (res === 'W' || res === 'D' || res === 'L')) {
                out.streak.push(res);
            }

            const scoreText = row.dataset.rowScore || row.querySelector('td.ctx-score')?.textContent || '';
            const sc = parseScore(scoreText);
            if (sc) {
                const isHome = row.dataset.teamIsHome === '1';
                out.gf += isHome ? sc.home : sc.away;
                out.ga += isHome ? sc.away : sc.home;
            }

            if (row.dataset.ahValid === '1') {
                out.ahValid += 1;
                if (row.dataset.ahCover === '1') out.ahCover += 1;
            }

            const ouCell = row.querySelector('td.ctx-ou');
            const ouVal = parseAh(ouCell?.dataset?.ouVal);
            const ouScore = parseScore(ouCell?.dataset?.ouScore || scoreText);
            if (ouVal !== null && ouVal > 0 && ouScore) {
                const total = ouScore.home + ouScore.away;
                if (total > ouVal + 0.01) {
                    out.ouValid += 1;
                    out.ouOver += 1;
                } else if (total < ouVal - 0.01) {
                    out.ouValid += 1;
                }
            }
        }

        if (out.n > 0) {
            out.ppg = out.pts / out.n;
            out.winPct = Math.round((out.w * 100) / out.n);
            out.gfAvg = (out.gf / out.n).toFixed(2);
            out.gaAvg = (out.ga / out.n).toFixed(2);
        }
        if (out.ahValid > 0) {
            out.ahCoverPct = Math.round((out.ahCover * 100) / out.ahValid);
        }
        if (out.ouValid > 0) {
            out.ouOverPct = Math.round((out.ouOver * 100) / out.ouValid);
        }
        return out;
    }

    function extractTeamStats(teamEl) {
        if (!teamEl) return extractStatsFromRows([]);
        const rows = Array.from(teamEl.querySelectorAll('table.pre-context-table tbody tr.pre-context-row'))
            .filter(r => !r.hidden && r.style.display !== 'none');
        return extractStatsFromRows(rows);
    }

    function extractVenueSplitStats(teamEl, wantedIsHome, opts) {
        if (!teamEl) return extractStatsFromRows([]);
        const options = opts || {};
        const leagueOn = Boolean(options.leagueOn);
        const sixMonthsOn = Boolean(options.sixMonthsOn);
        const maxRows = Number(options.maxRows) || 5;
        const targetFlag = wantedIsHome ? '1' : '0';

        const allRows = Array.from(teamEl.querySelectorAll('table.pre-context-table tbody tr.pre-context-row'));
        const seen = new Set();
        const picked = [];

        for (const row of allRows) {
            if (row.dataset.teamIsHome !== targetFlag) continue;
            if (leagueOn && row.dataset.sameLeague !== '1') continue;
            if (sixMonthsOn && row.dataset.obsolete === '1') continue;

            const d = String(row.dataset.rowDate || '').trim();
            const riv = normTeamKey(row.dataset.rivalName || '');
            const sc = String(row.dataset.rowScore || '').trim();
            const dedupKey = `${d}|${riv}|${sc}`;
            if (seen.has(dedupKey)) continue;
            seen.add(dedupKey);
            picked.push(row);
            if (picked.length >= maxRows) break;
        }
        return extractStatsFromRows(picked);
    }

    function evaluateVenueDelta(cur, prev, venueLabel) {
        if (!cur.n || !prev.n) {
            return {
                cls: 'is-flat',
                badge: `Sin muestra ${venueLabel} suficiente`,
                shortTag: 'N/D',
                diffPpg: null,
                diffAh: null,
            };
        }
        const diffPpg = cur.ppg - prev.ppg;
        const diffAh = (cur.ahCoverPct !== null && prev.ahCoverPct !== null)
            ? (cur.ahCoverPct - prev.ahCoverPct)
            : null;
        const parts = [`${diffPpg >= 0 ? '+' : ''}${diffPpg.toFixed(2)} pts/p`];
        if (diffAh !== null) parts.push(`${diffAh >= 0 ? '+' : ''}${diffAh}% AH`);

        if (diffPpg >= 0.35 || (diffPpg >= 0.15 && (diffAh ?? 0) >= 10)) {
            return {
                cls: 'is-up',
                badge: `↑ MEJOR ${venueLabel} (${parts.join(' · ')})`,
                shortTag: `MEJOR ${venueLabel}`,
                diffPpg,
                diffAh,
            };
        }
        if (diffPpg <= -0.35 || (diffPpg <= -0.15 && (diffAh ?? 0) <= -10)) {
            return {
                cls: 'is-down',
                badge: `↓ PEOR ${venueLabel} (${parts.join(' · ')})`,
                shortTag: `PEOR ${venueLabel}`,
                diffPpg,
                diffAh,
            };
        }
        return {
            cls: 'is-flat',
            badge: `= SIMILAR ${venueLabel} (${parts.join(' · ')})`,
            shortTag: `SIMILAR ${venueLabel}`,
            diffPpg,
            diffAh,
        };
    }

    function renderStreakHtml(streak) {
        if (!streak || !streak.length) return '<span class="text-muted">-</span>';
        return streak.map(r => {
            const label = r === 'W' ? 'V' : (r === 'D' ? 'E' : 'D');
            return `<span class="prev-h2h-streak-dot is-${r}" title="${r === 'W' ? 'Victoria' : (r === 'D' ? 'Empate' : 'Derrota')}">${label}</span>`;
        }).join('');
    }

    function evaluateTeamDelta(cur, prev) {
        if (!cur.n || !prev.n) {
            return { cls: 'is-flat', badge: 'Sin muestra suficiente', diffPpg: null, diffAh: null };
        }
        const diffPpg = cur.ppg - prev.ppg;
        const diffAh = (cur.ahCoverPct !== null && prev.ahCoverPct !== null)
            ? (cur.ahCoverPct - prev.ahCoverPct)
            : null;
        const parts = [`${diffPpg >= 0 ? '+' : ''}${diffPpg.toFixed(2)} pts/p`];
        if (diffAh !== null) parts.push(`${diffAh >= 0 ? '+' : ''}${diffAh}% AH`);

        if (diffPpg >= 0.35 || (diffPpg >= 0.15 && (diffAh ?? 0) >= 10)) {
            return { cls: 'is-up', badge: `↑ Llega MEJOR (${parts.join(' · ')})`, diffPpg, diffAh };
        }
        if (diffPpg <= -0.35 || (diffPpg <= -0.15 && (diffAh ?? 0) <= -10)) {
            return { cls: 'is-down', badge: `↓ Llega PEOR (${parts.join(' · ')})`, diffPpg, diffAh };
        }
        return { cls: 'is-flat', badge: `= Forma similar (${parts.join(' · ')})`, diffPpg, diffAh };
    }

    function findMatchingTeamEl(momentEl, teamName, fallbackIdx) {
        const teams = Array.from(momentEl.querySelectorAll('.pre-context-team'));
        for (const el of teams) {
            const candidateName = el.dataset.teamName || el.querySelector('.pre-context-team-name')?.textContent || '';
            if (sameTeam(candidateName, teamName)) return el;
        }
        return teams[fallbackIdx] || null;
    }

    function describeAhFav(ahNum, homeName, awayName) {
        if (ahNum === null) return 'Sin línea AH';
        if (Math.abs(ahNum) < 0.005) return 'AH 0 (Parejo)';
        const fav = ahNum > 0 ? homeName : awayName;
        return `AH ${formatAh(ahNum)} (Fav: ${fav})`;
    }

    function describePrevResultMarket(prevScore, prevAhNum, prevOuNum, prevHome, prevAway) {
        const sc = parseScore(prevScore);
        if (!sc) return '';
        const chunks = [];
        if (prevAhNum !== null) {
            const res = (sc.home - sc.away) - prevAhNum;
            if (res > 0.01) chunks.push(`Cubrió ${prevHome}`);
            else if (res < -0.01) chunks.push(`Cubrió ${prevAway}`);
            else chunks.push('AH Nulo');
        }
        const total = sc.home + sc.away;
        if (prevOuNum !== null && prevOuNum > 0) {
            if (total > prevOuNum + 0.01) chunks.push(`${total}g OVER`);
            else if (total < prevOuNum - 0.01) chunks.push(`${total}g UNDER`);
            else chunks.push(`${total}g NULO`);
        }
        return chunks.join(' · ');
    }

    function updateComparison(panel) {
        if (!panel) return;
        ensureStyles();
        const curMoment = panel.querySelector('.pre-context-moment[data-moment-type="current"]');
        const prevMoment = panel.querySelector('.pre-context-moment[data-moment-type="previous"]');
        const slot = prevMoment?.querySelector('.prev-h2h-comparison-slot');
        if (!curMoment || !prevMoment || !slot) return;

        const curHome = curMoment.dataset.momentHome || 'Local';
        const curAway = curMoment.dataset.momentAway || 'Visitante';
        const curAh = curMoment.dataset.momentAh || '';
        const curOu = curMoment.dataset.momentOu || '';

        const prevHome = prevMoment.dataset.momentHome || curHome;
        const prevAway = prevMoment.dataset.momentAway || curAway;
        const prevDate = prevMoment.dataset.momentDate || 'Fecha N/D';
        const prevScore = prevMoment.dataset.momentScore || '-';
        const prevAh = prevMoment.dataset.momentAh || '';
        const prevOu = prevMoment.dataset.momentOu || '';
        const prevReversed = prevMoment.dataset.momentReversed === '1';

        const curTeams = Array.from(curMoment.querySelectorAll('.pre-context-team'));
        const curHomeEl = curTeams[0] || null;
        const curAwayEl = curTeams[1] || null;

        const prevForCurHomeEl = findMatchingTeamEl(prevMoment, curHome, prevReversed ? 1 : 0);
        const prevForCurAwayEl = findMatchingTeamEl(prevMoment, curAway, prevReversed ? 0 : 1);

        const curHomeStats = extractTeamStats(curHomeEl);
        const curAwayStats = extractTeamStats(curAwayEl);
        const prevHomeStats = extractTeamStats(prevForCurHomeEl);
        const prevAwayStats = extractTeamStats(prevForCurAwayEl);

        const deltaHome = evaluateTeamDelta(curHomeStats, prevHomeStats);
        const deltaAway = evaluateTeamDelta(curAwayStats, prevAwayStats);

        const neutralMode = panel.dataset.neutral === '1';
        const recent5On = neutralMode || !!panel.querySelector('.pre-filter-recent5')?.checked;
        const leagueOn = !!panel.querySelector('.pre-filter-league')?.checked;
        const sixMonthsOn = !!panel.querySelector('.pre-filter-no-obsolete')?.checked;
        const scopeLabel = [
            recent5On ? (neutralMode ? 'Últ. 10 totales' : 'Últ. 5 totales') : 'Por sede',
            leagueOn ? 'Liga actual' : 'Todas las ligas',
            sixMonthsOn ? '≤ 6 meses' : 'Sin límite fecha',
        ].join(' · ');

        const curAwayOnly = extractVenueSplitStats(curAwayEl, false, { leagueOn, sixMonthsOn });
        const prevAwayOnly = extractVenueSplitStats(prevForCurAwayEl, false, { leagueOn, sixMonthsOn });
        const curHomeOnly = extractVenueSplitStats(curHomeEl, true, { leagueOn, sixMonthsOn });
        const prevHomeOnly = extractVenueSplitStats(prevForCurHomeEl, true, { leagueOn, sixMonthsOn });

        const deltaAwayVenue = evaluateVenueDelta(curAwayOnly, prevAwayOnly, 'FUERA');
        const deltaHomeVenue = evaluateVenueDelta(curHomeOnly, prevHomeOnly, 'EN CASA');

        const curAhNum = parseAh(curAh);
        const prevAhNum = parseAh(prevAh);
        const curOuNum = parseAh(curOu);
        const prevOuNum = parseAh(prevOu);
        const prevOutcomeTxt = describePrevResultMarket(prevScore, prevAhNum, prevOuNum, prevHome, prevAway);

        // Análisis del movimiento de hándicap enfocado en favorito y localía
        const prevFavTeam = prevAhNum !== null
            ? (prevAhNum > 0.005 ? prevHome : (prevAhNum < -0.005 ? prevAway : null))
            : null;
        const curFavTeam = curAhNum !== null
            ? (curAhNum > 0.005 ? curHome : (curAhNum < -0.005 ? curAway : null))
            : null;
        const favFlipped = Boolean(prevFavTeam && curFavTeam && !sameTeam(prevFavTeam, curFavTeam));

        let movBadgeCls = 'is-flat';
        let movBadgeTxt = 'Sin comparación AH';
        let movLineDisplay = `${prevAhNum !== null ? formatAh(prevAhNum) : 'N/D'} → ${curAhNum !== null ? formatAh(curAhNum) : 'N/D'}`;
        let ahShiftTxt = '';
        let movSummaryShort = '';

        if (curAhNum !== null && prevAhNum !== null) {
            const prevInCurHomeRef = prevReversed ? -prevAhNum : prevAhNum;
            const diffHomeRef = Math.round((curAhNum - prevInCurHomeRef) * 100) / 100;
            // Expresar movimiento en perspectiva del favorito actual (si hay favorito claro)
            let favDelta = diffHomeRef;
            let favRefLabel = curHome;
            if (curFavTeam && sameTeam(curFavTeam, curAway)) {
                favDelta = -diffHomeRef;
                favRefLabel = curAway;
            }
            const signDelta = favDelta > 0 ? `+${favDelta}` : `${favDelta}`;
            if (Math.abs(favDelta) < 0.01) {
                movBadgeCls = 'is-flat';
                movBadgeTxt = '= IGUALA LÍNEA';
                ahShiftTxt = `Misma exigencia para ${favRefLabel}`;
                movSummaryShort = `Hándicap igualado (${movLineDisplay})`;
            } else if (favDelta > 0) {
                movBadgeCls = 'is-up';
                movBadgeTxt = `↑ SUBE ${signDelta} (${favRefLabel})`;
                ahShiftTxt = `${favRefLabel} sube ${signDelta} respecto a aquel H2H`;
                movSummaryShort = `Sube línea a favor de ${favRefLabel} (${movLineDisplay}, ${signDelta})`;
            } else {
                movBadgeCls = 'is-down';
                movBadgeTxt = `↓ BAJA ${signDelta} (${favRefLabel})`;
                ahShiftTxt = `${favRefLabel} baja ${signDelta} respecto a aquel H2H`;
                movSummaryShort = `Baja línea para ${favRefLabel} (${movLineDisplay}, ${signDelta})`;
            }
        }

        // Cobertura exacta de aquel H2H respecto al favorito de aquel partido
        let prevFavCoverCls = '';
        let prevFavCoverTxt = '';
        const prevSc = parseScore(prevScore);
        if (prevSc && prevAhNum !== null) {
            const marginHome = prevSc.home - prevSc.away;
            if (Math.abs(prevAhNum) < 0.005) {
                prevFavCoverCls = marginHome === 0 ? 'is-flat' : 'is-cover-ok';
                prevFavCoverTxt = marginHome > 0 ? `✓ Ganó ${prevHome}` : (marginHome < 0 ? `✓ Ganó ${prevAway}` : '= Empate AH 0');
            } else {
                const favCovDiff = prevAhNum > 0 ? (marginHome - prevAhNum) : (-marginHome - Math.abs(prevAhNum));
                if (favCovDiff > 0.01) {
                    prevFavCoverCls = 'is-cover-ok';
                    prevFavCoverTxt = `✓ Cubrió fav (${prevFavTeam})`;
                } else if (favCovDiff < -0.01) {
                    prevFavCoverCls = 'is-cover-ko';
                    prevFavCoverTxt = `✕ No cubrió fav (${prevFavTeam})`;
                } else {
                    prevFavCoverCls = 'is-flat';
                    prevFavCoverTxt = '= Push AH';
                }
            }
        }

        const fmtMiniVenue = s => (s && s.n
            ? `${s.w}-${s.d}-${s.l} · ${s.ppg.toFixed(2)} p/p${s.ahCoverPct !== null ? ` · AH ${s.ahCoverPct}%` : ''}`
            : '0 partidos');

        const renderTeamCard = (teamName, roleToday, roleThen, curS, prevS, delta, venueCur, venuePrev, venueDelta, venueTag) => {
            const fmtVed = s => (s.n ? `${s.w}-${s.d}-${s.l} (${s.ppg.toFixed(2)} p/p)` : '0 partidos');
            const fmtGfGc = s => (s.n ? `${s.gfAvg} / ${s.gaAvg}` : '-');
            const fmtAh = s => (s.ahValid ? `${s.ahCover}/${s.ahValid} (${s.ahCoverPct}%)` : '-');
            const fmtOu = s => (s.ouValid ? `${s.ouOver}/${s.ouValid} (${s.ouOverPct}%)` : '-');
            return `
            <div class="prev-h2h-cmp-card">
                <div class="prev-h2h-cmp-card-head">
                    <div>
                        <div class="prev-h2h-cmp-team">${esc(teamName)}</div>
                        <div class="prev-h2h-cmp-role">Hoy: ${esc(roleToday)} · Aquel partido: ${esc(roleThen)}</div>
                    </div>
                    <span class="prev-h2h-delta ${delta.cls}">${esc(delta.badge)}</span>
                </div>
                <table class="prev-h2h-cmp-table">
                    <thead>
                        <tr>
                            <th>Métrica</th>
                            <th>Aquel día (${esc(prevS.n)}p)</th>
                            <th>Ahora (${esc(curS.n)}p)</th>
                        </tr>
                    </thead>
                    <tbody>
                        <tr>
                            <td class="is-metric">V-E-D · Pts/P</td>
                            <td class="is-val">${esc(fmtVed(prevS))}</td>
                            <td class="is-val">${esc(fmtVed(curS))}</td>
                        </tr>
                        <tr>
                            <td class="is-metric">Solo ${esc(venueTag)}</td>
                            <td class="is-val">${esc(fmtMiniVenue(venuePrev))}</td>
                            <td class="is-val">${esc(fmtMiniVenue(venueCur))} <span class="prev-h2h-delta ${venueDelta.cls}" style="font-size:.54rem;padding:0 5px;">${esc(venueDelta.shortTag)}</span></td>
                        </tr>
                        <tr>
                            <td class="is-metric">GF / GC prom.</td>
                            <td class="is-val">${esc(fmtGfGc(prevS))}</td>
                            <td class="is-val">${esc(fmtGfGc(curS))}</td>
                        </tr>
                        <tr>
                            <td class="is-metric">Supera AH</td>
                            <td class="is-val">${esc(fmtAh(prevS))}</td>
                            <td class="is-val">${esc(fmtAh(curS))}</td>
                        </tr>
                        <tr>
                            <td class="is-metric">Over O/U</td>
                            <td class="is-val">${esc(fmtOu(prevS))}</td>
                            <td class="is-val">${esc(fmtOu(curS))}</td>
                        </tr>
                        <tr>
                            <td class="is-metric">Racha (últ. 5)</td>
                            <td class="is-val">${renderStreakHtml(prevS.streak)}</td>
                            <td class="is-val">${renderStreakHtml(curS.streak)}</td>
                        </tr>
                    </tbody>
                </table>
            </div>`;
        };

        const takeawayParts = [];
        if (movSummaryShort) takeawayParts.push(movSummaryShort);
        if (favFlipped) takeawayParts.push(`Cambio de favorito (${prevFavTeam} → ${curFavTeam})`);
        if (curAwayOnly.n && prevAwayOnly.n) {
            takeawayParts.push(`${curAway} fuera: ${deltaAwayVenue.badge}`);
        } else if (!curHomeStats.n || !curAwayStats.n || !prevHomeStats.n || !prevAwayStats.n) {
            takeawayParts.push('Alguna columna tiene 0 partidos visibles con los filtros actuales; desmarca "≤ 6 meses" o revisa "Últimos 5 totales" para ampliar muestra.');
        } else {
            const relGap = (deltaHome.diffPpg ?? 0) - (deltaAway.diffPpg ?? 0);
            if (relGap >= 0.4) {
                takeawayParts.push(`Evolución general favorable a ${curHome} (+${relGap.toFixed(2)} pts/p)`);
            } else if (relGap <= -0.4) {
                takeawayParts.push(`Evolución general favorable a ${curAway} (+${Math.abs(relGap).toFixed(2)} pts/p)`);
            } else {
                takeawayParts.push(`Evolución general parecida (${relGap >= 0 ? '+' : ''}${relGap.toFixed(2)} pts/p)`);
            }
        }
        const takeaway = takeawayParts.join(' · ');

        slot.innerHTML = `
        <div class="prev-h2h-cmp-box">
            <div class="prev-h2h-cmp-header">
                <div class="prev-h2h-cmp-title">
                    <i class="fa-solid fa-scale-balanced text-primary"></i>
                    <span>Comparativa: Forma actual vs Aquel momento (${esc(prevDate)})</span>
                </div>
                <span class="prev-h2h-cmp-scope">${esc(scopeLabel)}</span>
            </div>
            <div class="prev-h2h-mov-banner">
                <div class="prev-h2h-mov-main">
                    <span class="prev-h2h-mov-label"><i class="fa-solid fa-right-left me-1"></i>Movimiento AH:</span>
                    <span class="prev-h2h-mov-line">${esc(movLineDisplay)}</span>
                    <span class="prev-h2h-mov-badge ${movBadgeCls}">${esc(movBadgeTxt)}</span>
                    ${favFlipped ? '<span class="prev-h2h-mov-badge is-flip">⚡ CAMBIO DE FAVORITO</span>' : ''}
                    <span class="prev-h2h-mov-badge is-rev">${prevReversed ? 'LOCALÍAS INVERTIDAS' : 'MISMAS LOCALÍAS'}</span>
                </div>
                <div class="prev-h2h-mov-badges">
                    ${prevFavCoverTxt ? `<span class="prev-h2h-mov-badge ${prevFavCoverCls}">${esc(prevFavCoverTxt)} (${esc(prevScore)})</span>` : ''}
                    <span class="prev-h2h-market-pill is-ou">
                        <b>Goles:</b> ${prevOuNum ? `O/U ${esc(formatAh(prevOuNum).replace(/^\+/, ''))}` : 'O/U N/D'} → ${curOuNum ? `O/U ${esc(formatAh(curOuNum).replace(/^\+/, ''))}` : 'O/U N/D'}
                    </span>
                </div>
            </div>
            <div class="prev-h2h-venue-strip">
                <div class="prev-h2h-venue-box is-away-focus">
                    <div class="prev-h2h-venue-top">
                        <span class="prev-h2h-venue-name">✈️ Rendimiento FUERA · ${esc(curAway)}</span>
                        <span class="prev-h2h-delta ${deltaAwayVenue.cls}">${esc(deltaAwayVenue.badge)}</span>
                    </div>
                    <div class="prev-h2h-venue-metrics">
                        <b>Aquel momento FUERA (${esc(prevAwayOnly.n)}p):</b> ${esc(fmtMiniVenue(prevAwayOnly))} &nbsp;|&nbsp;
                        <b>Ahora FUERA (${esc(curAwayOnly.n)}p):</b> ${esc(fmtMiniVenue(curAwayOnly))}
                    </div>
                    ${prevReversed ? `<div class="prev-h2h-venue-note">En aquel H2H jugó CASA → Hoy juega FUERA</div>` : ''}
                </div>
                <div class="prev-h2h-venue-box">
                    <div class="prev-h2h-venue-top">
                        <span class="prev-h2h-venue-name">🏠 Rendimiento EN CASA · ${esc(curHome)}</span>
                        <span class="prev-h2h-delta ${deltaHomeVenue.cls}">${esc(deltaHomeVenue.badge)}</span>
                    </div>
                    <div class="prev-h2h-venue-metrics">
                        <b>Aquel momento CASA (${esc(prevHomeOnly.n)}p):</b> ${esc(fmtMiniVenue(prevHomeOnly))} &nbsp;|&nbsp;
                        <b>Ahora CASA (${esc(curHomeOnly.n)}p):</b> ${esc(fmtMiniVenue(curHomeOnly))}
                    </div>
                    ${prevReversed ? `<div class="prev-h2h-venue-note" style="color:#0369a1;">En aquel H2H jugó FUERA → Hoy juega CASA</div>` : ''}
                </div>
            </div>
            <div class="prev-h2h-cmp-market">
                <span class="prev-h2h-market-pill is-ah">
                    <b>Detalle Hándicap:</b> Aquel día ${esc(describeAhFav(prevAhNum, prevHome, prevAway))} → Hoy ${esc(describeAhFav(curAhNum, curHome, curAway))}${ahShiftTxt ? ` · ${esc(ahShiftTxt)}` : ''}
                </span>
                ${prevOutcomeTxt ? `<span class="prev-h2h-market-pill"><b>Lectura aquel H2H:</b> ${esc(prevOutcomeTxt)}</span>` : ''}
            </div>
            <div class="prev-h2h-cmp-grid">
                ${renderTeamCard(curHome, 'CASA', prevReversed ? 'FUERA' : 'CASA', curHomeStats, prevHomeStats, deltaHome, curHomeOnly, prevHomeOnly, deltaHomeVenue, 'CASA')}
                ${renderTeamCard(curAway, 'FUERA', prevReversed ? 'CASA' : 'FUERA', curAwayStats, prevAwayStats, deltaAway, curAwayOnly, prevAwayOnly, deltaAwayVenue, 'FUERA')}
            </div>
            <div class="prev-h2h-cmp-takeaway">
                <i class="fa-solid fa-bolt text-warning me-1"></i>${esc(takeaway)}
            </div>
        </div>`;
    }

    global.PreviousH2hCompare = {
        resolveLatestPreviousH2h,
        updateComparison,
        ensureStyles,
    };
})(typeof window !== 'undefined' ? window : globalThis);
