let useMock = true;
const API_BASE = "http://localhost:8000/api/v1";

let allMatches = [];
let currentFilter = "all";
let currentPage = 1;
const PAGE_SIZE = 4;

// Lock flags to prevent overlapping polling requests
let isFetchingMatches = false;
let isFetchingStats = false;
let activeMatchModalId = null;

const matchesListEl = document.getElementById("matchesList");
const paginationEl = document.getElementById("paginationControls");
const filterButtons = document.querySelectorAll(".filter-btn");
const navLinks = document.querySelectorAll(".nav-link");
const tabSections = document.querySelectorAll(".tab-section");
const modeToggleBtn = document.getElementById("modeToggleBtn");

const matchModal = document.getElementById("matchModal");
const modalBody = document.getElementById("modalBody");
const closeModalBtn = document.getElementById("closeModalBtn");

const createMatchForm = document.getElementById("createMatchForm");
const sendEventForm = document.getElementById("sendEventForm");
const adminFeedback = document.getElementById("adminFeedback");
const statsGrid = document.getElementById("statsGrid");
const healthBadge = document.getElementById("healthBadge");
const statsWarning = document.getElementById("statsWarning");

// Switch between Mock and Real API
modeToggleBtn.addEventListener("click", () => {
    useMock = !useMock;
    modeToggleBtn.textContent = useMock ? "MODE: MOCK DATA" : "MODE: REAL API";
    modeToggleBtn.classList.toggle("real-mode", !useMock);

    statsWarning.classList.toggle("hidden", !useMock);
    currentPage = 1;
    loadMatches();

    if (!document.getElementById("analyticsSection").classList.contains("hidden")) {
        loadAnalytics();
    }
});

// Tab navigation
navLinks.forEach(link => {
    link.addEventListener("click", (e) => {
        e.preventDefault();
        navLinks.forEach(l => l.classList.remove("active"));
        link.classList.add("active");

        const targetId = link.dataset.tab;
        tabSections.forEach(sec => {
            sec.classList.toggle("hidden", sec.id !== targetId);
        });

        if (targetId === "analyticsSection") {
            loadAnalytics();
        }
    });
});

// Reusable API wrapper
async function apiFetch(mockPath, apiPath, options = {}) {
    const url = useMock ? mockPath : `${API_BASE}${apiPath}`;
    const response = await fetch(url, options);

    if (response.status === 501) {
        throw new Error("HTTP 501: Endpoint not implemented on backend yet");
    }
    if (!response.ok) {
        throw new Error(`HTTP ${response.status}`);
    }
    return response.json();
}

// Load matches (silent = true avoids flashing "Loading..." during auto-refresh)
async function loadMatches(silent = false) {
    if (isFetchingMatches) return;
    isFetchingMatches = true;

    if (!silent) {
        matchesListEl.innerHTML = `<p style="color: #fbbf24; text-align: center; padding: 20px;">Loading matches...</p>`;
    }

    try {
        const data = await apiFetch("mocks/matches.json", "/matches");
        allMatches = data.matches || [];
        applyFilter();
    } catch (err) {
        console.error(err);
        matchesListEl.innerHTML = `<p style="color: #ef4444; text-align: center; padding: 20px;">Backend unavailable or error: ${err.message}</p>`;
        paginationEl.innerHTML = "";
    } finally {
        isFetchingMatches = false;
    }
}

function applyFilter() {
    let filtered = allMatches;

    if (currentFilter === "live") {
        // Live tab includes both LIVE and HALF_TIME per API spec
        filtered = allMatches.filter(m => m.status === "LIVE" || m.status === "HALF_TIME");
    } else if (currentFilter !== "all") {
        filtered = allMatches.filter(m => m.status.toLowerCase() === currentFilter);
    }

    renderPaginatedMatches(filtered);
}

function renderPaginatedMatches(filteredMatches) {
    if (filteredMatches.length === 0) {
        matchesListEl.innerHTML = `<p style="color: #94a3b8; text-align: center; padding: 20px;">No matches found.</p>`;
        paginationEl.innerHTML = "";
        return;
    }

    const totalPages = Math.ceil(filteredMatches.length / PAGE_SIZE);
    if (currentPage > totalPages) currentPage = totalPages;

    const startIdx = (currentPage - 1) * PAGE_SIZE;
    const pageItems = filteredMatches.slice(startIdx, startIdx + PAGE_SIZE);

    matchesListEl.innerHTML = pageItems.map(match => {
        const [homeScore, awayScore] = (match.score || "0-0").split("-");

        return `
        <article class="match-card">
            <div class="match-status">
                <span class="status ${match.status.toLowerCase()}">${match.status}</span>
                <span class="match-minute">${match.status === "SCHEDULED" ? "--" : match.minute + "'"}</span>
            </div>

            <div class="match-center">
                <span class="team-name home">${match.home_team}</span>
                <div class="score-box">
                    <span class="team-score">${homeScore}</span>
                    <span class="score-divider">-</span>
                    <span class="team-score">${awayScore}</span>
                </div>
                <span class="team-name away">${match.away_team}</span>
            </div>

            <div class="match-actions">
                <span class="league-name">🟨 ${match.cards.home.yellow + match.cards.away.yellow} | 🟥 ${match.cards.home.red + match.cards.away.red}</span>
                <button class="details-btn" onclick="openMatchDetails(${match.match_id})">Details</button>
            </div>
        </article>
        `;
    }).join("");

    // Render pagination controls
    paginationEl.innerHTML = `
        <button class="page-btn" id="prevPageBtn" ${currentPage === 1 ? "disabled" : ""}>Prev</button>
        <span class="page-info">Page ${currentPage} of ${totalPages}</span>
        <button class="page-btn" id="nextPageBtn" ${currentPage === totalPages ? "disabled" : ""}>Next</button>
    `;

    document.getElementById("prevPageBtn").addEventListener("click", () => {
        if (currentPage > 1) {
            currentPage--;
            applyFilter();
        }
    });

    document.getElementById("nextPageBtn").addEventListener("click", () => {
        if (currentPage < totalPages) {
            currentPage++;
            applyFilter();
        }
    });
}

filterButtons.forEach(btn => {
    btn.addEventListener("click", () => {
        filterButtons.forEach(b => b.classList.remove("active"));
        btn.classList.add("active");
        currentFilter = btn.dataset.filter;
        currentPage = 1;
        applyFilter();
    });
});

// Match details & timeline modal
function closeModal() {
    matchModal.classList.add("hidden");
    activeMatchModalId = null;
}

closeModalBtn.addEventListener("click", closeModal);
matchModal.addEventListener("click", (e) => {
    if (e.target === matchModal) closeModal();
});

function getEventIcon(type) {
    const icons = {
        GOAL: "⚽",
        YELLOW_CARD: "🟨",
        RED_CARD: "🟥",
        KICKOFF: "⏱️",
        HALF_TIME: "⏱️",
        FULL_TIME: "⏱️"
    };
    return icons[type] || "📌";
}

async function openMatchDetails(matchId, silent = false) {
    const match = allMatches.find(m => m.match_id === matchId);
    if (!match) return;

    activeMatchModalId = matchId;
    matchModal.classList.remove("hidden");

    if (!silent) {
        modalBody.innerHTML = `<p style="color: #fbbf24; text-align: center;">Loading match events...</p>`;
    }

    try {
        const data = await apiFetch("mocks/events.json", `/matches/${matchId}/events`);
        const rawEvents = (useMock && data.match_id !== matchId) ? [] : (data.events || []);

        // Exclude SCORE_UPDATE and sort by seq so late events land in order
        const cleanEvents = rawEvents
            .filter(ev => ev.type !== "SCORE_UPDATE")
            .sort((a, b) => a.seq - b.seq);

        const [homeScore, awayScore] = (match.score || "0-0").split("-");

        modalBody.innerHTML = `
            <div class="details-scoreboard">
                <div class="details-team">
                    <h4>${match.home_team}</h4>
                    <div class="details-cards">🟨 ${match.cards.home.yellow} | 🟥 ${match.cards.home.red}</div>
                </div>

                <div style="text-align: center;">
                    <div class="score-box">${homeScore} - ${awayScore}</div>
                    <div style="margin-top: 6px; font-size: 12px; color: #fbbf24;">
                        ${match.status} ${match.status !== "SCHEDULED" ? `(${match.minute}')` : ""}
                    </div>
                </div>

                <div class="details-team">
                    <h4>${match.away_team}</h4>
                    <div class="details-cards">🟨 ${match.cards.away.yellow} | 🟥 ${match.cards.away.red}</div>
                </div>
            </div>

            <h4 style="color: #fbbf24; margin-bottom: 8px;">Match Timeline</h4>
            <div class="timeline-list">
                ${cleanEvents.length === 0 
                    ? `<p style="color: #94a3b8; font-size: 14px;">No events recorded yet for this match.</p>`
                    : cleanEvents.map(ev => `
                        <div class="timeline-item">
                            <span class="event-min">${ev.minute}'</span>
                            <span>${getEventIcon(ev.type)}</span>
                            <div class="event-info">
                                <strong>${ev.type}</strong> ${ev.score ? `(${ev.score})` : ""}
                                ${ev.player ? `<div class="event-player">${ev.player} (${ev.team || ""})</div>` : ""}
                            </div>
                        </div>
                    `).join("")
                }
            </div>
        `;
    } catch (err) {
        console.error(err);
        modalBody.innerHTML = `<p style="color: #ef4444;">Failed to load match events (${err.message}).</p>`;
    }
}

// Admin forms
function showAdminFeedback(html, isError = false) {
    adminFeedback.innerHTML = html;
    adminFeedback.style.borderLeftColor = isError ? "#ef4444" : "#22c55e";
    adminFeedback.classList.remove("hidden");
}

createMatchForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const home = document.getElementById("homeTeamInput").value.trim();
    const away = document.getElementById("awayTeamInput").value.trim();
    const startTime = new Date(document.getElementById("startTimeInput").value).toISOString();

    if (useMock) {
        const newMatch = {
            match_id: Math.floor(1003 + Math.random() * 900),
            home_team: home,
            away_team: away,
            score: "0-0",
            minute: 0,
            status: "SCHEDULED",
            start_time: startTime,
            cards: { home: { yellow: 0, red: 0 }, away: { yellow: 0, red: 0 } }
        };
        allMatches.push(newMatch);
        applyFilter();
        showAdminFeedback(`<strong>[Mock Mode] Match Created!</strong><br>${home} vs ${away} added to the list (ID: ${newMatch.match_id}).`);
        createMatchForm.reset();
        return;
    }

    try {
        await apiFetch("", "/matches", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ home_team: home, away_team: away, start_time: startTime })
        });
        showAdminFeedback(`<strong>Match Created!</strong> ${home} vs ${away} saved.`);
        createMatchForm.reset();
        loadMatches();
    } catch (err) {
        showAdminFeedback(`<strong>Error:</strong> Could not create match (${err.message}).`, true);
    }
});

sendEventForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const payload = {
        match_id: Number(document.getElementById("eventMatchId").value),
        type: document.getElementById("eventType").value,
        minute: Number(document.getElementById("eventMinute").value),
        seq: Number(document.getElementById("eventSeq").value),
        team: document.getElementById("eventTeam").value,
        player: document.getElementById("eventPlayer").value.trim() || undefined,
        ts: new Date().toISOString()
    };

    if (useMock) {
        showAdminFeedback(`
            <strong>HTTP 202 Accepted (Simulated):</strong> Event <code>${payload.type}</code> queued to Kafka for Match #${payload.match_id}.<br>
            <span style="color: #94a3b8; font-size: 13px;">Note: 202 means the broker accepted the message, not that the consumer has processed it into Redis/DB yet.</span>
        `);
        return;
    }

    try {
        await apiFetch("", "/events", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload)
        });
        showAdminFeedback(`
            <strong>HTTP 202 Accepted:</strong> Event published to Kafka.<br>
            <span style="color: #94a3b8; font-size: 13px;">Note: Event is queued asynchronously and will appear once processed by the consumer.</span>
        `);
    } catch (err) {
        showAdminFeedback(`<strong>Error:</strong> Failed to publish event (${err.message}).`, true);
    }
});

// Analytics & Health
async function loadAnalytics(silent = false) {
    if (isFetchingStats) return;
    isFetchingStats = true;

    if (!silent) {
        statsGrid.innerHTML = `<p style="color: #fbbf24;">Loading metrics...</p>`;
    }

    try {
        if (!useMock) {
            try {
                await apiFetch("", "/health");
                healthBadge.textContent = "● HEALTH: OK (ONLINE)";
                healthBadge.style.color = "#22c55e";
            } catch {
                healthBadge.textContent = "● HEALTH: UNREACHABLE";
                healthBadge.style.color = "#ef4444";
            }
        } else {
            healthBadge.textContent = "● HEALTH: MOCK / SIMULATED";
            healthBadge.style.color = "#fbbf24";
        }

        const stats = await apiFetch("mocks/stats.json", "/stats");
        const metrics = [
            { label: "Events Received", value: stats.events_received },
            { label: "Events Applied", value: stats.events_applied },
            { label: "Events / Sec", value: stats.events_per_sec },
            { label: "Duplicate Events", value: stats.events_duplicate },
            { label: "Stale Events", value: stats.events_stale },
            { label: "Rejected Events", value: stats.events_rejected },
            { label: "Total Requests", value: stats.requests },
            { label: "Uptime (sec)", value: stats.uptime_sec }
        ];

        statsGrid.innerHTML = metrics.map(m => `
            <div class="stat-card">
                <div class="stat-value">${m.value ?? 0}</div>
                <div class="stat-label">${m.label}</div>
            </div>
        `).join("");
    } catch (err) {
        console.error(err);
        statsGrid.innerHTML = `<p style="color: #ef4444;">Failed to load analytics (${err.message}).</p>`;
    } finally {
        isFetchingStats = false;
    }
}

// Auto-refresh every 5 seconds without overlapping requests
setInterval(() => {
    if (!useMock) {
        loadMatches(true);
        if (activeMatchModalId !== null) {
            openMatchDetails(activeMatchModalId, true);
        }
        if (!document.getElementById("analyticsSection").classList.contains("hidden")) {
            loadAnalytics(true);
        }
    }
}, 5000);

loadMatches();