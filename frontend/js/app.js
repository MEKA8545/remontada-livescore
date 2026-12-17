const DEFAULT_API_BASE = "/api/v1";
let apiBaseUrl = localStorage.getItem("remontada_api_base") || DEFAULT_API_BASE;
let useMock = true;

let allMockMatches = [];
let currentFilter = "all";
let currentPage = 1;
const PAGE_SIZE = 4;

// Controllers w counters 3ashan n-prevent el requests el adima aw el overlapping
let matchesAbortController = null;
let matchesRequestSeq = 0;

let modalAbortController = null;
let activeMatchModalId = null;
let lastFocusedElement = null;

let statsAbortController = null;
let statsRequestSeq = 0;

const modeToggleBtn = document.getElementById("modeToggleBtn");
const apiConfigBtn = document.getElementById("apiConfigBtn");
const apiConfigPanel = document.getElementById("apiConfigPanel");
const apiBaseInput = document.getElementById("apiBaseInput");
const saveApiBaseBtn = document.getElementById("saveApiBaseBtn");
const resetApiBaseBtn = document.getElementById("resetApiBaseBtn");

const navLinks = document.querySelectorAll(".nav-link");
const tabSections = document.querySelectorAll(".tab-section");
const filterButtons = document.querySelectorAll(".filter-btn");

const pollingStatusEl = document.getElementById("pollingStatus");
const pollingWarningEl = document.getElementById("pollingWarning");
const matchesListEl = document.getElementById("matchesList");
const paginationEl = document.getElementById("paginationControls");

const createMatchForm = document.getElementById("createMatchForm");
const createMatchSubmitBtn = document.getElementById("createMatchSubmitBtn");
const sendEventForm = document.getElementById("sendEventForm");
const sendEventSubmitBtn = document.getElementById("sendEventSubmitBtn");
const eventTypeSelect = document.getElementById("eventType");
const eventTeamLabel = document.getElementById("eventTeamLabel");
const eventPlayerLabel = document.getElementById("eventPlayerLabel");
const redCardReasonGroup = document.getElementById("redCardReasonGroup");
const eventIdInput = document.getElementById("eventIdInput");
const regenEventIdBtn = document.getElementById("regenEventIdBtn");
const adminFeedback = document.getElementById("adminFeedback");

const statsGrid = document.getElementById("statsGrid");
const healthBadge = document.getElementById("healthBadge");
const statsWarning = document.getElementById("statsWarning");

const matchModal = document.getElementById("matchModal");
const modalBody = document.getElementById("modalBody");
const closeModalBtn = document.getElementById("closeModalBtn");

apiBaseInput.value = apiBaseUrl;

// Helper n-build bih el elements b textContent 3ashan n-prevent el DOM XSS
function createEl(tag, className, text) {
    const el = document.createElement(tag);
    if (className) el.className = className;
    if (text !== undefined && text !== null) el.textContent = String(text);
    return el;
}

// Wrapper mo7asen ll API b timeout w abort w error parsing
async function apiFetch(mockPath, apiPath, options = {}) {
    const url = useMock ? mockPath : `${apiBaseUrl}${apiPath}`;
    const timeoutMs = options.timeoutMs || 8000;

    const controller = new AbortController();
    const externalSignal = options.signal;
    if (externalSignal) {
        if (externalSignal.aborted) controller.abort();
        else externalSignal.addEventListener("abort", () => controller.abort(), { once: true });
    }

    const timer = setTimeout(() => controller.abort(), timeoutMs);

    try {
        const response = await fetch(url, {
            method: options.method || "GET",
            headers: options.headers,
            body: options.body,
            signal: controller.signal
        });

        const rawText = await response.text();
        let data = null;
        if (rawText) {
            try {
                data = JSON.parse(rawText);
            } catch {
                if (response.ok) {
                    const parseErr = new Error("Invalid JSON response from server");
                    parseErr.httpStatus = response.status;
                    parseErr.code = "INVALID_RESPONSE";
                    throw parseErr;
                }
            }
        }

        if (!response.ok) {
            const err = new Error(
                (data && data.message) || `Request failed with status ${response.status}`
            );
            err.httpStatus = response.status;
            err.code = (data && data.code) || `HTTP_${response.status}`;
            throw err;
        }

        return data;
    } catch (err) {
        if (err.name === "AbortError") {
            const abortErr = new Error("Request timed out or cancelled");
            abortErr.code = "ABORTED";
            abortErr.isAbort = true;
            throw abortErr;
        }
        if (!err.httpStatus && !err.code) {
            err.code = "NETWORK_ERROR";
            err.message = "Network error: unable to reach API server";
        }
        throw err;
    } finally {
        clearTimeout(timer);
    }
}

function formatApiError(err) {
    const statusPart = err.httpStatus ? `HTTP ${err.httpStatus}` : "Network Error";
    const codePart = err.code ? ` [${err.code}]` : "";
    return `${statusPart}${codePart}: ${err.message}`;
}

// Taghyeer el API base URL law shaghaleen local dev
apiConfigBtn.addEventListener("click", () => {
    apiConfigPanel.classList.toggle("hidden");
});

saveApiBaseBtn.addEventListener("click", () => {
    const val = apiBaseInput.value.trim().replace(/\/+$/, "");
    apiBaseUrl = val || DEFAULT_API_BASE;
    apiBaseInput.value = apiBaseUrl;
    localStorage.setItem("remontada_api_base", apiBaseUrl);
    apiConfigPanel.classList.add("hidden");
    if (!useMock) {
        loadMatches(false);
        if (!document.getElementById("analyticsSection").classList.contains("hidden")) {
            loadAnalytics(false);
        }
    }
});

resetApiBaseBtn.addEventListener("click", () => {
    apiBaseUrl = DEFAULT_API_BASE;
    apiBaseInput.value = DEFAULT_API_BASE;
    localStorage.removeItem("remontada_api_base");
});

// Toggle been el Mock Mode w el Real API
modeToggleBtn.addEventListener("click", () => {
    useMock = !useMock;
    modeToggleBtn.textContent = useMock ? "MODE: MOCK DATA" : "MODE: REAL API";
    modeToggleBtn.setAttribute("aria-pressed", String(useMock));
    modeToggleBtn.classList.toggle("real-mode", !useMock);

    pollingStatusEl.textContent = useMock ? "● MOCK MODE" : "● AUTO-REFRESH (5s)";
    statsWarning.classList.toggle("hidden", !useMock);
    pollingWarningEl.classList.add("hidden");

    // N-cancel ay requests shaghala men el mode el adim
    if (matchesAbortController) matchesAbortController.abort();
    if (modalAbortController) modalAbortController.abort();
    if (statsAbortController) statsAbortController.abort();

    currentPage = 1;
    loadMatches(false);

    if (activeMatchModalId !== null) {
        openMatchDetails(activeMatchModalId, false);
    }
    if (!document.getElementById("analyticsSection").classList.contains("hidden")) {
        loadAnalytics(false);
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
            loadAnalytics(false);
        }
    });
});

// Geeb el matches (server-side pagination f el Real Mode, w client-side f el Mock)
async function loadMatches(silent = false) {
    if (silent && matchesAbortController) {
        // Msh hneb3at polling request gdid law fi wahed lsa shaghal
        return;
    }

    if (matchesAbortController) {
        matchesAbortController.abort();
    }

    const controller = new AbortController();
    matchesAbortController = controller;
    const reqId = ++matchesRequestSeq;
    const modeAtStart = useMock;
    const filterAtStart = currentFilter;
    const pageAtStart = currentPage;

    if (!silent) {
        matchesListEl.replaceChildren(createEl("p", "empty-msg", "Loading matches..."));
        paginationEl.replaceChildren();
    }

    try {
        if (modeAtStart) {
            if (allMockMatches.length === 0) {
                const data = await apiFetch("mocks/matches.json", "", { signal: controller.signal });
                if (reqId !== matchesRequestSeq || useMock !== modeAtStart) return;
                allMockMatches = Array.isArray(data.matches) ? data.matches : [];
            }

            let filtered = allMockMatches;
            if (filterAtStart === "live") {
                filtered = allMockMatches.filter(m => m.status === "LIVE" || m.status === "HALF_TIME");
            } else if (filterAtStart !== "all") {
                filtered = allMockMatches.filter(m => String(m.status).toLowerCase() === filterAtStart);
            }

            const total = filtered.length;
            const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));
            if (currentPage > totalPages) currentPage = totalPages;

            const offset = (currentPage - 1) * PAGE_SIZE;
            const pageSlice = filtered.slice(offset, offset + PAGE_SIZE);

            pollingWarningEl.classList.add("hidden");
            renderMatches(pageSlice, total);
        } else {
            const offset = (pageAtStart - 1) * PAGE_SIZE;
            const query = `/matches?status=${encodeURIComponent(filterAtStart)}&limit=${PAGE_SIZE}&offset=${offset}`;
            const data = await apiFetch("", query, { signal: controller.signal });

            // N-ignore el response law el user ghayar el filter aw el page aw el mode
            if (
                reqId !== matchesRequestSeq ||
                useMock !== modeAtStart ||
                currentFilter !== filterAtStart ||
                currentPage !== pageAtStart
            ) {
                return;
            }

            const matches = Array.isArray(data.matches) ? data.matches : [];
            const total = typeof data.total === "number" ? data.total : matches.length;

            const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));
            if (currentPage > totalPages && total > 0) {
                currentPage = totalPages;
                matchesAbortController = null;
                loadMatches(silent);
                return;
            }

            pollingWarningEl.classList.add("hidden");
            renderMatches(matches, total);
        }
    } catch (err) {
        if (err.isAbort) return;
        if (reqId !== matchesRequestSeq || useMock !== modeAtStart) return;

        const errText = formatApiError(err);
        if (silent && matchesListEl.children.length > 0) {
            // N-keep el matches el ma3roda law el auto-refresh wa2a3 w n-show warning
            pollingWarningEl.textContent = `Auto-refresh warning: ${errText}`;
            pollingWarningEl.classList.remove("hidden");
        } else {
            pollingWarningEl.classList.add("hidden");
            matchesListEl.replaceChildren(createEl("p", "error-msg", errText));
            paginationEl.replaceChildren();
        }
    } finally {
        if (matchesAbortController === controller) {
            matchesAbortController = null;
        }
    }
}

function renderMatches(matches, totalCount) {
    if (matches.length === 0) {
        matchesListEl.replaceChildren(createEl("p", "empty-msg", "No matches found for this filter."));
        paginationEl.replaceChildren();
        return;
    }

    const fragment = document.createDocumentFragment();

    matches.forEach(match => {
        const card = createEl("article", "match-card");

        const statusCol = createEl("div", "match-status");
        const statusStr = String(match.status || "SCHEDULED");
        const statusBadge = createEl("span", `status ${statusStr.toLowerCase()}`, statusStr);
        const minuteText = statusStr === "SCHEDULED" ? "--" : `${Number(match.minute) || 0}'`;
        const minuteSpan = createEl("span", "match-minute", minuteText);
        statusCol.append(statusBadge, minuteSpan);

        const centerCol = createEl("div", "match-center");
        const homeName = createEl("span", "team-name home", match.home_team || "Home");
        homeName.title = match.home_team || "";

        const [homeScore, awayScore] = String(match.score || "0-0").split("-");
        const scoreBox = createEl("div", "score-box");
        scoreBox.append(
            createEl("span", "team-score", homeScore ?? "0"),
            createEl("span", "score-divider", "-"),
            createEl("span", "team-score", awayScore ?? "0")
        );

        const awayName = createEl("span", "team-name away", match.away_team || "Away");
        awayName.title = match.away_team || "";
        centerCol.append(homeName, scoreBox, awayName);

        const actionsCol = createEl("div", "match-actions");
        const yh = match.cards?.home?.yellow ?? 0;
        const ya = match.cards?.away?.yellow ?? 0;
        const rh = match.cards?.home?.red ?? 0;
        const ra = match.cards?.away?.red ?? 0;

        const cardsSpan = createEl("span", "cards-summary", `🟨 ${yh + ya} | 🟥 ${rh + ra}`);
        const detailsBtn = createEl("button", "details-btn", "Details");
        detailsBtn.type = "button";
        detailsBtn.setAttribute("aria-label", `View details for ${match.home_team} vs ${match.away_team}`);
        detailsBtn.addEventListener("click", () => {
            lastFocusedElement = detailsBtn;
            openMatchDetails(match.match_id, false);
        });

        actionsCol.append(cardsSpan, detailsBtn);
        card.append(statusCol, centerCol, actionsCol);
        fragment.appendChild(card);
    });

    matchesListEl.replaceChildren(fragment);
    renderPagination(totalCount);
}

function renderPagination(totalCount) {
    const totalPages = Math.max(1, Math.ceil(totalCount / PAGE_SIZE));
    paginationEl.replaceChildren();

    const prevBtn = createEl("button", "page-btn", "Prev");
    prevBtn.type = "button";
    prevBtn.disabled = currentPage <= 1;
    prevBtn.addEventListener("click", () => {
        if (currentPage > 1) {
            currentPage--;
            loadMatches(false);
        }
    });

    const infoSpan = createEl("span", "page-info", `Page ${currentPage} of ${totalPages} (${totalCount} total)`);

    const nextBtn = createEl("button", "page-btn", "Next");
    nextBtn.type = "button";
    nextBtn.disabled = currentPage >= totalPages;
    nextBtn.addEventListener("click", () => {
        if (currentPage < totalPages) {
            currentPage++;
            loadMatches(false);
        }
    });

    paginationEl.append(prevBtn, infoSpan, nextBtn);
}

filterButtons.forEach(btn => {
    btn.addEventListener("click", () => {
        filterButtons.forEach(b => b.classList.remove("active"));
        btn.classList.add("active");
        currentFilter = btn.dataset.filter;
        currentPage = 1;
        loadMatches(false);
    });
});

// Modal tafaseel el match w el timeline
function closeModal() {
    matchModal.classList.add("hidden");
    activeMatchModalId = null;
    if (modalAbortController) {
        modalAbortController.abort();
        modalAbortController = null;
    }
    if (lastFocusedElement && typeof lastFocusedElement.focus === "function") {
        lastFocusedElement.focus();
    }
}

closeModalBtn.addEventListener("click", closeModal);
matchModal.addEventListener("click", (e) => {
    if (e.target === matchModal) closeModal();
});

document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && !matchModal.classList.contains("hidden")) {
        closeModal();
    }
});

function getEventIcon(type) {
    const icons = {
        GOAL: "⚽",
        YELLOW_CARD: "🟨",
        RED_CARD: "🟥",
        KICKOFF: "⏱️",
        HALF_TIME: "⏸️",
        SECOND_HALF: "▶️",
        FULL_TIME: "🏁"
    };
    return icons[type] || "📌";
}

// Geeb kol el timeline events hata law aktar men 100 b loop 3ala after_seq
async function fetchFullTimeline(matchId, signal) {
    if (useMock) {
        const data = await apiFetch("mocks/events.json", "", { signal });
        if (data.match_id !== matchId) return [];
        return Array.isArray(data.events) ? data.events : [];
    }

    const allEvents = [];
    let afterSeq = 0;
    const limit = 100;

    while (true) {
        const path = `/matches/${encodeURIComponent(matchId)}/events?after_seq=${afterSeq}&limit=${limit}`;
        const pageData = await apiFetch("", path, { signal });
        const batch = Array.isArray(pageData.events) ? pageData.events : [];
        allEvents.push(...batch);

        if (batch.length < limit) break;
        const maxSeqInBatch = Math.max(...batch.map(ev => Number(ev.seq) || 0));
        if (maxSeqInBatch <= afterSeq) break;
        afterSeq = maxSeqInBatch;
    }

    return allEvents;
}

async function openMatchDetails(matchId, silent = false) {
    const numericId = Number(matchId);
    if (!Number.isInteger(numericId) || numericId <= 0) return;

    if (silent && modalAbortController) {
        return;
    }

    if (modalAbortController) {
        modalAbortController.abort();
    }

    const controller = new AbortController();
    modalAbortController = controller;
    activeMatchModalId = numericId;
    const modeAtStart = useMock;

    matchModal.classList.remove("hidden");
    if (!silent) {
        modalBody.replaceChildren(createEl("p", "empty-msg", "Loading match details and timeline..."));
        closeModalBtn.focus();
    }

    try {
        let match;
        if (modeAtStart) {
            if (allMockMatches.length === 0) {
                const mData = await apiFetch("mocks/matches.json", "", { signal: controller.signal });
                allMockMatches = Array.isArray(mData.matches) ? mData.matches : [];
            }
            match = allMockMatches.find(m => m.match_id === numericId);
            if (!match) throw new Error("Match not found in mock fixtures");
        } else {
            match = await apiFetch("", `/matches/${encodeURIComponent(numericId)}`, { signal: controller.signal });
        }

        const rawEvents = await fetchFullTimeline(numericId, controller.signal);

        if (activeMatchModalId !== numericId || useMock !== modeAtStart) {
            return;
        }

        // N-exclude el SCORE_UPDATE w n-sort b seq 3ashan el late events tezhar f makanha el sah
        const timelineEvents = rawEvents
            .filter(ev => ev.type !== "SCORE_UPDATE")
            .sort((a, b) => (Number(a.seq) || 0) - (Number(b.seq) || 0));

        renderModalContent(match, timelineEvents);
    } catch (err) {
        if (err.isAbort) return;
        if (activeMatchModalId !== numericId || useMock !== modeAtStart) return;

        if (!silent) {
            modalBody.replaceChildren(createEl("p", "error-msg", formatApiError(err)));
        }
    } finally {
        if (modalAbortController === controller) {
            modalAbortController = null;
        }
    }
}

function renderModalContent(match, events) {
    const container = document.createDocumentFragment();

    const scoreboard = createEl("div", "details-scoreboard");

    const homeBox = createEl("div", "details-team");
    homeBox.append(
        createEl("h4", "", match.home_team || "Home"),
        createEl("div", "details-cards", `🟨 ${match.cards?.home?.yellow ?? 0} | 🟥 ${match.cards?.home?.red ?? 0}`)
    );

    const centerBox = createEl("div");
    centerBox.style.textAlign = "center";
    const [homeScore, awayScore] = String(match.score || "0-0").split("-");
    const scoreBadge = createEl("div", "score-box", `${homeScore ?? 0} - ${awayScore ?? 0}`);
    const statusLine = createEl(
        "div",
        "",
        `${match.status || "SCHEDULED"}${match.status !== "SCHEDULED" ? ` (${Number(match.minute) || 0}')` : ""}`
    );
    statusLine.style.marginTop = "6px";
    statusLine.style.fontSize = "12px";
    statusLine.style.color = "#fbbf24";
    centerBox.append(scoreBadge, statusLine);

    const awayBox = createEl("div", "details-team");
    awayBox.append(
        createEl("h4", "", match.away_team || "Away"),
        createEl("div", "details-cards", `🟨 ${match.cards?.away?.yellow ?? 0} | 🟥 ${match.cards?.away?.red ?? 0}`)
    );

    scoreboard.append(homeBox, centerBox, awayBox);
    container.appendChild(scoreboard);

    const heading = createEl("h4", "", "Match Timeline");
    heading.style.color = "#fbbf24";
    heading.style.marginBottom = "8px";
    container.appendChild(heading);

    const list = createEl("div", "timeline-list");
    if (events.length === 0) {
        list.appendChild(createEl("p", "empty-msg", "No timeline events recorded yet for this match."));
    } else {
        events.forEach(ev => {
            const item = createEl("div", "timeline-item");
            const minSpan = createEl("span", "event-min", `${Number(ev.minute) || 0}'`);
            const iconSpan = createEl("span", "", getEventIcon(ev.type));

            const infoDiv = createEl("div", "event-info");
            const titleLine = createEl("div");
            titleLine.appendChild(createEl("strong", "", ev.type));
            if (ev.score) {
                titleLine.appendChild(document.createTextNode(` (${ev.score})`));
            }
            if (ev.type === "RED_CARD" && ev.reason) {
                titleLine.appendChild(createEl("span", "reason-tag", ev.reason));
            }
            infoDiv.appendChild(titleLine);

            if (ev.player || ev.team) {
                const playerLine = [ev.player, ev.team ? `(${ev.team})` : ""].filter(Boolean).join(" ");
                infoDiv.appendChild(createEl("div", "event-player", playerLine));
            }

            item.append(minSpan, iconSpan, infoDiv);
            list.appendChild(item);
        });
    }

    container.appendChild(list);
    modalBody.replaceChildren(container);
}

// Admin feedback helper
function showAdminFeedback(lines, isError = false) {
    adminFeedback.replaceChildren();
    adminFeedback.classList.remove("hidden");
    adminFeedback.classList.toggle("error", isError);

    lines.forEach((line, idx) => {
        const p = createEl("p");
        if (idx === 0) {
            p.appendChild(createEl("strong", "", line));
        } else {
            p.textContent = line;
            p.style.fontSize = "13px";
            p.style.marginTop = "4px";
        }
        adminFeedback.appendChild(p);
    });
}

// Create Match form
let isCreatingMatch = false;

createMatchForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (isCreatingMatch) return;

    const rawId = document.getElementById("matchIdInput").value.trim();
    const matchId = Number(rawId);
    const homeTeam = document.getElementById("homeTeamInput").value.trim();
    const awayTeam = document.getElementById("awayTeamInput").value.trim();
    const rawStartTime = document.getElementById("startTimeInput").value;

    if (!rawId || !Number.isInteger(matchId) || matchId <= 0) {
        showAdminFeedback(["Validation Error: Match ID must be a positive integer."], true);
        return;
    }
    if (!homeTeam || !awayTeam) {
        showAdminFeedback(["Validation Error: Both Home Team and Away Team are required."], true);
        return;
    }
    const normalizedHome = homeTeam.replace(/\s+/g, " ").toLocaleLowerCase();
    const normalizedAway = awayTeam.replace(/\s+/g, " ").toLocaleLowerCase();
    if (normalizedHome === normalizedAway) {
        showAdminFeedback(["Validation Error: Home Team and Away Team must be different."], true);
        return;
    }
    if (!rawStartTime) {
        showAdminFeedback(["Validation Error: Start Time (UTC) is required."], true);
        return;
    }

    // N-build el ISO string b Z direkt men gher local timezone shift
    const utcStartTime = rawStartTime.length === 16 ? `${rawStartTime}:00Z` : `${rawStartTime}Z`;

    isCreatingMatch = true;
    createMatchSubmitBtn.disabled = true;
    createMatchSubmitBtn.textContent = "Creating...";

    try {
        if (useMock) {
            if (allMockMatches.some(m => m.match_id === matchId)) {
                showAdminFeedback([
                    `HTTP 409 [MATCH_ALREADY_EXISTS] (Simulated): Match ID ${matchId} already exists.`
                ], true);
                return;
            }

            allMockMatches.push({
                match_id: matchId,
                home_team: homeTeam,
                away_team: awayTeam,
                score: "0-0",
                minute: 0,
                status: "SCHEDULED",
                start_time: utcStartTime,
                cards: { home: { yellow: 0, red: 0 }, away: { yellow: 0, red: 0 } }
            });

            showAdminFeedback([
                `[Mock Mode - Simulated] Match Created! ID: ${matchId}`,
                `${homeTeam} vs ${awayTeam} scheduled at ${utcStartTime}.`
            ]);
            createMatchForm.reset();
            loadMatches(false);
            return;
        }

        const res = await apiFetch("", "/matches", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                match_id: matchId,
                home_team: homeTeam,
                away_team: awayTeam,
                start_time: utcStartTime
            })
        });

        const createdId = res?.match_id ?? matchId;
        showAdminFeedback([
            `HTTP 201 Created: Match #${createdId} saved successfully.`,
            `${homeTeam} vs ${awayTeam} (${utcStartTime})`
        ]);
        createMatchForm.reset();
        loadMatches(false);
    } catch (err) {
        showAdminFeedback([formatApiError(err)], true);
    } finally {
        isCreatingMatch = false;
        createMatchSubmitBtn.disabled = false;
        createMatchSubmitBtn.textContent = "Create Match";
    }
});

// Publish Event form & idempotency key
let isPublishingEvent = false;
let lastEventSignature = "";

function generateUniqueEventId() {
    const mId = document.getElementById("eventMatchId").value.trim() || "match";
    const seq = document.getElementById("eventSeq").value.trim() || Math.floor(Math.random() * 1000);
    const rand = Math.random().toString(36).substring(2, 7);
    return `ui-${mId}-${seq}-${rand}`;
}

function getCurrentEventSignature() {
    return JSON.stringify({
        m: document.getElementById("eventMatchId").value.trim(),
        t: eventTypeSelect.value,
        hs: document.getElementById("eventHomeScore").value.trim(),
        as: document.getElementById("eventAwayScore").value.trim(),
        min: document.getElementById("eventMinute").value.trim(),
        seq: document.getElementById("eventSeq").value.trim(),
        team: document.getElementById("eventTeam").value,
        player: document.getElementById("eventPlayer").value.trim(),
        reason: document.getElementById("eventReason").value
    });
}

function updateEventFormRules() {
    const type = eventTypeSelect.value;
    const requiresPlayerAndTeam = ["GOAL", "YELLOW_CARD", "RED_CARD"].includes(type);

    eventTeamLabel.textContent = requiresPlayerAndTeam ? "Team *" : "Team (Optional)";
    eventPlayerLabel.textContent = requiresPlayerAndTeam ? "Player Name *" : "Player Name (Optional)";
    redCardReasonGroup.classList.toggle("hidden", type !== "RED_CARD");
}

eventTypeSelect.addEventListener("change", updateEventFormRules);
regenEventIdBtn.addEventListener("click", () => {
    eventIdInput.value = generateUniqueEventId();
    lastEventSignature = getCurrentEventSignature();
});

eventIdInput.value = generateUniqueEventId();
lastEventSignature = getCurrentEventSignature();
updateEventFormRules();

sendEventForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (isPublishingEvent) return;

    const rawMatchId = document.getElementById("eventMatchId").value.trim();
    const matchId = Number(rawMatchId);
    const type = eventTypeSelect.value;
    const rawHomeScore = document.getElementById("eventHomeScore").value.trim();
    const rawAwayScore = document.getElementById("eventAwayScore").value.trim();
    const homeScore = Number(rawHomeScore);
    const awayScore = Number(rawAwayScore);
    const rawMinute = document.getElementById("eventMinute").value.trim();
    const minute = Number(rawMinute);
    const rawSeq = document.getElementById("eventSeq").value.trim();
    const team = document.getElementById("eventTeam").value;
    const player = document.getElementById("eventPlayer").value.trim();
    const reason = document.getElementById("eventReason").value;

    if (!rawMatchId || !Number.isInteger(matchId) || matchId <= 0) {
        showAdminFeedback(["Validation Error: Match ID must be a positive integer."], true);
        return;
    }
    if (rawHomeScore === "" || rawAwayScore === "" || !Number.isInteger(homeScore) || homeScore < 0 || !Number.isInteger(awayScore) || awayScore < 0) {
        showAdminFeedback(["Validation Error: Home and Away scores must be non-negative integers."], true);
        return;
    }
    if (rawMinute === "" || !Number.isInteger(minute) || minute < 0 || minute > 150) {
        showAdminFeedback(["Validation Error: Minute must be an integer between 0 and 150."], true);
        return;
    }

    let seq;
    if (rawSeq !== "") {
        seq = Number(rawSeq);
        if (!Number.isInteger(seq) || seq <= 0) {
            showAdminFeedback(["Validation Error: Sequence (seq) must be a positive integer when provided."], true);
            return;
        }
    }

    const requiresPlayerAndTeam = ["GOAL", "YELLOW_CARD", "RED_CARD"].includes(type);
    if (requiresPlayerAndTeam) {
        if (!team) {
            showAdminFeedback([`Validation Error: Team is required for ${type} events.`], true);
            return;
        }
        if (!player) {
            showAdminFeedback([`Validation Error: Player name is required for ${type} events.`], true);
            return;
        }
    }

    // N-keep nafs el event_id law el user by3mel retry l nafs el event belzabt
    const currentSignature = getCurrentEventSignature();
    if (!eventIdInput.value.trim() || currentSignature !== lastEventSignature) {
        eventIdInput.value = generateUniqueEventId();
        lastEventSignature = currentSignature;
    }

    const payload = {
        match_id: matchId,
        event_id: eventIdInput.value.trim(),
        type,
        score: `${homeScore}-${awayScore}`,
        minute
    };

    if (seq !== undefined) payload.seq = seq;
    if (team) payload.team = team;
    if (player) payload.player = player;
    if (type === "RED_CARD" && reason) payload.reason = reason;

    isPublishingEvent = true;
    sendEventSubmitBtn.disabled = true;
    sendEventSubmitBtn.textContent = "Publishing...";

    try {
        if (useMock) {
            showAdminFeedback([
                `HTTP 202 Accepted [Mock Mode - Simulated]: Event ${type} (${payload.score}) queued for Match #${matchId}.`,
                `Event ID: ${payload.event_id} — Note: 202 means queued to Kafka, not yet processed into Redis/DB.`
            ]);
            return;
        }

        await apiFetch("", "/events", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload)
        });

        showAdminFeedback([
            `HTTP 202 Accepted: Event ${type} (${payload.score}) published to Kafka for Match #${matchId}.`,
            `Event ID: ${payload.event_id} — Accepted by broker; consumer will process asynchronously.`
        ]);
    } catch (err) {
        showAdminFeedback([formatApiError(err)], true);
    } finally {
        isPublishingEvent = false;
        sendEventSubmitBtn.disabled = false;
        sendEventSubmitBtn.textContent = "Send Event";
    }
});

// Analytics & Health
async function loadAnalytics(silent = false) {
    if (silent && statsAbortController) {
        return;
    }

    if (statsAbortController) {
        statsAbortController.abort();
    }

    const controller = new AbortController();
    statsAbortController = controller;
    const reqId = ++statsRequestSeq;
    const modeAtStart = useMock;

    if (!silent) {
        statsGrid.replaceChildren(createEl("p", "empty-msg", "Loading metrics..."));
    }

    try {
        if (modeAtStart) {
            healthBadge.textContent = "● HEALTH: MOCK / SIMULATED";
            healthBadge.style.color = "#fbbf24";

            const stats = await apiFetch("mocks/stats.json", "", { signal: controller.signal });
            if (reqId !== statsRequestSeq || useMock !== modeAtStart) return;
            renderStatsGrid(stats);
            return;
        }

        try {
            const health = await apiFetch("", "/health", { signal: controller.signal });
            if (reqId === statsRequestSeq && useMock === modeAtStart) {
                const isOk = health && health.status === "ok";
                healthBadge.textContent = isOk ? "● HEALTH: OK (ONLINE)" : "● HEALTH: DEGRADED";
                healthBadge.style.color = isOk ? "#22c55e" : "#fbbf24";
            }
        } catch (healthErr) {
            if (healthErr.isAbort) return;
            if (reqId === statsRequestSeq && useMock === modeAtStart) {
                healthBadge.textContent = `● HEALTH: UNAVAILABLE (${healthErr.httpStatus || "OFFLINE"})`;
                healthBadge.style.color = "#f87171";
            }
        }

        const stats = await apiFetch("", "/stats", { signal: controller.signal });
        if (reqId !== statsRequestSeq || useMock !== modeAtStart) return;
        renderStatsGrid(stats);
    } catch (err) {
        if (err.isAbort) return;
        if (reqId !== statsRequestSeq || useMock !== modeAtStart) return;
        statsGrid.replaceChildren(createEl("p", "error-msg", formatApiError(err)));
    } finally {
        if (statsAbortController === controller) {
            statsAbortController = null;
        }
    }
}

function renderStatsGrid(stats) {
    const fields = [
        { key: "events_received", label: "Events Received" },
        { key: "events_applied", label: "Events Applied" },
        { key: "events_duplicate", label: "Duplicate Events" },
        { key: "events_stale", label: "Stale Events" },
        { key: "events_rejected", label: "Rejected Events" },
        { key: "events_per_sec", label: "Events / Sec" },
        { key: "requests", label: "Total Requests" },
        { key: "matches", label: "Total Matches" },
        { key: "uptime_sec", label: "Uptime (sec)" }
    ];

    const fragment = document.createDocumentFragment();
    fields.forEach(item => {
        const card = createEl("div", "stat-card");
        const rawVal = stats ? stats[item.key] : undefined;
        // Msh bnektab 0 men 3andena law el metric mesh mawgooda
       const displayVal =
    rawVal == null ? "N/A" :
    item.key === "events_per_sec" ? Number(rawVal).toFixed(4) :
    item.key === "uptime_sec" ? Math.floor(Number(rawVal)).toLocaleString() :
    String(rawVal);

        card.append(
            createEl("div", "stat-value", displayVal),
            createEl("div", "stat-label", item.label)
        );
        fragment.appendChild(card);
    });

    statsGrid.replaceChildren(fragment);
}

// Auto-refresh kol 5 sawani f el Real Mode
setInterval(() => {
    if (!useMock) {
        if (!document.getElementById("matchesSection").classList.contains("hidden")) {
            loadMatches(true);
        }
        if (activeMatchModalId !== null) {
            openMatchDetails(activeMatchModalId, true);
        }
        if (!document.getElementById("analyticsSection").classList.contains("hidden")) {
            loadAnalytics(true);
        }
    }
}, 5000);

loadMatches(false);