(() => {
  let eventSource = null;
  let paused = false;
  let nextCursor = null;

  const healthDot = document.getElementById("health-dot");
  const badgeDb = document.getElementById("badge-db");
  const badgePending = document.getElementById("badge-pending");
  const badgeDlq = document.getElementById("badge-dlq");
  const liveFeed = document.getElementById("live-feed");
  const btnLoadMore = document.getElementById("btn-load-more");
  const sseStatus = document.getElementById("sse-status");

  function clearAndAppend(container, nodes) {
    container.replaceChildren(...nodes);
  }

  function makeEl(tag, className, text) {
    const el = document.createElement(tag);
    if (className) el.className = className;
    if (text !== undefined && text !== null) el.textContent = String(text);
    return el;
  }

  async function refreshHealth() {
    try {
      const res = await fetch("/v1/health/pipeline");
      const data = await res.json();
      healthDot.className = `dot ${data.status || "degraded"}`;
      badgeDb.textContent = `DB: ${data.db}`;
      badgeDb.className = `badge ${data.db === "ok" ? "" : "err"}`;
      badgePending.textContent = `PENDING: ${data.queue_pending}`;
      badgePending.className = `badge ${data.queue_pending > 100 ? "warn" : ""}`;
      badgeDlq.textContent = `DLQ: ${data.dlq_unprocessed}`;
      badgeDlq.className = `badge ${data.dlq_unprocessed > 0 ? "warn" : ""}`;
    } catch {
      healthDot.className = "dot degraded";
      badgeDb.textContent = "DB: 오류";
      badgeDb.className = "badge err";
    }
  }

  async function loadBriefing() {
    const tradeDate = document.getElementById("briefing-date").value.trim() || "today";
    const meta = document.getElementById("briefing-meta");
    meta.textContent = "불러오는 중...";
    try {
      const res = await fetch(`/v1/briefings/premarket/${encodeURIComponent(tradeDate)}`);
      if (!res.ok) {
        meta.textContent = `브리핑 없음 (${res.status})`;
        clearAndAppend(document.getElementById("macro-list"), [makeEl("div", "meta", "데이터 없음")]);
        clearAndAppend(document.getElementById("theme-list"), []);
        clearAndAppend(document.getElementById("dart-list"), []);
        clearAndAppend(document.getElementById("news-cluster-list"), []);
        return;
      }
      const data = await res.json();
      meta.textContent = `${data.trade_date} · v${data.version}`;

      const symbols = (data.us_macro_json && data.us_macro_json.symbols) || {};
      const macroNodes = Object.entries(symbols).map(([sym, info]) => {
        const box = makeEl("div", "item");
        const pct = typeof info.change_pct === "number" ? `${info.change_pct >= 0 ? "+" : ""}${info.change_pct.toFixed(2)}%` : info.status;
        box.append(makeEl("div", "item-title", `${sym} (${info.label || sym})`));
        box.append(makeEl("div", "item-sub", info.status === "ok" ? `${info.price} (${pct})` : `상태: ${info.status}`));
        return box;
      });
      clearAndAppend(document.getElementById("macro-list"), macroNodes.length ? macroNodes : [makeEl("div", "meta", "매크로 스냅샷 없음")]);

      const themeNodes = (data.us_to_kr_themes_json || []).map((ev) => {
        const box = makeEl("div", "item");
        box.append(makeEl("div", "item-title", `[${ev.event_kind}] ${ev.title}`));
        box.append(makeEl("div", "item-sub", `연관 그룹: ${(ev.kr_groups || []).join(", ") || "미매핑"}`));
        return box;
      });
      clearAndAppend(document.getElementById("theme-list"), themeNodes.length ? themeNodes : [makeEl("div", "meta", "연관 이슈 없음")]);

      const dartNodes = (data.dart_overnight_json || []).map((ev) => {
        const box = makeEl("div", "item");
        box.append(makeEl("div", "item-title", ev.title));
        const chips = makeEl("div", "chips");
        chips.append(makeEl("span", "chip", `중요도 ${ev.importance_score}`));
        if (ev.is_correction) chips.append(makeEl("span", "chip corr", ev.correction_type || "정정공시"));
        box.append(chips);
        return box;
      });
      clearAndAppend(document.getElementById("dart-list"), dartNodes.length ? dartNodes : [makeEl("div", "meta", "핵심 DART 공시 없음")]);

      const newsNodes = (data.news_clusters_json || []).map((ev) => {
        const box = makeEl("div", "item");
        box.append(makeEl("div", "item-title", ev.title));
        box.append(makeEl("div", "item-sub", ev.cluster_size > 1 ? `유사 ${ev.cluster_size}건 묶음` : "단일 기사"));
        return box;
      });
      clearAndAppend(document.getElementById("news-cluster-list"), newsNodes.length ? newsNodes : [makeEl("div", "meta", "뉴스 클러스터 없음")]);
    } catch {
      meta.textContent = "조회 실패";
    }
  }

  function renderEventCard(ev) {
    const box = makeEl("div", "item");
    const titleWrap = makeEl("div", "item-title");
    if (ev.canonical_url) {
      const link = makeEl("a", "", ev.title);
      link.href = ev.canonical_url;
      link.target = "_blank";
      link.rel = "noopener noreferrer";
      titleWrap.append(link);
    } else {
      titleWrap.textContent = ev.title;
    }
    box.append(titleWrap);
    if (ev.summary_snippet) box.append(makeEl("div", "item-sub", ev.summary_snippet));

    const chips = makeEl("div", "chips");
    chips.append(makeEl("span", "chip", ev.event_kind));
    chips.append(makeEl("span", "chip", `중요도 ${ev.importance_score}`));
    if (ev.is_correction) chips.append(makeEl("span", "chip corr", ev.correction_type || "정정"));
    for (const ent of ev.entities || []) {
      chips.append(makeEl("span", "chip", ent.name_ko || ent.name_en || ent.primary_code));
    }
    box.append(chips);
    return box;
  }

  async function loadLiveEvents(append = false) {
    const kind = document.getElementById("filter-kind").value;
    const minImp = document.getElementById("filter-importance").value;
    const params = new URLSearchParams({ limit: "20" });
    if (kind) params.set("event_kind", kind);
    if (Number(minImp) > 0) params.set("min_importance", minImp);
    if (append && nextCursor) params.set("cursor", nextCursor);

    const res = await fetch(`/v1/events/live?${params.toString()}`);
    if (!res.ok) return;
    const data = await res.json();
    const cards = (data.items || []).map(renderEventCard);
    if (append) {
      liveFeed.append(...cards);
    } else {
      clearAndAppend(liveFeed, cards.length ? cards : [makeEl("div", "meta", "이벤트 없음")]);
    }
    nextCursor = data.next_cursor;
    btnLoadMore.hidden = !data.has_more;
  }

  function connectStream() {
    if (eventSource) {
      eventSource.close();
      eventSource = null;
    }
    if (paused) {
      sseStatus.textContent = "SSE 일시정지";
      return;
    }
    const kind = document.getElementById("filter-kind").value;
    const minImp = document.getElementById("filter-importance").value;
    const params = new URLSearchParams();
    if (kind) params.set("event_kind", kind);
    if (Number(minImp) > 0) params.set("min_importance", minImp);
    const url = `/v1/events/stream${params.toString() ? `?${params.toString()}` : ""}`;

    eventSource = new EventSource(url);
    sseStatus.textContent = "SSE 연결 중...";
    eventSource.onopen = () => {
      sseStatus.textContent = "SSE 실시간 수신 중";
    };
    eventSource.addEventListener("market_event", (msg) => {
      if (paused) return;
      const ev = JSON.parse(msg.data);
      liveFeed.prepend(renderEventCard(ev));
    });
    eventSource.onerror = () => {
      sseStatus.textContent = "SSE 재연결 대기 중...";
    };
  }

  async function resolveEntity() {
    const q = document.getElementById("entity-query").value.trim();
    const out = document.getElementById("resolve-result");
    if (!q) return;
    const res = await fetch(`/v1/entities/resolve?q=${encodeURIComponent(q)}`);
    if (!res.ok) {
      out.textContent = "검색 실패";
      return;
    }
    const data = await res.json();
    out.textContent = (data.items || [])
      .slice(0, 5)
      .map((item) => `${item.primary_code} (${item.name_ko || item.name_en || item.market})`)
      .join(" · ") || "결과 없음";
  }

  document.querySelectorAll(".tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".tab").forEach((t) => t.classList.remove("active"));
      document.querySelectorAll(".panel").forEach((p) => p.classList.remove("active"));
      btn.classList.add("active");
      document.getElementById(`panel-${btn.dataset.tab}`).classList.add("active");
      if (btn.dataset.tab === "live" && !eventSource) {
        loadLiveEvents(false);
        connectStream();
      }
    });
  });

  document.getElementById("btn-load-briefing").addEventListener("click", loadBriefing);
  document.getElementById("filter-kind").addEventListener("change", () => {
    loadLiveEvents(false);
    connectStream();
  });
  document.getElementById("filter-importance").addEventListener("change", () => {
    loadLiveEvents(false);
    connectStream();
  });
  document.getElementById("btn-toggle-stream").addEventListener("click", (e) => {
    paused = !paused;
    e.target.textContent = paused ? "재개" : "일시정지";
    connectStream();
  });
  document.getElementById("btn-load-more").addEventListener("click", () => loadLiveEvents(true));
  document.getElementById("btn-resolve").addEventListener("click", resolveEntity);

  refreshHealth();
  setInterval(refreshHealth, 15000);
  loadBriefing();
})();
